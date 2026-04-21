"""
dataflow/transaction_pipeline.py

Apache Beam pipeline that reads transaction events from Pub/Sub,
applies real-time transformations, and writes to:
  - BigTable  (hot storage — recent 24hr lookups)
  - BigQuery  (Bronze layer — durable analytical storage)

Run locally (DirectRunner):
    python dataflow/transaction_pipeline.py \
        --runner DirectRunner \
        --project your-project-id

Run on Google Cloud Dataflow:
    python dataflow/transaction_pipeline.py \
        --runner DataflowRunner \
        --project your-project-id \
        --region us-central1 \
        --temp_location gs://your-bucket/dataflow/temp/ \
        --job_name aml-transaction-stream
"""

import argparse
import json
import logging
import os
import sys
from datetime import datetime

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.io.gcp.bigquery import WriteToBigQuery, BigQueryDisposition
from apache_beam.transforms.window import FixedWindows

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.settings import (
    GCP_PROJECT_ID,
    PUBSUB_TOPIC_ID,
    PUBSUB_SUBSCRIPTION_ID,
    BQ_DATASET_BRONZE,
    BIGTABLE_INSTANCE_ID,
    BIGTABLE_TABLE_ID,
    BIGTABLE_COLUMN_FAMILY,
    HIGH_VALUE_THRESHOLD,
)

log = logging.getLogger(__name__)


# ─── Schema for BigQuery streaming target ─────────────────────────────────────
BQ_SCHEMA = {
    "fields": [
        {"name": "transaction_id",   "type": "STRING",    "mode": "REQUIRED"},
        {"name": "transaction_type", "type": "STRING",    "mode": "NULLABLE"},
        {"name": "amount",           "type": "FLOAT64",   "mode": "NULLABLE"},
        {"name": "sender_id",        "type": "STRING",    "mode": "NULLABLE"},
        {"name": "receiver_id",      "type": "STRING",    "mode": "NULLABLE"},
        {"name": "is_fraud",         "type": "INTEGER",   "mode": "NULLABLE"},
        {"name": "transaction_ts",   "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "currency",         "type": "STRING",    "mode": "NULLABLE"},
        {"name": "channel",          "type": "STRING",    "mode": "NULLABLE"},
        {"name": "country_origin",   "type": "STRING",    "mode": "NULLABLE"},
        {"name": "country_dest",     "type": "STRING",    "mode": "NULLABLE"},
        {"name": "high_value_flag",  "type": "BOOLEAN",   "mode": "NULLABLE"},
        {"name": "cross_border_flag","type": "BOOLEAN",   "mode": "NULLABLE"},
        {"name": "_ingested_at",     "type": "TIMESTAMP", "mode": "NULLABLE"},
    ]
}


# ─── Transform: Parse Pub/Sub message ─────────────────────────────────────────
class ParseMessage(beam.DoFn):
    """Parse and validate incoming Pub/Sub JSON messages."""

    def process(self, element):
        try:
            data = json.loads(element.decode("utf-8"))

            # Basic validation
            if not data.get("transaction_id"):
                log.warning("Dropping message: missing transaction_id")
                return

            if data.get("amount") is None:
                log.warning(f"Dropping {data.get('transaction_id')}: missing amount")
                return

            yield data

        except json.JSONDecodeError as e:
            log.error(f"Failed to parse message: {e}")


# ─── Transform: Enrich transaction ────────────────────────────────────────────
class EnrichTransaction(beam.DoFn):
    """
    Add derived fields for downstream risk analysis.
    These enrichments mirror what a rules engine would do
    before passing to the ML model.
    """

    def process(self, element):
        try:
            amount          = float(element.get("amount", 0))
            country_origin  = element.get("country_origin", "")
            country_dest    = element.get("country_dest", "")

            enriched = {
                **element,
                "high_value_flag":   amount >= HIGH_VALUE_THRESHOLD,
                "cross_border_flag": country_origin != country_dest,
                "_ingested_at":      datetime.utcnow().isoformat(),
            }
            yield enriched

        except Exception as e:
            log.error(f"Enrichment failed for {element.get('transaction_id')}: {e}")


# ─── Transform: Write to BigTable ─────────────────────────────────────────────
class WriteToBigTable(beam.DoFn):
    """
    Write recent transactions to BigTable for low-latency lookups.
    Row key = sender_id#transaction_id for efficient range scans by customer.
    """

    def __init__(self, project_id: str, instance_id: str, table_id: str):
        self.project_id  = project_id
        self.instance_id = instance_id
        self.table_id    = table_id
        self._client     = None
        self._table      = None

    def setup(self):
        from google.cloud import bigtable
        self._client = bigtable.Client(project=self.project_id, admin=False)
        instance     = self._client.instance(self.instance_id)
        self._table  = instance.table(self.table_id)

    def process(self, element):
        from google.cloud.bigtable import row as bt_row
        import struct

        try:
            sender_id      = element.get("sender_id", "UNKNOWN")
            transaction_id = element.get("transaction_id", "UNKNOWN")

            # Row key: sender_id#transaction_id
            row_key = f"{sender_id}#{transaction_id}".encode()
            row     = self._table.direct_row(row_key)

            cf = BIGTABLE_COLUMN_FAMILY

            # Write columns
            row.set_cell(cf, b"transaction_type", str(element.get("transaction_type", "")).encode())
            row.set_cell(cf, b"amount",           str(element.get("amount", 0)).encode())
            row.set_cell(cf, b"receiver_id",      str(element.get("receiver_id", "")).encode())
            row.set_cell(cf, b"is_fraud",         str(element.get("is_fraud", 0)).encode())
            row.set_cell(cf, b"high_value_flag",  str(element.get("high_value_flag", False)).encode())
            row.set_cell(cf, b"_ingested_at",     str(element.get("_ingested_at", "")).encode())

            row.commit()

        except Exception as e:
            log.error(f"BigTable write failed for {element.get('transaction_id')}: {e}")

    def teardown(self):
        if self._client:
            self._client.close()


# ─── Pipeline Definition ──────────────────────────────────────────────────────
def run(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--project",      default=GCP_PROJECT_ID)
    parser.add_argument("--subscription", default=f"projects/{GCP_PROJECT_ID}/subscriptions/{PUBSUB_SUBSCRIPTION_ID}")
    known_args, pipeline_args = parser.parse_known_args(argv)

    options = PipelineOptions(pipeline_args)
    options.view_as(StandardOptions).streaming = True

    bq_table = f"{known_args.project}:{BQ_DATASET_BRONZE}.stg_stream_events"

    with beam.Pipeline(options=options) as p:

        # ── Read from Pub/Sub ─────────────────────────────────────────────────
        messages = (
            p
            | "ReadFromPubSub" >> beam.io.ReadFromPubSub(
                subscription=known_args.subscription,
                with_attributes=False,
            )
        )

        # ── Parse and validate ────────────────────────────────────────────────
        parsed = (
            messages
            | "ParseMessages"  >> beam.ParDo(ParseMessage())
        )

        # ── Enrich ────────────────────────────────────────────────────────────
        enriched = (
            parsed
            | "EnrichTransactions" >> beam.ParDo(EnrichTransaction())
        )

        # ── Window into 1-minute batches for BigQuery streaming ───────────────
        windowed = (
            enriched
            | "Window1Min" >> beam.WindowInto(FixedWindows(60))
        )

        # ── Write to BigQuery (Bronze) ────────────────────────────────────────
        windowed | "WriteToBigQuery" >> beam.io.WriteToBigQuery(
            table=bq_table,
            schema=BQ_SCHEMA,
            write_disposition=BigQueryDisposition.WRITE_APPEND,
            create_disposition=BigQueryDisposition.CREATE_IF_NEEDED,
        )

        # ── Write to BigTable (hot storage) ───────────────────────────────────
        enriched | "WriteToBigTable" >> beam.ParDo(
            WriteToBigTable(
                project_id  = known_args.project,
                instance_id = BIGTABLE_INSTANCE_ID,
                table_id    = BIGTABLE_TABLE_ID,
            )
        )

    log.info("Pipeline completed.")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
