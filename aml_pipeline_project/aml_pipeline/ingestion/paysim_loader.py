"""
ingestion/paysim_loader.py

Batch loads PaySim transaction CSV into BigQuery (Bronze layer).
Handles schema inference, data type casting, and load job monitoring.

Usage:
    python ingestion/paysim_loader.py --file data/transactions.csv
    python ingestion/paysim_loader.py --file data/transactions.csv --chunk-size 50000
"""

import argparse
import logging
import sys
import os
import time
from datetime import datetime

import pandas as pd
from google.cloud import bigquery
from google.cloud.exceptions import NotFound

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.settings import (
    GCP_PROJECT_ID, BQ_DATASET_BRONZE, GCP_REGION
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s"
)
log = logging.getLogger("paysim_loader")

# ─── BigQuery Schema Definition ───────────────────────────────────────────────
TRANSACTION_SCHEMA = [
    bigquery.SchemaField("transaction_id",    "STRING",    mode="REQUIRED"),
    bigquery.SchemaField("step",              "INTEGER",   mode="NULLABLE"),
    bigquery.SchemaField("transaction_type",  "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("amount",            "FLOAT64",   mode="NULLABLE"),
    bigquery.SchemaField("sender_id",         "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("sender_name",       "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("old_balance_orig",  "FLOAT64",   mode="NULLABLE"),
    bigquery.SchemaField("new_balance_orig",  "FLOAT64",   mode="NULLABLE"),
    bigquery.SchemaField("receiver_id",       "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("receiver_name",     "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("old_balance_dest",  "FLOAT64",   mode="NULLABLE"),
    bigquery.SchemaField("new_balance_dest",  "FLOAT64",   mode="NULLABLE"),
    bigquery.SchemaField("is_fraud",          "INTEGER",   mode="NULLABLE"),
    bigquery.SchemaField("is_flagged_fraud",  "INTEGER",   mode="NULLABLE"),
    bigquery.SchemaField("transaction_ts",    "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("currency",          "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("channel",           "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("country_origin",    "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("country_dest",      "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("_loaded_at",        "TIMESTAMP", mode="NULLABLE"),
]

CUSTOMER_SCHEMA = [
    bigquery.SchemaField("customer_id",        "STRING",    mode="REQUIRED"),
    bigquery.SchemaField("name",               "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("country",            "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("risk_tier",          "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("account_open_date",  "DATE",      mode="NULLABLE"),
    bigquery.SchemaField("avg_monthly_volume", "FLOAT64",   mode="NULLABLE"),
    bigquery.SchemaField("_loaded_at",         "TIMESTAMP", mode="NULLABLE"),
]


def ensure_table_exists(client: bigquery.Client, table_id: str, schema: list):
    """Create BigQuery table if it doesn't exist."""
    try:
        client.get_table(table_id)
        log.info(f"Table {table_id} already exists.")
    except NotFound:
        table = bigquery.Table(table_id, schema=schema)
        # Partition by transaction date for query cost optimisation
        table.time_partitioning = bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY,
            field="_loaded_at",
        )
        client.create_table(table)
        log.info(f"Created table: {table_id}")


def load_transactions(client: bigquery.Client, file_path: str, chunk_size: int, table_id: str):
    """Load transaction CSV into BigQuery in chunks."""
    total_rows = 0
    chunk_num  = 0
    errors     = []
    loaded_at  = datetime.utcnow().isoformat()

    log.info(f"Loading transactions from: {file_path}")
    log.info(f"Target table: {table_id}")
    log.info(f"Chunk size: {chunk_size:,} rows")

    job_config = bigquery.LoadJobConfig(
        schema=TRANSACTION_SCHEMA,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
    )

    for chunk in pd.read_csv(file_path, chunksize=chunk_size):
        chunk_num += 1
        chunk["_loaded_at"] = loaded_at

        # ── Type coercions ────────────────────────────────────────────────────
        chunk["transaction_ts"] = pd.to_datetime(chunk["transaction_ts"], errors="coerce")
        chunk["amount"]         = pd.to_numeric(chunk["amount"], errors="coerce")
        chunk["is_fraud"]       = pd.to_numeric(chunk["is_fraud"], errors="coerce").fillna(0).astype(int)
        chunk["is_flagged_fraud"] = pd.to_numeric(chunk["is_flagged_fraud"], errors="coerce").fillna(0).astype(int)

        # ── Reject rows missing required fields ───────────────────────────────
        before = len(chunk)
        chunk = chunk.dropna(subset=["transaction_id", "amount"])
        rejected = before - len(chunk)
        if rejected > 0:
            log.warning(f"Chunk {chunk_num}: rejected {rejected} rows (null transaction_id or amount)")
            errors.append({"chunk": chunk_num, "rejected_rows": rejected, "reason": "null required fields"})

        # ── Load chunk ────────────────────────────────────────────────────────
        job = client.load_table_from_dataframe(chunk, table_id, job_config=job_config)
        job.result()  # Wait for job to complete

        total_rows += len(chunk)
        log.info(f"Chunk {chunk_num}: loaded {len(chunk):,} rows (total: {total_rows:,})")

    return total_rows, errors


def load_customers(client: bigquery.Client, file_path: str, table_id: str):
    """Load customer CSV into BigQuery."""
    log.info(f"Loading customers from: {file_path}")

    df = pd.read_csv(file_path)
    df["_loaded_at"] = datetime.utcnow().isoformat()
    df["account_open_date"] = pd.to_datetime(df["account_open_date"], errors="coerce").dt.date

    job_config = bigquery.LoadJobConfig(
        schema=CUSTOMER_SCHEMA,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,  # Full refresh for customers
    )

    job = client.load_table_from_dataframe(df, table_id, job_config=job_config)
    job.result()
    log.info(f"Customers loaded: {len(df):,} rows → {table_id}")
    return len(df)


def main():
    parser = argparse.ArgumentParser(description="Load PaySim data into BigQuery Bronze layer")
    parser.add_argument("--file",          type=str, default="data/transactions.csv")
    parser.add_argument("--customer-file", type=str, default="data/customers.csv")
    parser.add_argument("--chunk-size",    type=int, default=50_000)
    parser.add_argument("--project",       type=str, default=GCP_PROJECT_ID)
    args = parser.parse_args()

    client = bigquery.Client(project=args.project)

    tx_table_id   = f"{args.project}.{BQ_DATASET_BRONZE}.stg_paysim_transactions"
    cust_table_id = f"{args.project}.{BQ_DATASET_BRONZE}.stg_sas_customer_export"

    # ── Ensure tables exist ────────────────────────────────────────────────────
    ensure_table_exists(client, tx_table_id,   TRANSACTION_SCHEMA)
    ensure_table_exists(client, cust_table_id, CUSTOMER_SCHEMA)

    # ── Load data ──────────────────────────────────────────────────────────────
    start = time.time()

    if os.path.exists(args.customer_file):
        cust_count = load_customers(client, args.customer_file, cust_table_id)
    else:
        log.warning(f"Customer file not found: {args.customer_file} — skipping.")
        cust_count = 0

    tx_count, load_errors = load_transactions(client, args.file, args.chunk_size, tx_table_id)

    elapsed = time.time() - start

    # ── Summary ────────────────────────────────────────────────────────────────
    print(f"\n{'='*50}")
    print(f"  Load Complete")
    print(f"{'='*50}")
    print(f"  Transactions loaded : {tx_count:,}")
    print(f"  Customers loaded    : {cust_count:,}")
    print(f"  Time elapsed        : {elapsed:.1f}s")
    print(f"  Errors / rejections : {len(load_errors)}")
    if load_errors:
        for e in load_errors:
            print(f"    Chunk {e['chunk']}: {e['rejected_rows']} rows — {e['reason']}")
    print(f"{'='*50}\n")


if __name__ == "__main__":
    main()
