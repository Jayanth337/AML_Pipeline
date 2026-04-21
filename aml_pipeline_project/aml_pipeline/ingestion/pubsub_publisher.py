"""
ingestion/pubsub_publisher.py

Simulates a real-time transaction stream by publishing synthetic
transactions to a Google Cloud Pub/Sub topic.

In production: this would be replaced by your bank's core banking
system publishing events. Here we replay a CSV at a controlled rate.

Usage:
    python ingestion/pubsub_publisher.py --file data/transactions.csv --rate 100
    python ingestion/pubsub_publisher.py --file data/transactions.csv --rate 10 --limit 5000
"""

import argparse
import csv
import json
import logging
import os
import sys
import time
from datetime import datetime

from google.cloud import pubsub_v1

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.settings import GCP_PROJECT_ID, PUBSUB_TOPIC_ID

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s"
)
log = logging.getLogger("pubsub_publisher")


def enrich_message(row: dict) -> dict:
    """Add publish metadata to each transaction message."""
    return {
        **row,
        "_published_at": datetime.utcnow().isoformat(),
        "_source":       "paysim_replay",
        "_schema_version": "1.0",
    }


def publish_transactions(
    file_path: str,
    project_id: str,
    topic_id: str,
    rate_per_second: int,
    limit: int | None,
):
    """
    Publish transactions from CSV to Pub/Sub.

    Args:
        file_path:       Path to transaction CSV
        project_id:      GCP project ID
        topic_id:        Pub/Sub topic name
        rate_per_second: Target publish rate (msgs/sec)
        limit:           Max messages to publish (None = all)
    """
    publisher   = pubsub_v1.PublisherClient()
    topic_path  = publisher.topic_path(project_id, topic_id)
    delay       = 1.0 / rate_per_second
    futures     = []
    count       = 0
    fraud_count = 0
    errors      = 0

    log.info(f"Publishing to: {topic_path}")
    log.info(f"Rate: {rate_per_second} msg/sec | Limit: {limit or 'unlimited'}")

    start_time = time.time()

    with open(file_path, "r") as f:
        reader = csv.DictReader(f)

        for row in reader:
            if limit and count >= limit:
                break

            # Enrich and serialise
            message_data = enrich_message(row)
            payload = json.dumps(message_data).encode("utf-8")

            # Add attributes for server-side filtering
            attributes = {
                "transaction_type": row.get("transaction_type", "UNKNOWN"),
                "country_origin":   row.get("country_origin", "XX"),
                "is_fraud":         str(row.get("is_fraud", "0")),
            }

            try:
                future = publisher.publish(topic_path, payload, **attributes)
                futures.append(future)

                if row.get("is_fraud") == "1":
                    fraud_count += 1

            except Exception as e:
                log.error(f"Failed to publish message {count}: {e}")
                errors += 1

            count += 1

            # Progress log every 1000 messages
            if count % 1_000 == 0:
                elapsed = time.time() - start_time
                actual_rate = count / elapsed
                log.info(
                    f"Published: {count:,} | Fraud: {fraud_count} | "
                    f"Rate: {actual_rate:.0f}/sec | Errors: {errors}"
                )

            time.sleep(delay)

    # Wait for all futures to resolve
    log.info("Waiting for all publish confirmations...")
    resolved = 0
    for future in futures:
        try:
            future.result(timeout=30)
            resolved += 1
        except Exception as e:
            log.warning(f"Publish confirmation failed: {e}")
            errors += 1

    elapsed = time.time() - start_time

    print(f"\n{'='*50}")
    print(f"  Publish Complete")
    print(f"{'='*50}")
    print(f"  Messages published : {count:,}")
    print(f"  Fraud messages     : {fraud_count}")
    print(f"  Errors             : {errors}")
    print(f"  Time elapsed       : {elapsed:.1f}s")
    print(f"  Avg rate           : {count/elapsed:.0f} msg/sec")
    print(f"{'='*50}\n")


def main():
    parser = argparse.ArgumentParser(description="Publish transactions to Pub/Sub")
    parser.add_argument("--file",    type=str, default="data/transactions.csv")
    parser.add_argument("--rate",    type=int, default=50,   help="Messages per second")
    parser.add_argument("--limit",   type=int, default=None, help="Max messages to send")
    parser.add_argument("--project", type=str, default=GCP_PROJECT_ID)
    parser.add_argument("--topic",   type=str, default=PUBSUB_TOPIC_ID)
    args = parser.parse_args()

    publish_transactions(
        file_path       = args.file,
        project_id      = args.project,
        topic_id        = args.topic,
        rate_per_second = args.rate,
        limit           = args.limit,
    )


if __name__ == "__main__":
    main()
