# config/settings.py
# Central configuration for the AML Pipeline project
# Replace values with your actual GCP project details

import os

# ─── GCP Configuration ────────────────────────────────────────────────────────
GCP_PROJECT_ID = os.getenv("GCP_PROJECT_ID", "your-gcp-project-id")
GCP_REGION = os.getenv("GCP_REGION", "us-central1")
GCP_ZONE = os.getenv("GCP_ZONE", "us-central1-a")

# ─── BigQuery Configuration ───────────────────────────────────────────────────
BQ_DATASET_BRONZE = "aml_bronze"       # Raw / landing zone
BQ_DATASET_SILVER = "aml_silver"       # Cleaned / refined zone
BQ_DATASET_GOLD   = "aml_gold"         # Analytics / reporting zone

BQ_TABLE_RAW_TRANSACTIONS  = f"{GCP_PROJECT_ID}.{BQ_DATASET_BRONZE}.stg_paysim_transactions"
BQ_TABLE_RAW_CUSTOMERS     = f"{GCP_PROJECT_ID}.{BQ_DATASET_BRONZE}.stg_sas_customer_export"
BQ_TABLE_SAR_ALERTS        = f"{GCP_PROJECT_ID}.{BQ_DATASET_GOLD}.rpt_sar_alerts"

# ─── BigTable Configuration ───────────────────────────────────────────────────
BIGTABLE_INSTANCE_ID = "aml-hot-transactions"
BIGTABLE_TABLE_ID    = "recent_transactions"
BIGTABLE_COLUMN_FAMILY = "tx_data"

# ─── Pub/Sub Configuration ────────────────────────────────────────────────────
PUBSUB_TOPIC_ID        = "aml-transactions-stream"
PUBSUB_SUBSCRIPTION_ID = "aml-transactions-sub"

# ─── GCS Configuration ────────────────────────────────────────────────────────
GCS_BUCKET_NAME     = f"{GCP_PROJECT_ID}-aml-data"
GCS_RAW_PREFIX      = "raw/"
GCS_SAS_PREFIX      = "sas_exports/"
GCS_DATAFLOW_PREFIX = "dataflow/temp/"

# ─── Dataflow Configuration ───────────────────────────────────────────────────
DATAFLOW_JOB_NAME    = "aml-transaction-stream"
DATAFLOW_TEMP_BUCKET = f"gs://{GCS_BUCKET_NAME}/{GCS_DATAFLOW_PREFIX}"

# ─── Anomaly Detection Thresholds ─────────────────────────────────────────────
# Standard deviations above mean to flag as anomaly
ANOMALY_ZSCORE_THRESHOLD     = 3.0

# Flag if single transaction exceeds this amount
HIGH_VALUE_THRESHOLD         = 10_000.0

# Flag if account sends > N transactions within 24 hours
VELOCITY_TRANSACTION_LIMIT   = 20

# Flag if account sends > X% of its average daily volume in one day
VOLUME_SPIKE_MULTIPLIER      = 5.0

# ─── Airflow Configuration ────────────────────────────────────────────────────
AIRFLOW_DAG_ID            = "aml_pipeline_dag"
AIRFLOW_SCHEDULE_INTERVAL = "0 2 * * *"   # Run at 2 AM daily
AIRFLOW_START_DATE        = "2024-01-01"

# ─── SAS Configuration ────────────────────────────────────────────────────────
SAS_EXPORT_PATH    = "sas/customer_risk_export.sas7bdat"
SAS_EXPORT_CSV     = "sas/customer_risk_export.csv"

# ─── Logging ──────────────────────────────────────────────────────────────────
LOG_LEVEL  = os.getenv("LOG_LEVEL", "INFO")
LOG_FORMAT = "%(asctime)s | %(levelname)s | %(name)s | %(message)s"
