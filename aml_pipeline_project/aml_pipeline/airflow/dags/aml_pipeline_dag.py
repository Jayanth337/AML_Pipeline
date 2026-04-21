"""
airflow/dags/aml_pipeline_dag.py

Main Airflow DAG for the AML transaction monitoring pipeline.
Orchestrates the full data lifecycle from ingestion to SAR generation.

Schedule: Daily at 2 AM UTC (processes previous day's transactions)

DAG Flow:
    check_source_files
        ├── load_sas_export     ──► run_dbt_staging ──► run_dbt_silver ──► run_dbt_gold
        └── load_transactions   ──►     (same path)
                                                                        └── run_anomaly_detection
                                                                        └── generate_sar_report
                                                                        └── pipeline_health_check
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryCheckOperator
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator
from airflow.utils.dates import days_ago
from airflow.utils.trigger_rule import TriggerRule
import os
import sys

sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
from config.settings import (
    GCP_PROJECT_ID,
    GCS_BUCKET_NAME,
    BQ_DATASET_BRONZE,
    BQ_DATASET_GOLD,
    AIRFLOW_DAG_ID,
)

# ─── Default arguments ────────────────────────────────────────────────────────
default_args = {
    "owner":            "data-engineering",
    "depends_on_past":  False,
    "start_date":       datetime(2024, 1, 1),
    "email_on_failure": True,
    "email_on_retry":   False,
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
    "execution_timeout": timedelta(hours=2),
}

# ─── Python callables ─────────────────────────────────────────────────────────

def check_source_files(**context) -> str:
    """
    Check if required source files are available.
    This is the gate that decides whether to proceed with the pipeline.
    Returns the task_id of the next task to run (branching logic).
    """
    from google.cloud import storage

    client = storage.Client(project=GCP_PROJECT_ID)
    bucket = client.bucket(GCS_BUCKET_NAME)

    run_date  = context["ds"]   # Airflow execution date (YYYY-MM-DD)
    tx_blob   = f"raw/transactions_{run_date}.csv"
    sas_blob  = f"sas_exports/customer_risk_{run_date}.csv"

    tx_exists  = storage.Blob(tx_blob,  bucket).exists(client)
    sas_exists = storage.Blob(sas_blob, bucket).exists(client)

    context["task_instance"].xcom_push(key="tx_file_path",  value=tx_blob)
    context["task_instance"].xcom_push(key="sas_file_path", value=sas_blob)
    context["task_instance"].xcom_push(key="tx_exists",     value=tx_exists)
    context["task_instance"].xcom_push(key="sas_exists",    value=sas_exists)

    if tx_exists:
        return "load_transactions"
    else:
        return "skip_no_files"


def load_transactions(**context):
    """Load daily transaction file from GCS into BigQuery Bronze layer."""
    import subprocess
    run_date = context["ds"]
    tx_path  = context["task_instance"].xcom_pull(key="tx_file_path")

    result = subprocess.run(
        ["python", "ingestion/paysim_loader.py", "--file", f"gs://{GCS_BUCKET_NAME}/{tx_path}"],
        capture_output=True, text=True, check=True
    )
    print(result.stdout)
    if result.returncode != 0:
        raise Exception(f"paysim_loader failed:\n{result.stderr}")


def load_sas_export(**context):
    """Load SAS customer risk export into BigQuery Bronze layer."""
    import subprocess
    sas_exists = context["task_instance"].xcom_pull(key="sas_exists")
    if not sas_exists:
        print("SAS export not found — using existing customer data.")
        return

    sas_path = context["task_instance"].xcom_pull(key="sas_file_path")
    result = subprocess.run(
        ["python", "ingestion/sas_exporter.py", "--load",
         "--file", f"gs://{GCS_BUCKET_NAME}/{sas_path}"],
        capture_output=True, text=True, check=True
    )
    print(result.stdout)


def run_anomaly_detection(**context):
    """Run the statistical anomaly detection engine."""
    import subprocess
    run_date = context["ds"]

    result = subprocess.run(
        ["python", "python/anomaly_detection/detector.py", "--date", run_date],
        capture_output=True, text=True, check=True
    )
    print(result.stdout)

    # Push detection stats to XCom for the health check task
    context["task_instance"].xcom_push(key="detection_complete", value=True)


def generate_sar_report(**context):
    """Generate daily SAR compliance report."""
    import subprocess
    run_date = context["ds"]

    result = subprocess.run(
        ["python", "python/anomaly_detection/sar_generator.py",
         "--date", run_date, "--output", f"reports/{run_date}/"],
        capture_output=True, text=True, check=True
    )
    print(result.stdout)


def pipeline_health_check(**context):
    """
    Final health check: verify Gold layer tables were populated.
    This is what a production engineer monitors to ensure the
    pipeline ran successfully.
    """
    from google.cloud import bigquery
    client   = bigquery.Client(project=GCP_PROJECT_ID)
    run_date = context["ds"]

    checks = {
        "sar_alerts":    f"SELECT COUNT(*) FROM `{GCP_PROJECT_ID}.{BQ_DATASET_GOLD}.rpt_sar_alerts` WHERE alert_date = '{run_date}'",
        "risk_summary":  f"SELECT COUNT(*) FROM `{GCP_PROJECT_ID}.{BQ_DATASET_GOLD}.rpt_daily_risk_summary` WHERE report_date = '{run_date}'",
    }

    failures = []
    for check_name, query in checks.items():
        result = list(client.query(query).result())[0][0]
        if result == 0:
            failures.append(f"{check_name}: 0 rows for {run_date}")
        else:
            print(f"✓ {check_name}: {result:,} rows for {run_date}")

    if failures:
        raise Exception(f"Pipeline health check FAILED:\n" + "\n".join(failures))

    print(f"\n✅ All health checks passed for {run_date}")


# ─── DAG Definition ───────────────────────────────────────────────────────────
with DAG(
    dag_id          = AIRFLOW_DAG_ID,
    default_args    = default_args,
    description     = "AML Transaction Monitoring Pipeline — daily batch run",
    schedule_interval = "0 2 * * *",   # 2 AM UTC daily
    catchup         = False,
    max_active_runs = 1,               # Never run two instances simultaneously
    tags            = ["aml", "compliance", "data-engineering"],
) as dag:

    # ── Start ─────────────────────────────────────────────────────────────────
    start = EmptyOperator(task_id="start")

    # ── Gate: Check source files ───────────────────────────────────────────────
    check_files = BranchPythonOperator(
        task_id         = "check_source_files",
        python_callable = check_source_files,
    )

    # ── Skip path: no files available ─────────────────────────────────────────
    skip_no_files = EmptyOperator(task_id="skip_no_files")

    # ── Ingestion ─────────────────────────────────────────────────────────────
    t_load_transactions = PythonOperator(
        task_id         = "load_transactions",
        python_callable = load_transactions,
    )

    t_load_sas = PythonOperator(
        task_id         = "load_sas_export",
        python_callable = load_sas_export,
        trigger_rule    = TriggerRule.ALL_DONE,   # Run regardless of upstream state
    )

    # ── DBT: Bronze → Silver → Gold ───────────────────────────────────────────
    dbt_staging = BashOperator(
        task_id      = "run_dbt_staging",
        bash_command = "cd /opt/airflow/dbt && dbt run --select staging --target prod",
    )

    dbt_test_staging = BashOperator(
        task_id      = "test_dbt_staging",
        bash_command = "cd /opt/airflow/dbt && dbt test --select staging --target prod",
    )

    dbt_silver = BashOperator(
        task_id      = "run_dbt_silver",
        bash_command = "cd /opt/airflow/dbt && dbt run --select intermediate --target prod",
    )

    dbt_test_silver = BashOperator(
        task_id      = "test_dbt_silver",
        bash_command = "cd /opt/airflow/dbt && dbt test --select intermediate --target prod",
    )

    dbt_gold = BashOperator(
        task_id      = "run_dbt_gold",
        bash_command = "cd /opt/airflow/dbt && dbt run --select marts --target prod",
    )

    dbt_test_gold = BashOperator(
        task_id      = "test_dbt_gold",
        bash_command = "cd /opt/airflow/dbt && dbt test --select marts --target prod",
    )

    # ── Anomaly detection ─────────────────────────────────────────────────────
    t_anomaly = PythonOperator(
        task_id         = "run_anomaly_detection",
        python_callable = run_anomaly_detection,
    )

    # ── SAR report generation ─────────────────────────────────────────────────
    t_sar_report = PythonOperator(
        task_id         = "generate_sar_report",
        python_callable = generate_sar_report,
    )

    # ── Health check ──────────────────────────────────────────────────────────
    t_health_check = PythonOperator(
        task_id         = "pipeline_health_check",
        python_callable = pipeline_health_check,
    )

    # ── End ───────────────────────────────────────────────────────────────────
    end = EmptyOperator(
        task_id      = "end",
        trigger_rule = TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # ─── Task Dependencies ─────────────────────────────────────────────────────
    # Visualise: start → check_files → [load_transactions | skip]
    #            load_transactions → load_sas → dbt_staging → test → dbt_silver
    #            → test → dbt_gold → test → anomaly → sar_report → health_check → end

    start >> check_files

    check_files >> [t_load_transactions, skip_no_files]

    t_load_transactions >> t_load_sas

    t_load_sas >> dbt_staging >> dbt_test_staging
    dbt_test_staging >> dbt_silver >> dbt_test_silver
    dbt_test_silver >> dbt_gold >> dbt_test_gold
    dbt_test_gold >> t_anomaly >> t_sar_report >> t_health_check

    [t_health_check, skip_no_files] >> end
