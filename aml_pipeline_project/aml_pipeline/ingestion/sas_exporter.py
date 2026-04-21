"""
ingestion/sas_exporter.py

Simulates the SAS legacy data export workflow common in banking.
Large banks (including many HSBC competitors) still run SAS for
statistical risk calculations and export results as .sas7bdat files.

This script:
1. Generates a synthetic SAS-style customer risk export as CSV
2. Converts it to .sas7bdat format (using pyreadstat)
3. Reads it back (as a real SAS integration would)
4. Validates and loads it into BigQuery Bronze layer

Why this matters:
  Banks are migrating FROM SAS TO cloud platforms.
  Engineers who can handle this transition are valuable.

Usage:
    python ingestion/sas_exporter.py --generate
    python ingestion/sas_exporter.py --load --file sas/customer_risk_export.csv
"""

import argparse
import csv
import logging
import os
import sys
from datetime import datetime, date

import pandas as pd
import pyreadstat

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.settings import GCP_PROJECT_ID, BQ_DATASET_BRONZE, SAS_EXPORT_CSV

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s"
)
log = logging.getLogger("sas_exporter")

# ─── SAS Risk Score Parameters ─────────────────────────────────────────────
# This mimics a SAS risk scoring model output — the kind of file a bank's
# compliance team would export from their SAS Risk Dimensions system.
RISK_SCORE_COLUMNS = [
    "customer_id",
    "risk_score",                 # 0–100 composite risk score
    "pep_flag",                   # Politically Exposed Person flag
    "sanctions_flag",             # Sanctions watchlist match
    "adverse_media_flag",         # Negative news flag
    "kyc_status",                 # Know Your Customer status
    "kyc_last_review_date",       # Last KYC review date
    "expected_monthly_volume",    # Expected transaction volume (USD)
    "source_of_funds",            # Customer's stated source of funds
    "enhanced_due_diligence",     # Whether EDD was applied
    "risk_tier",                  # LOW / MEDIUM / HIGH
    "model_version",              # SAS model version that produced this
    "model_run_date",             # When the SAS model was last run
    "_sas_export_ts",             # When SAS exported the file
]

KYC_STATUSES     = ["VERIFIED", "PENDING", "EXPIRED", "REJECTED"]
SOURCE_OF_FUNDS  = ["EMPLOYMENT", "INVESTMENT", "INHERITANCE", "BUSINESS", "UNKNOWN"]


def generate_sas_export(customer_ids: list[str], output_path: str):
    """
    Generate a synthetic SAS-style customer risk export.
    In reality this file would come from SAS Risk Dimensions or
    SAS Anti-Money Laundering solution.
    """
    import random
    random.seed(42)

    records = []
    for cid in customer_ids:
        risk_score = random.uniform(0, 100)
        risk_tier  = (
            "HIGH"   if risk_score >= 70 else
            "MEDIUM" if risk_score >= 40 else
            "LOW"
        )

        records.append({
            "customer_id":            cid,
            "risk_score":             round(risk_score, 4),
            "pep_flag":               1 if random.random() < 0.02 else 0,
            "sanctions_flag":         1 if random.random() < 0.005 else 0,
            "adverse_media_flag":     1 if random.random() < 0.03 else 0,
            "kyc_status":             random.choice(KYC_STATUSES),
            "kyc_last_review_date":   str(date(2023, random.randint(1, 12), random.randint(1, 28))),
            "expected_monthly_volume": round(random.uniform(1000, 500_000), 2),
            "source_of_funds":        random.choice(SOURCE_OF_FUNDS),
            "enhanced_due_diligence": 1 if risk_score >= 70 else 0,
            "risk_tier":              risk_tier,
            "model_version":          "SAS_AML_v4.2.1",
            "model_run_date":         "2024-01-01",
            "_sas_export_ts":         datetime.utcnow().isoformat(),
        })

    df = pd.DataFrame(records)
    os.makedirs(os.path.dirname(output_path), exist_ok=True)

    # Save as CSV (for reference and BigQuery loading)
    csv_path = output_path.replace(".sas7bdat", ".csv")
    df.to_csv(csv_path, index=False)
    log.info(f"SAS export CSV saved: {csv_path} ({len(df):,} records)")

    # Save as actual .sas7bdat file
    sas_path = output_path
    pyreadstat.write_sas7bdat(df, sas_path)
    log.info(f"SAS export .sas7bdat saved: {sas_path}")

    return csv_path, sas_path


def read_sas_file(sas_path: str) -> pd.DataFrame:
    """
    Read a .sas7bdat file as a real SAS integration would.
    pyreadstat preserves SAS metadata (labels, formats, column widths).
    """
    log.info(f"Reading SAS file: {sas_path}")
    df, meta = pyreadstat.read_sas7bdat(sas_path)

    log.info(f"SAS file loaded: {len(df):,} rows, {len(df.columns)} columns")
    log.info(f"SAS column labels: {meta.column_labels}")

    return df


def validate_sas_data(df: pd.DataFrame) -> tuple[pd.DataFrame, list[dict]]:
    """
    Apply data quality rules before loading into BigQuery.
    This is where DBT tests are mirrored at the ingestion stage.
    """
    issues = []

    # Rule 1: risk_score must be between 0 and 100
    invalid_scores = df[(df["risk_score"] < 0) | (df["risk_score"] > 100)]
    if len(invalid_scores) > 0:
        issues.append({"rule": "risk_score_range", "count": len(invalid_scores)})
        df = df[(df["risk_score"] >= 0) & (df["risk_score"] <= 100)]

    # Rule 2: customer_id must not be null
    null_ids = df[df["customer_id"].isnull()]
    if len(null_ids) > 0:
        issues.append({"rule": "null_customer_id", "count": len(null_ids)})
        df = df[df["customer_id"].notnull()]

    # Rule 3: kyc_status must be a known value
    valid_statuses = set(KYC_STATUSES)
    invalid_statuses = df[~df["kyc_status"].isin(valid_statuses)]
    if len(invalid_statuses) > 0:
        issues.append({"rule": "invalid_kyc_status", "count": len(invalid_statuses)})
        df = df[df["kyc_status"].isin(valid_statuses)]

    return df, issues


def load_to_bigquery(df: pd.DataFrame, project_id: str):
    """Load validated SAS data into BigQuery Bronze layer."""
    from google.cloud import bigquery

    client   = bigquery.Client(project=project_id)
    table_id = f"{project_id}.{BQ_DATASET_BRONZE}.stg_sas_risk_scores"

    job_config = bigquery.LoadJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        autodetect=True,
    )

    job = client.load_table_from_dataframe(df, table_id, job_config=job_config)
    job.result()
    log.info(f"SAS data loaded to BigQuery: {table_id} ({len(df):,} rows)")


def main():
    parser = argparse.ArgumentParser(description="SAS export simulation and loader")
    parser.add_argument("--generate",    action="store_true", help="Generate synthetic SAS export")
    parser.add_argument("--load",        action="store_true", help="Load SAS file to BigQuery")
    parser.add_argument("--file",        type=str, default="sas/customer_risk_export.sas7bdat")
    parser.add_argument("--customers",   type=int, default=1000)
    parser.add_argument("--project",     type=str, default=GCP_PROJECT_ID)
    args = parser.parse_args()

    if args.generate:
        log.info(f"Generating SAS export for {args.customers:,} customers...")
        customer_ids = [f"C{str(i).zfill(8)}" for i in range(args.customers)]
        csv_path, sas_path = generate_sas_export(customer_ids, args.file)

        # Read back and validate
        df = read_sas_file(sas_path)
        df_clean, issues = validate_sas_data(df)

        print(f"\n  SAS Export Summary")
        print(f"  {'─'*35}")
        print(f"  Records generated : {len(df):,}")
        print(f"  Records valid     : {len(df_clean):,}")
        print(f"  Validation issues : {len(issues)}")
        for issue in issues:
            print(f"    {issue['rule']}: {issue['count']} rows rejected")
        print(f"  PEP flagged       : {df_clean['pep_flag'].sum()}")
        print(f"  Sanctions flagged : {df_clean['sanctions_flag'].sum()}")
        print(f"  High risk         : {(df_clean['risk_tier']=='HIGH').sum()}")

    if args.load:
        csv_path = args.file.replace(".sas7bdat", ".csv")
        if os.path.exists(args.file):
            df = read_sas_file(args.file)
        elif os.path.exists(csv_path):
            df = pd.read_csv(csv_path)
            log.info(f"Loaded from CSV fallback: {csv_path}")
        else:
            log.error(f"Neither {args.file} nor {csv_path} found. Run --generate first.")
            sys.exit(1)

        df_clean, issues = validate_sas_data(df)
        load_to_bigquery(df_clean, args.project)
        log.info("SAS load complete.")


if __name__ == "__main__":
    main()
