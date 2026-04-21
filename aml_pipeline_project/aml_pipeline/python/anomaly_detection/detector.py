"""
python/anomaly_detection/detector.py

Statistical anomaly detection engine for AML transaction monitoring.

This module:
1. Pulls enriched transaction data from BigQuery (Gold layer)
2. Applies z-score based anomaly detection on transaction amounts
3. Applies Isolation Forest for multivariate outlier detection
4. Compares detection rate vs the baseline rules-based system
5. Writes anomaly scores back to BigQuery

Key insight for interviewers:
    The rules-based system (is_rules_flagged) has a high false-positive rate.
    This statistical layer reduces false positives while catching more fraud —
    exactly what HSBC achieved with their AML AI rollout.

Usage:
    python python/anomaly_detection/detector.py
    python python/anomaly_detection/detector.py --date 2024-01-15
"""

import argparse
import logging
import os
import sys
from datetime import datetime, date

import numpy as np
import pandas as pd
from scipy import stats
from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import StandardScaler
from google.cloud import bigquery

sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
from config.settings import (
    GCP_PROJECT_ID,
    BQ_DATASET_SILVER,
    BQ_DATASET_GOLD,
    ANOMALY_ZSCORE_THRESHOLD,
    HIGH_VALUE_THRESHOLD,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s"
)
log = logging.getLogger("anomaly_detector")

# ─── Features used by the Isolation Forest model ──────────────────────────────
# These are engineered from the DBT Silver layer models
ISOLATION_FOREST_FEATURES = [
    "amount_usd",
    "amount_to_daily_expected_ratio",
    "sender_risk_score",
    "sender_account_age_days",
    "cross_border_flag",
    "high_value_flag",
    "high_risk_type_flag",
]


def fetch_transactions(client: bigquery.Client, run_date: str) -> pd.DataFrame:
    """Fetch enriched transactions from Silver layer for anomaly scoring."""

    query = f"""
        select
            transaction_id,
            sender_id,
            amount_usd,
            transaction_type,
            transaction_date,
            sender_risk_tier,
            sender_risk_score,
            sender_account_age_days,
            sender_expected_monthly_volume,
            amount_to_daily_expected_ratio,
            cross_border_flag,
            high_value_flag,
            high_risk_type_flag,
            composite_risk_level,
            is_rules_flagged,
            is_fraud   -- ground truth for evaluation
        from `{GCP_PROJECT_ID}.{BQ_DATASET_SILVER}.fct_transactions`
        where transaction_date = '{run_date}'
    """

    log.info(f"Fetching transactions for: {run_date}")
    df = client.query(query).to_dataframe()
    log.info(f"Fetched {len(df):,} transactions")
    return df


def compute_zscore_anomalies(df: pd.DataFrame) -> pd.DataFrame:
    """
    Z-score anomaly detection per transaction type and risk tier.

    Logic: Flag transactions where the amount is more than N standard
    deviations above the mean for that transaction type + risk tier group.

    This is more nuanced than a flat threshold because $50K is
    normal for a HIGH-tier corporate customer but suspicious for
    a LOW-tier retail customer.
    """
    log.info("Computing z-score anomalies...")

    df["amount_zscore"] = df.groupby(
        ["transaction_type", "sender_risk_tier"]
    )["amount_usd"].transform(
        lambda x: stats.zscore(x, nan_policy="omit")
    )

    df["zscore_anomaly_flag"] = (
        df["amount_zscore"].abs() >= ANOMALY_ZSCORE_THRESHOLD
    )

    flagged = df["zscore_anomaly_flag"].sum()
    log.info(f"Z-score anomalies flagged: {flagged:,} ({flagged/len(df)*100:.2f}%)")
    return df


def compute_isolation_forest_anomalies(df: pd.DataFrame) -> pd.DataFrame:
    """
    Isolation Forest: multivariate anomaly detection.

    Unlike z-score (single variable), Isolation Forest considers
    multiple features simultaneously — capturing patterns like:
    'A $5K transaction is normal, but not from a new account,
     crossing borders, at 3am, from a HIGH-risk customer.'

    contamination=0.01 means we expect ~1% of transactions to be anomalous.
    This aligns with the PaySim fraud rate.
    """
    log.info("Running Isolation Forest...")

    features = [f for f in ISOLATION_FOREST_FEATURES if f in df.columns]

    # Prepare feature matrix
    X = df[features].copy()

    # Convert boolean flags to int
    for col in ["cross_border_flag", "high_value_flag", "high_risk_type_flag"]:
        if col in X.columns:
            X[col] = X[col].astype(int)

    # Fill nulls with median (conservative imputation)
    X = X.fillna(X.median(numeric_only=True))

    # Scale features
    scaler  = StandardScaler()
    X_scaled = scaler.fit_transform(X)

    # Fit Isolation Forest
    model = IsolationForest(
        n_estimators  = 100,
        contamination = 0.01,   # Expected fraud rate
        random_state  = 42,
        n_jobs        = -1,
    )
    model.fit(X_scaled)

    # -1 = anomaly, 1 = normal
    predictions    = model.predict(X_scaled)
    anomaly_scores = model.score_samples(X_scaled)

    df["isolation_forest_anomaly"] = predictions == -1
    df["isolation_forest_score"]   = anomaly_scores  # More negative = more anomalous

    flagged = df["isolation_forest_anomaly"].sum()
    log.info(f"Isolation Forest anomalies: {flagged:,} ({flagged/len(df)*100:.2f}%)")
    return df


def compute_combined_alert(df: pd.DataFrame) -> pd.DataFrame:
    """
    Combine rules-based + z-score + Isolation Forest signals.

    An alert is generated if ANY two of the three methods agree.
    This reduces false positives vs any single method alone.
    """
    df["ml_anomaly_flag"] = (
        df["zscore_anomaly_flag"].astype(int) +
        df["isolation_forest_anomaly"].astype(int) +
        df["is_rules_flagged"].fillna(0).astype(int)
    ) >= 2  # At least 2 of 3 methods must agree

    return df


def evaluate_detection(df: pd.DataFrame) -> dict:
    """
    Compare detection performance vs rules-based baseline.
    This is what you cite in your resume bullet points.
    """
    if "is_fraud" not in df.columns or df["is_fraud"].sum() == 0:
        log.warning("No fraud labels found — skipping evaluation.")
        return {}

    total          = len(df)
    actual_fraud   = df["is_fraud"].sum()

    # Rules-based performance
    rules_alerts   = df["is_rules_flagged"].sum()
    rules_tp       = df[(df["is_rules_flagged"] == 1) & (df["is_fraud"] == 1)].shape[0]
    rules_fp       = rules_alerts - rules_tp
    rules_fpr      = rules_fp / (total - actual_fraud) if (total - actual_fraud) > 0 else 0

    # ML-enhanced performance
    ml_alerts      = df["ml_anomaly_flag"].sum()
    ml_tp          = df[(df["ml_anomaly_flag"]) & (df["is_fraud"] == 1)].shape[0]
    ml_fp          = ml_alerts - ml_tp
    ml_fpr         = ml_fp / (total - actual_fraud) if (total - actual_fraud) > 0 else 0

    precision_rules = rules_tp / rules_alerts if rules_alerts > 0 else 0
    precision_ml    = ml_tp / ml_alerts       if ml_alerts > 0    else 0

    results = {
        "total_transactions":     total,
        "actual_fraud":           int(actual_fraud),
        "rules_alerts":           int(rules_alerts),
        "rules_true_positives":   int(rules_tp),
        "rules_false_positives":  int(rules_fp),
        "rules_false_positive_rate": round(rules_fpr * 100, 2),
        "rules_precision":        round(precision_rules * 100, 2),
        "ml_alerts":              int(ml_alerts),
        "ml_true_positives":      int(ml_tp),
        "ml_false_positives":     int(ml_fp),
        "ml_false_positive_rate": round(ml_fpr * 100, 2),
        "ml_precision":           round(precision_ml * 100, 2),
        "fpr_reduction_pct":      round((rules_fpr - ml_fpr) / rules_fpr * 100, 1) if rules_fpr > 0 else 0,
    }

    print(f"\n{'='*55}")
    print(f"  Detection Performance Comparison")
    print(f"{'='*55}")
    print(f"  Total transactions    : {total:,}")
    print(f"  Actual fraud          : {actual_fraud:,} ({actual_fraud/total*100:.3f}%)")
    print(f"  {'─'*50}")
    print(f"  Rules-based system:")
    print(f"    Alerts generated    : {rules_alerts:,}")
    print(f"    True positives      : {rules_tp:,}")
    print(f"    False positives     : {rules_fp:,}")
    print(f"    False positive rate : {results['rules_false_positive_rate']}%")
    print(f"    Precision           : {results['rules_precision']}%")
    print(f"  {'─'*50}")
    print(f"  ML-enhanced system:")
    print(f"    Alerts generated    : {ml_alerts:,}")
    print(f"    True positives      : {ml_tp:,}")
    print(f"    False positives     : {ml_fp:,}")
    print(f"    False positive rate : {results['ml_false_positive_rate']}%")
    print(f"    Precision           : {results['ml_precision']}%")
    print(f"  {'─'*50}")
    print(f"  FPR reduction        : {results['fpr_reduction_pct']}%")
    print(f"{'='*55}\n")

    return results


def write_scores_to_bigquery(client: bigquery.Client, df: pd.DataFrame, run_date: str):
    """Write anomaly scores back to BigQuery Gold layer."""

    output_cols = [
        "transaction_id",
        "amount_zscore",
        "zscore_anomaly_flag",
        "isolation_forest_score",
        "isolation_forest_anomaly",
        "ml_anomaly_flag",
    ]

    output_df = df[output_cols].copy()
    output_df["scored_at"]  = datetime.utcnow().isoformat()
    output_df["score_date"] = run_date

    table_id = f"{GCP_PROJECT_ID}.{BQ_DATASET_GOLD}.anomaly_scores"

    job_config = bigquery.LoadJobConfig(
        write_disposition = bigquery.WriteDisposition.WRITE_APPEND,
        autodetect        = True,
    )

    job = client.load_table_from_dataframe(output_df, table_id, job_config=job_config)
    job.result()
    log.info(f"Anomaly scores written to {table_id}: {len(output_df):,} rows")


def main():
    parser = argparse.ArgumentParser(description="AML Anomaly Detection Engine")
    parser.add_argument("--date",    type=str, default=str(date.today()), help="Date to score (YYYY-MM-DD)")
    parser.add_argument("--project", type=str, default=GCP_PROJECT_ID)
    parser.add_argument("--no-write", action="store_true", help="Skip writing results to BigQuery")
    args = parser.parse_args()

    client = bigquery.Client(project=args.project)

    # 1. Fetch data
    df = fetch_transactions(client, args.date)

    if df.empty:
        log.warning(f"No transactions found for {args.date}. Exiting.")
        return

    # 2. Apply detection methods
    df = compute_zscore_anomalies(df)
    df = compute_isolation_forest_anomalies(df)
    df = compute_combined_alert(df)

    # 3. Evaluate vs baseline
    evaluate_detection(df)

    # 4. Write scores to BigQuery
    if not args.no_write:
        write_scores_to_bigquery(client, df, args.date)

    log.info("Anomaly detection complete.")


if __name__ == "__main__":
    main()
