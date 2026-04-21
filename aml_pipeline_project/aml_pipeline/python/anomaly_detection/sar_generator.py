"""
python/anomaly_detection/sar_generator.py

Generates Suspicious Activity Report (SAR) summaries from
the Gold layer rpt_sar_alerts table.

In a real bank, this would feed into a case management system
(e.g., NICE Actimize, Oracle FCCM).
Here it generates a CSV summary report and logs key metrics.

Usage:
    python python/anomaly_detection/sar_generator.py
    python python/anomaly_detection/sar_generator.py --date 2024-01-15 --output reports/
"""

import argparse
import logging
import os
import sys
from datetime import date, datetime

import pandas as pd
from google.cloud import bigquery

sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
from config.settings import GCP_PROJECT_ID, BQ_DATASET_GOLD

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s"
)
log = logging.getLogger("sar_generator")


def fetch_alerts(client: bigquery.Client, alert_date: str) -> pd.DataFrame:
    """Fetch SAR alerts from Gold layer for a given date."""

    query = f"""
        select
            alert_id,
            entity_id,
            entity_type,
            alert_date,
            alert_type,
            alert_severity,
            primary_customer_id,
            risk_tier,
            amount_usd,
            country_origin,
            country_dest,
            alert_narrative,
            sar_recommendation,
            case_status,
            confirmed_fraud
        from `{GCP_PROJECT_ID}.{BQ_DATASET_GOLD}.rpt_sar_alerts`
        where alert_date = '{alert_date}'
        order by
            case alert_severity
                when 'CRITICAL' then 1
                when 'HIGH'     then 2
                when 'MEDIUM'   then 3
                else 4
            end,
            amount_usd desc
    """

    log.info(f"Fetching SAR alerts for: {alert_date}")
    df = client.query(query).to_dataframe()
    log.info(f"Fetched {len(df):,} alerts")
    return df


def generate_summary_report(df: pd.DataFrame, output_dir: str, alert_date: str):
    """
    Generate a compliance summary report CSV.
    This mimics the daily report a compliance team would receive.
    """
    os.makedirs(output_dir, exist_ok=True)

    # Full alert detail report
    detail_path = os.path.join(output_dir, f"sar_alerts_{alert_date}.csv")
    df.to_csv(detail_path, index=False)

    # Summary statistics report
    summary = {
        "report_date":              alert_date,
        "generated_at":             datetime.utcnow().isoformat(),
        "total_alerts":             len(df),
        "critical_alerts":          len(df[df["alert_severity"] == "CRITICAL"]),
        "high_alerts":              len(df[df["alert_severity"] == "HIGH"]),
        "medium_alerts":            len(df[df["alert_severity"] == "MEDIUM"]),
        "file_sar_immediately":     len(df[df["sar_recommendation"] == "FILE_SAR_IMMEDIATELY"]),
        "review_and_file":          len(df[df["sar_recommendation"] == "REVIEW_AND_FILE"]),
        "monitor":                  len(df[df["sar_recommendation"] == "MONITOR"]),
        "total_flagged_volume_usd": df["amount_usd"].sum(),
        "unique_customers_flagged": df["primary_customer_id"].nunique(),
        "confirmed_fraud_count":    df["confirmed_fraud"].sum(),
        "structuring_patterns":     len(df[df["alert_type"] == "STRUCTURING_PATTERN"]),
        "volume_spikes":            len(df[df["alert_type"] == "VOLUME_SPIKE"]),
        "high_risk_transactions":   len(df[df["alert_type"] == "HIGH_RISK_TRANSACTION"]),
    }

    summary_path = os.path.join(output_dir, f"sar_summary_{alert_date}.csv")
    pd.DataFrame([summary]).to_csv(summary_path, index=False)

    # Print compliance dashboard
    print(f"\n{'='*60}")
    print(f"  AML COMPLIANCE DAILY REPORT — {alert_date}")
    print(f"{'='*60}")
    print(f"  ALERT SUMMARY")
    print(f"  {'─'*55}")
    print(f"  Total alerts           : {summary['total_alerts']:,}")
    print(f"  ⛔ CRITICAL             : {summary['critical_alerts']:,}")
    print(f"  🔴 HIGH                 : {summary['high_alerts']:,}")
    print(f"  🟡 MEDIUM               : {summary['medium_alerts']:,}")
    print(f"")
    print(f"  SAR FILING QUEUE")
    print(f"  {'─'*55}")
    print(f"  File immediately       : {summary['file_sar_immediately']:,}")
    print(f"  Review & file          : {summary['review_and_file']:,}")
    print(f"  Monitor                : {summary['monitor']:,}")
    print(f"")
    print(f"  RISK EXPOSURE")
    print(f"  {'─'*55}")
    print(f"  Total flagged volume   : ${summary['total_flagged_volume_usd']:,.2f}")
    print(f"  Unique customers       : {summary['unique_customers_flagged']:,}")
    print(f"  Confirmed fraud        : {summary['confirmed_fraud_count']:,}")
    print(f"")
    print(f"  ALERT TYPES")
    print(f"  {'─'*55}")
    print(f"  High risk transactions : {summary['high_risk_transactions']:,}")
    print(f"  Volume spikes          : {summary['volume_spikes']:,}")
    print(f"  Structuring patterns   : {summary['structuring_patterns']:,}")
    print(f"{'='*60}")
    print(f"  Reports saved to: {output_dir}")
    print(f"{'='*60}\n")

    return detail_path, summary_path


def main():
    parser = argparse.ArgumentParser(description="Generate SAR compliance reports")
    parser.add_argument("--date",    type=str, default=str(date.today()))
    parser.add_argument("--output",  type=str, default="reports/")
    parser.add_argument("--project", type=str, default=GCP_PROJECT_ID)
    args = parser.parse_args()

    client = bigquery.Client(project=args.project)

    df = fetch_alerts(client, args.date)

    if df.empty:
        log.warning(f"No alerts found for {args.date}.")
        return

    generate_summary_report(df, args.output, args.date)


if __name__ == "__main__":
    main()
