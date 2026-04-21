"""
scripts/generate_sample_data.py

Generates synthetic PaySim-style financial transaction data locally.
Run this if you don't have the Kaggle dataset.

Usage:
    python scripts/generate_sample_data.py --rows 100000 --output data/transactions.csv
"""

import argparse
import random
import csv
import os
import sys
from datetime import datetime, timedelta
from faker import Faker

fake = Faker()
random.seed(42)

# ─── Transaction Types (mirrors PaySim dataset) ───────────────────────────────
TRANSACTION_TYPES = ["PAYMENT", "TRANSFER", "CASH_OUT", "CASH_IN", "DEBIT"]

# Fraud is mostly in TRANSFER and CASH_OUT — mirrors real PaySim distribution
FRAUD_ELIGIBLE_TYPES = ["TRANSFER", "CASH_OUT"]

# ─── Customer Risk Tiers ──────────────────────────────────────────────────────
RISK_TIERS = {
    "LOW":    {"weight": 0.70, "avg_tx_amount": 500,    "max_tx_amount": 5_000},
    "MEDIUM": {"weight": 0.20, "avg_tx_amount": 3_000,  "max_tx_amount": 25_000},
    "HIGH":   {"weight": 0.10, "avg_tx_amount": 15_000, "max_tx_amount": 200_000},
}


def generate_customer_pool(n: int = 1000) -> list[dict]:
    """Generate a pool of synthetic customers with risk tiers."""
    customers = []
    tiers = list(RISK_TIERS.keys())
    weights = [RISK_TIERS[t]["weight"] for t in tiers]

    for i in range(n):
        tier = random.choices(tiers, weights=weights, k=1)[0]
        customers.append({
            "customer_id": f"C{str(i).zfill(8)}",
            "name": fake.name(),
            "country": fake.country_code(),
            "risk_tier": tier,
            "account_open_date": fake.date_between(start_date="-5y", end_date="-6m"),
            "avg_monthly_volume": RISK_TIERS[tier]["avg_tx_amount"] * random.uniform(5, 30),
        })
    return customers


def generate_transactions(customers: list[dict], n_rows: int, fraud_rate: float = 0.0013) -> list[dict]:
    """
    Generate synthetic transactions.
    fraud_rate of 0.13% mirrors the PaySim dataset distribution.
    """
    transactions = []
    base_time = datetime(2024, 1, 1, 0, 0, 0)

    for i in range(n_rows):
        sender = random.choice(customers)
        receiver = random.choice(customers)

        # Avoid self-transactions
        while receiver["customer_id"] == sender["customer_id"]:
            receiver = random.choice(customers)

        tx_type = random.choice(TRANSACTION_TYPES)
        tier = RISK_TIERS[sender["risk_tier"]]

        # Amount skewed by risk tier
        amount = round(random.lognormvariate(
            mu=len(str(int(tier["avg_tx_amount"]))),
            sigma=1.2
        ), 2)
        amount = min(amount, tier["max_tx_amount"])
        amount = max(amount, 1.0)

        # Simulate step (hour of simulation, like PaySim)
        step = random.randint(1, 744)   # 31 days * 24 hours
        timestamp = base_time + timedelta(hours=step)

        # Fraud logic: only on eligible types, weighted by risk tier
        is_fraud = 0
        fraud_prob = fraud_rate
        if tx_type in FRAUD_ELIGIBLE_TYPES:
            if sender["risk_tier"] == "HIGH":
                fraud_prob *= 10
            elif sender["risk_tier"] == "MEDIUM":
                fraud_prob *= 3

            if random.random() < fraud_prob:
                is_fraud = 1
                # Fraudulent transactions drain the account — set amount higher
                amount = round(random.uniform(tier["avg_tx_amount"], tier["max_tx_amount"]), 2)

        # Simulate old/new balance (simplified)
        old_balance_orig = round(random.uniform(amount, amount * 5), 2)
        new_balance_orig = round(old_balance_orig - amount, 2) if tx_type in ["TRANSFER", "PAYMENT", "CASH_OUT", "DEBIT"] else round(old_balance_orig + amount, 2)
        old_balance_dest = round(random.uniform(0, 50_000), 2)
        new_balance_dest = round(old_balance_dest + amount, 2) if tx_type in ["TRANSFER", "CASH_IN"] else old_balance_dest

        transactions.append({
            "transaction_id":    f"TX{str(i).zfill(10)}",
            "step":              step,
            "transaction_type":  tx_type,
            "amount":            amount,
            "sender_id":         sender["customer_id"],
            "sender_name":       sender["name"],
            "old_balance_orig":  old_balance_orig,
            "new_balance_orig":  new_balance_orig,
            "receiver_id":       receiver["customer_id"],
            "receiver_name":     receiver["name"],
            "old_balance_dest":  old_balance_dest,
            "new_balance_dest":  new_balance_dest,
            "is_fraud":          is_fraud,
            "is_flagged_fraud":  1 if amount > 200_000 else 0,  # Rules-based flag
            "transaction_ts":    timestamp.isoformat(),
            "currency":          "USD",
            "channel":           random.choice(["MOBILE", "WEB", "BRANCH", "ATM"]),
            "country_origin":    sender["country"],
            "country_dest":      receiver["country"],
        })

    return transactions


def generate_customer_csv(customers: list[dict], output_path: str):
    """Save customer data as CSV (simulates SAS export)."""
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=customers[0].keys())
        writer.writeheader()
        writer.writerows(customers)
    print(f"✅ Customer data saved: {output_path} ({len(customers)} records)")


def generate_transaction_csv(transactions: list[dict], output_path: str):
    """Save transaction data as CSV."""
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=transactions[0].keys())
        writer.writeheader()
        writer.writerows(transactions)

    fraud_count = sum(1 for t in transactions if t["is_fraud"] == 1)
    print(f"✅ Transaction data saved: {output_path}")
    print(f"   Total transactions : {len(transactions):,}")
    print(f"   Fraudulent         : {fraud_count:,} ({fraud_count/len(transactions)*100:.2f}%)")


def main():
    parser = argparse.ArgumentParser(description="Generate synthetic AML transaction data")
    parser.add_argument("--rows",       type=int,   default=100_000, help="Number of transactions")
    parser.add_argument("--customers",  type=int,   default=1_000,   help="Number of unique customers")
    parser.add_argument("--fraud-rate", type=float, default=0.0013,  help="Base fraud rate")
    parser.add_argument("--output-dir", type=str,   default="data",  help="Output directory")
    args = parser.parse_args()

    print(f"\n{'='*55}")
    print(f"  AML Pipeline — Synthetic Data Generator")
    print(f"{'='*55}")
    print(f"  Transactions : {args.rows:,}")
    print(f"  Customers    : {args.customers:,}")
    print(f"  Fraud rate   : {args.fraud_rate*100:.2f}%")
    print(f"{'='*55}\n")

    print("🔄 Generating customer pool...")
    customers = generate_customer_pool(args.customers)
    generate_customer_csv(customers, f"{args.output_dir}/customers.csv")

    print("\n🔄 Generating transactions...")
    transactions = generate_transactions(customers, args.rows, args.fraud_rate)
    generate_transaction_csv(transactions, f"{args.output_dir}/transactions.csv")

    print(f"\n✅ Done. Files saved to ./{args.output_dir}/")
    print("   Next step: python ingestion/paysim_loader.py\n")


if __name__ == "__main__":
    main()
