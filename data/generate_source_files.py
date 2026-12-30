"""Prepares demo input for the Airflow pipeline.

Fills the dimensions in PostgreSQL and writes one CSV file per month, as if a
core banking system had exported its transactions. Some rows are broken on
purpose (duplicates, unknown accounts, empty amounts, messy currency codes),
so the pipeline has something to clean.

    python data/generate_source_files.py --rows 60000
"""
import argparse
import csv
import os
import random
from datetime import datetime, timedelta
from pathlib import Path

import psycopg2

import generate_sample_data as sample

DUPLICATE_SHARE = 0.010
MESSY_CURRENCY_SHARE = 0.020
UNKNOWN_ACCOUNT_SHARE = 0.003
EMPTY_AMOUNT_SHARE = 0.002

COLUMNS = ["document_id", "transaction_time", "account_number", "channel", "operation",
           "amount", "fee", "currency", "balance_before", "balance_after"]


def fill_dimensions(conn, customers):
    """Loads dimensions once. A second start leaves existing data alone."""
    with conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM dim_customer")
        if cur.fetchone()[0]:
            return False
        sample.load_dim_date(cur)
        sample.load_dim_channel(cur)
        sample.load_dim_transaction_type(cur)
        products = sample.load_dim_product(cur)
        clients = sample.load_dim_customer(cur, customers)
        sample.load_dim_account(cur, clients, products)
    return True


def months(start, end):
    current = start
    while current <= end:
        yield current
        current = (current + timedelta(days=32)).replace(day=1)


def make_rows(rng, month, count, accounts, first_id):
    next_month = (month + timedelta(days=32)).replace(day=1)
    seconds = int((next_month - month).total_seconds())
    channels = [name for name, _ in sample.CHANNELS]
    credit = {name: kind == "Credit" for name, kind in sample.TRANSACTION_TYPES}
    rows = []
    for i in range(count):
        account, currency = rng.choice(accounts)
        operation = rng.choice(list(credit))
        amount = round(rng.lognormvariate(8.5, 1.2), 2)
        before = round(amount + rng.uniform(0, 500_000), 2)
        after = round(before + amount if credit[operation] else before - amount, 2)
        moment = datetime(month.year, month.month, 1) + timedelta(seconds=rng.randrange(seconds))
        if rng.random() < MESSY_CURRENCY_SHARE:
            currency = f" {currency.lower()}"
        if rng.random() < UNKNOWN_ACCOUNT_SHARE:
            account = f"UNKNOWN{i:06d}"
        amount_text = "" if rng.random() < EMPTY_AMOUNT_SHARE else f"{amount:.2f}"
        rows.append([f"DOC-{first_id + i:09d}", moment.isoformat(sep=" "), account,
                     rng.choice(channels), operation, amount_text,
                     f"{round(amount * rng.choice([0, 0, 0, 0.005, 0.01]), 2):.2f}",
                     currency, f"{before:.2f}", f"{after:.2f}"])
    rows += rng.sample(rows, int(count * DUPLICATE_SHARE))
    rng.shuffle(rows)
    return rows


def write_files(conn, folder, total_rows):
    with conn, conn.cursor() as cur:
        cur.execute("SELECT account_number, currency FROM dim_account ORDER BY account_id")
        accounts = cur.fetchall()
    periods = list(months(sample.DATE_START.replace(day=1), sample.DATE_END))
    per_month = total_rows // len(periods)
    folder.mkdir(parents=True, exist_ok=True)
    rng = random.Random(42)
    for n, month in enumerate(periods):
        with open(folder / f"transactions_{month:%Y-%m}.csv", "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(COLUMNS)
            writer.writerows(make_rows(rng, month, per_month, accounts, n * per_month + 1))
    return len(periods)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dsn", default=os.getenv("DWH_DSN"))
    parser.add_argument("--folder", type=Path, default=Path(os.getenv("SOURCE_DIR", "data/source")))
    parser.add_argument("--customers", type=int, default=500)
    parser.add_argument("--rows", type=int, default=60_000)
    args = parser.parse_args()
    conn = psycopg2.connect(args.dsn)
    try:
        created = fill_dimensions(conn, args.customers)
        print("Dimensions loaded" if created else "Dimensions already exist, skipped")
        print(f"Source files written: {write_files(conn, args.folder, args.rows)}")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
