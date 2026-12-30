"""Waits until the DAG has loaded all months, then compares totals in both databases."""
import sys
import time

from etl import steps

MONTHS = 24
TIMEOUT = 1200


def loaded_months():
    with steps.postgres() as conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM etl_log")
        return cur.fetchone()[0]


def main():
    deadline = time.time() + TIMEOUT
    while (done := loaded_months()) < MONTHS:
        if time.time() > deadline:
            sys.exit(f"Only {done} of {MONTHS} months loaded")
        print(f"{done} of {MONTHS} months loaded", flush=True)
        time.sleep(15)

    with steps.postgres() as conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*), SUM(amount) FROM fact_transactions")
        expected = cur.fetchone()
        cur.execute("SELECT SUM(rows_staged), SUM(rows_duplicate), SUM(rows_rejected) FROM etl_log")
        staged, duplicates, rejected = cur.fetchone()
    client = steps.clickhouse()
    print("server", client.server_version)
    print("source rows", staged, "duplicates", duplicates, "rejected", rejected)
    print("PostgreSQL", *expected)
    for query in ("SELECT count(), sum(amount) FROM bank_dwh.fact_transactions",
                  "SELECT sum(transactions), sum(amount) FROM bank_dwh.mart_channel_month",
                  "SELECT sum(transactions), sum(amount) FROM bank_dwh.mart_customer_month"):
        found = client.query(query).result_rows[0]
        print(query.split()[-1], *found)
        if tuple(found) != tuple(expected):
            sys.exit("Totals differ")


if __name__ == "__main__":
    main()
