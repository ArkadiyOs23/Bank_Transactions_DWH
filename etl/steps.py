"""ETL steps for one month of transactions.

Each step can run again for the same month and gives the same result.
Airflow calls these functions from dags/bank_dwh_monthly.py.
"""
import os
from datetime import date
from pathlib import Path

import clickhouse_connect
import psycopg2

BATCH = 50_000
FACT_COLUMNS = ["transaction_id", "date", "customer_id", "account_id", "channel_id", "type_id",
                "product_id", "amount", "fee", "currency", "transaction_time"]


def postgres():
    return psycopg2.connect(os.environ["DWH_DSN"])


def clickhouse():
    return clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "localhost"),
        port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
        username=os.getenv("CLICKHOUSE_USER", "default"),
        password=os.getenv("CLICKHOUSE_PASSWORD", ""),
    )


def partition_id(month: date) -> int:
    return month.year * 100 + month.month


def source_file(month: date) -> Path:
    return Path(os.getenv("SOURCE_DIR", "data/source")) / f"transactions_{month:%Y-%m}.csv"


def extract(month: date) -> int:
    """Copies the monthly file into staging as is."""
    path = source_file(month)
    if not path.exists():
        raise FileNotFoundError(f"No source file for {month:%Y-%m}: {path}")
    with postgres() as conn, conn.cursor() as cur, open(path, encoding="utf-8") as f:
        cur.execute("DELETE FROM stg_transactions WHERE load_month = %s", (month,))
        cur.execute("CREATE TEMP TABLE incoming (LIKE stg_transactions) ON COMMIT DROP")
        cur.execute("ALTER TABLE incoming DROP COLUMN load_month")
        cur.copy_expert("COPY incoming FROM STDIN WITH (FORMAT csv, HEADER true)", f)
        cur.execute("INSERT INTO stg_transactions SELECT %s, * FROM incoming", (month,))
        rows = cur.rowcount
    if rows == 0:
        raise ValueError(f"Source file for {month:%Y-%m} is empty")
    return rows


def transform(month: date) -> dict:
    """Cleans staging, looks up dimension keys and loads the PostgreSQL fact table."""
    with postgres() as conn, conn.cursor() as cur:
        cur.execute("""
            CREATE TEMP TABLE checked ON COMMIT DROP AS
            WITH cleaned AS (
                SELECT DISTINCT ON (COALESCE(document_id, ctid::TEXT))
                    document_id,
                    account_number,
                    amount                          AS raw_amount,
                    NULLIF(amount, '')::NUMERIC     AS amount,
                    fee::NUMERIC                    AS fee,
                    UPPER(TRIM(currency))           AS currency,
                    transaction_time::TIMESTAMP     AS transaction_time,
                    balance_before::NUMERIC         AS balance_before,
                    balance_after::NUMERIC          AS balance_after,
                    TRIM(channel)                   AS channel,
                    TRIM(operation)                 AS operation
                FROM stg_transactions
                WHERE load_month = %(month)s
                ORDER BY COALESCE(document_id, ctid::TEXT), transaction_time
            )
            SELECT
                c.*, d.date_id, a.customer_id, a.account_id, a.product_id, ch.channel_id, t.type_id,
                CASE
                    WHEN c.document_id IS NULL             THEN 'no document id'
                    WHEN c.amount IS NULL OR c.amount <= 0 THEN 'bad amount'
                    WHEN a.account_id IS NULL              THEN 'unknown account'
                    WHEN ch.channel_id IS NULL             THEN 'unknown channel'
                    WHEN t.type_id IS NULL                 THEN 'unknown operation'
                    WHEN d.date_id IS NULL
                      OR DATE_TRUNC('month', c.transaction_time) <> %(month)s THEN 'wrong date'
                END AS reason
            FROM cleaned c
            LEFT JOIN dim_account a          ON a.account_number = c.account_number
            LEFT JOIN dim_channel ch         ON ch.channel_name = c.channel
            LEFT JOIN dim_transaction_type t ON t.type_name = c.operation
            LEFT JOIN dim_date d             ON d.calendar_date = c.transaction_time::DATE
        """, {"month": month})

        cur.execute("DELETE FROM etl_rejected WHERE load_month = %s", (month,))
        cur.execute("""
            INSERT INTO etl_rejected (load_month, document_id, account_number, amount, reason)
            SELECT %s, document_id, account_number, raw_amount, reason FROM checked WHERE reason IS NOT NULL
        """, (month,))
        rejected = cur.rowcount

        cur.execute("""
            DELETE FROM fact_transactions
            WHERE transaction_time >= %(month)s
              AND transaction_time < %(month)s + INTERVAL '1 month'
        """, {"month": month})
        cur.execute("""
            INSERT INTO fact_transactions
                (date_id, customer_id, account_id, channel_id, type_id, product_id, amount, fee,
                 currency, transaction_time, balance_before, balance_after, document_id)
            SELECT date_id, customer_id, account_id, channel_id, type_id, product_id, amount, fee,
                   currency, transaction_time, balance_before, balance_after, document_id
            FROM checked
            WHERE reason IS NULL
            ORDER BY transaction_time, document_id
        """)
        loaded = cur.rowcount
        cur.execute("SELECT COUNT(*) FROM stg_transactions WHERE load_month = %s", (month,))
        staged = cur.fetchone()[0]
    return {"staged": staged, "duplicates": staged - rejected - loaded, "rejected": rejected, "loaded": loaded}


def load_dimensions() -> None:
    """Refreshes the small dimension copies in ClickHouse."""
    client = clickhouse()
    with postgres() as conn, conn.cursor() as cur:
        for table, columns in [
            ("dim_channel", ["channel_id", "channel_name", "channel_type"]),
            ("dim_customer", ["customer_id", "segment", "region", "client_type"]),
        ]:
            cur.execute(f"SELECT {', '.join(columns)} FROM {table}")
            rows = cur.fetchall()
            client.command(f"TRUNCATE TABLE bank_dwh.{table}")
            client.insert(f"bank_dwh.{table}", rows, column_names=columns)


def load_facts(month: date) -> int:
    """Loads one month to a side table, then swaps the whole partition."""
    client = clickhouse()
    client.command("TRUNCATE TABLE bank_dwh.fact_transactions_load")
    total = 0
    with postgres() as conn, conn.cursor(name="facts") as cur:
        cur.itersize = BATCH
        cur.execute("""
            SELECT f.transaction_id, d.calendar_date, f.customer_id, f.account_id, f.channel_id, f.type_id,
                   f.product_id, f.amount, f.fee, f.currency, f.transaction_time
            FROM fact_transactions f
            JOIN dim_date d ON d.date_id = f.date_id
            WHERE f.transaction_time >= %(month)s
              AND f.transaction_time < %(month)s + INTERVAL '1 month'
        """, {"month": month})
        while rows := cur.fetchmany(BATCH):
            client.insert("bank_dwh.fact_transactions_load", rows, column_names=FACT_COLUMNS)
            total += len(rows)
    client.command(
        f"ALTER TABLE bank_dwh.fact_transactions "
        f"REPLACE PARTITION {partition_id(month)} FROM bank_dwh.fact_transactions_load"
    )
    return total


def build_marts(month: date) -> None:
    """Rebuilds both marts for the month."""
    client = clickhouse()
    part = partition_id(month)
    for mart in ("mart_channel_month", "mart_customer_month"):
        client.command(f"ALTER TABLE bank_dwh.{mart} DROP PARTITION {part}")
    client.command(f"""
        INSERT INTO bank_dwh.mart_channel_month
        SELECT toStartOfMonth(f.date), c.channel_name, f.currency, count(), sum(f.amount), sum(f.fee)
        FROM bank_dwh.fact_transactions AS f
        INNER JOIN bank_dwh.dim_channel AS c ON c.channel_id = f.channel_id
        WHERE toYYYYMM(f.date) = {part}
        GROUP BY 1, 2, 3
    """)
    client.command(f"""
        INSERT INTO bank_dwh.mart_customer_month
        SELECT toStartOfMonth(f.date), f.customer_id, c.segment, c.region, f.currency, count(), sum(f.amount)
        FROM bank_dwh.fact_transactions AS f
        INNER JOIN bank_dwh.dim_customer AS c ON c.customer_id = f.customer_id
        WHERE toYYYYMM(f.date) = {part}
        GROUP BY 1, 2, 3, 4, 5
    """)


def reconcile(month: date, counts: dict) -> dict:
    """Compares PostgreSQL, ClickHouse and both marts. Any difference fails the run."""
    client = clickhouse()
    part = partition_id(month)
    with postgres() as conn, conn.cursor() as cur:
        cur.execute("""
            SELECT COUNT(*), COALESCE(SUM(amount), 0) FROM fact_transactions
            WHERE transaction_time >= %(month)s AND transaction_time < %(month)s + INTERVAL '1 month'
        """, {"month": month})
        expected = cur.fetchone()
        found = {
            "fact_transactions": client.query(
                "SELECT count(), sum(amount) FROM bank_dwh.fact_transactions "
                f"WHERE toYYYYMM(date) = {part}").result_rows[0],
        }
        for mart in ("mart_channel_month", "mart_customer_month"):
            found[mart] = client.query(
                f"SELECT sum(transactions), sum(amount) FROM bank_dwh.{mart} "
                f"WHERE toYYYYMM(month) = {part}").result_rows[0]
        wrong = {name: value for name, value in found.items() if tuple(value) != tuple(expected)}
        if wrong:
            raise ValueError(f"{month:%Y-%m}: PostgreSQL has {expected}, ClickHouse has {wrong}")

        cur.execute("""
            INSERT INTO etl_log (load_month, rows_staged, rows_duplicate, rows_rejected,
                                 rows_postgres, rows_clickhouse, amount_total)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (load_month) DO UPDATE SET
                rows_staged = EXCLUDED.rows_staged,
                rows_duplicate = EXCLUDED.rows_duplicate,
                rows_rejected = EXCLUDED.rows_rejected,
                rows_postgres = EXCLUDED.rows_postgres,
                rows_clickhouse = EXCLUDED.rows_clickhouse,
                amount_total = EXCLUDED.amount_total,
                finished_at = now()
        """, (month, counts["staged"], counts["duplicates"], counts["rejected"],
              expected[0], found["fact_transactions"][0], expected[1]))
    return {"rows": expected[0], "amount": str(expected[1])}
