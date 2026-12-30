"""Integration tests. They need running PostgreSQL and ClickHouse with loaded dimensions.

They write to January 2024 and February 2024, the DAG later overwrites both months.
"""
import csv
from datetime import date

import pytest

from etl import steps

JANUARY = date(2024, 1, 1)
FEBRUARY = date(2024, 2, 1)
HEADER = ["document_id", "transaction_time", "account_number", "channel", "operation",
          "amount", "fee", "currency", "balance_before", "balance_after"]


@pytest.fixture
def account():
    with steps.postgres() as conn, conn.cursor() as cur:
        cur.execute("SELECT account_number FROM dim_account ORDER BY account_id LIMIT 1")
        return cur.fetchone()[0]


@pytest.fixture
def write_file(tmp_path, monkeypatch):
    monkeypatch.setenv("SOURCE_DIR", str(tmp_path))

    def write(month, rows):
        with open(tmp_path / f"transactions_{month:%Y-%m}.csv", "w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(HEADER)
            writer.writerows(rows)
    return write


def row(doc, day, account, amount="100.00", currency="RUB", channel="ATM", operation="Payment"):
    return [doc, f"{day} 12:00:00", account, channel, operation, amount, "1.00", currency, "500.00", "400.00"]


def run(month):
    steps.extract(month)
    counts = steps.transform(month)
    steps.load_dimensions()
    steps.load_facts(month)
    steps.build_marts(month)
    return counts, steps.reconcile(month, counts)


def clickhouse_rows(month):
    return steps.clickhouse().query(
        "SELECT count() FROM bank_dwh.fact_transactions "
        f"WHERE toYYYYMM(date) = {steps.partition_id(month)}").result_rows[0][0]


def test_bad_rows_are_rejected_with_a_reason(write_file, account):
    good = row("T-1", "2024-01-05", account, currency=" rub")
    write_file(JANUARY, [
        good, good,
        row("T-2", "2024-01-06", "NO-SUCH-ACCOUNT"),
        row("T-3", "2024-01-07", account, amount=""),
        row("T-4", "2024-01-08", account, channel="Fax"),
        row("T-5", "2024-01-09", account, operation="Gift"),
        row("T-6", "2024-02-01", account),
        row("T-7", "2024-01-31", account, amount="50.50"),
        row("", "2024-01-10", account),
        row("", "2024-01-11", account),
    ])
    counts, total = run(JANUARY)
    assert counts == {"staged": 10, "duplicates": 1, "rejected": 7, "loaded": 2}
    assert total == {"rows": 2, "amount": "150.50"}
    with steps.postgres() as conn, conn.cursor() as cur:
        cur.execute("SELECT document_id, reason FROM etl_rejected WHERE load_month = %s ORDER BY 1", (JANUARY,))
        assert cur.fetchall() == [
            ("T-2", "unknown account"), ("T-3", "bad amount"), ("T-4", "unknown channel"),
            ("T-5", "unknown operation"), ("T-6", "wrong date"),
            (None, "no document id"), (None, "no document id")]
        cur.execute("SELECT DISTINCT currency FROM fact_transactions WHERE document_id = 'T-1'")
        assert cur.fetchall() == [("RUB",)]


def test_rerun_does_not_double_the_month(write_file, account):
    write_file(JANUARY, [row(f"T-{i}", "2024-01-05", account) for i in range(10)])
    assert run(JANUARY) == run(JANUARY)
    assert clickhouse_rows(JANUARY) == 10


def test_corrected_file_replaces_only_its_month(write_file, account):
    write_file(JANUARY, [row(f"J-{i}", "2024-01-05", account) for i in range(10)])
    write_file(FEBRUARY, [row(f"F-{i}", "2024-02-05", account) for i in range(5)])
    run(JANUARY)
    run(FEBRUARY)
    write_file(JANUARY, [row(f"J-{i}", "2024-01-05", account) for i in range(7)])
    run(JANUARY)
    assert clickhouse_rows(JANUARY) == 7
    assert clickhouse_rows(FEBRUARY) == 5


def test_reconcile_fails_when_clickhouse_differs(write_file, account):
    write_file(JANUARY, [row(f"T-{i}", "2024-01-05", account) for i in range(10)])
    counts, _ = run(JANUARY)
    steps.clickhouse().command("ALTER TABLE bank_dwh.fact_transactions DROP PARTITION 202401")
    with pytest.raises(ValueError, match="fact_transactions"):
        steps.reconcile(JANUARY, counts)


def test_missing_and_empty_files_fail(write_file):
    with pytest.raises(FileNotFoundError):
        steps.extract(JANUARY)
    write_file(JANUARY, [])
    with pytest.raises(ValueError):
        steps.extract(JANUARY)
