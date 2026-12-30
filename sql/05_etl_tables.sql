-- Tables used by the Airflow pipeline in PostgreSQL.

-- Raw rows from the source files. Everything is text, checks come later.
CREATE TABLE IF NOT EXISTS stg_transactions (
    load_month       DATE NOT NULL,
    document_id      TEXT,
    transaction_time TEXT,
    account_number   TEXT,
    channel          TEXT,
    operation        TEXT,
    amount           TEXT,
    fee              TEXT,
    currency         TEXT,
    balance_before   TEXT,
    balance_after    TEXT
);
CREATE INDEX IF NOT EXISTS idx_stg_trx_month ON stg_transactions(load_month);

-- Rows that failed the checks, with the reason.
CREATE TABLE IF NOT EXISTS etl_rejected (
    load_month     DATE NOT NULL,
    document_id    TEXT,
    account_number TEXT,
    amount         TEXT,
    reason         TEXT NOT NULL
);

-- One row per loaded month.
CREATE TABLE IF NOT EXISTS etl_log (
    load_month      DATE PRIMARY KEY,
    rows_staged     INTEGER NOT NULL,
    rows_duplicate  INTEGER NOT NULL,
    rows_rejected   INTEGER NOT NULL,
    rows_postgres   INTEGER NOT NULL,
    rows_clickhouse INTEGER NOT NULL,
    amount_total    NUMERIC(20,2) NOT NULL,
    finished_at     TIMESTAMP NOT NULL DEFAULT now()
);
