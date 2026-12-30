-- Dimension copies and data marts in ClickHouse.
-- The pipeline reloads dimensions on each run and rebuilds marts for one month.

-- Same structure as the fact table. A month is loaded here first and then
-- swapped into fact_transactions with REPLACE PARTITION.
CREATE TABLE IF NOT EXISTS bank_dwh.fact_transactions_load AS bank_dwh.fact_transactions;

CREATE TABLE IF NOT EXISTS bank_dwh.dim_channel
(
    channel_id   UInt8,
    channel_name String,
    channel_type String
)
ENGINE = MergeTree ORDER BY channel_id;

-- Customer names stay in PostgreSQL.
CREATE TABLE IF NOT EXISTS bank_dwh.dim_customer
(
    customer_id UInt32,
    segment     LowCardinality(String),
    region      LowCardinality(String),
    client_type LowCardinality(String)
)
ENGINE = MergeTree ORDER BY customer_id;

CREATE TABLE IF NOT EXISTS bank_dwh.mart_channel_month
(
    month        Date,
    channel_name LowCardinality(String),
    currency     FixedString(3),
    transactions UInt64,
    amount       Decimal(18, 2),
    fee          Decimal(18, 2)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(month)
ORDER BY (month, channel_name, currency);

CREATE TABLE IF NOT EXISTS bank_dwh.mart_customer_month
(
    month        Date,
    customer_id  UInt32,
    segment      LowCardinality(String),
    region       LowCardinality(String),
    currency     FixedString(3),
    transactions UInt64,
    amount       Decimal(18, 2)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(month)
ORDER BY (month, customer_id, currency);
