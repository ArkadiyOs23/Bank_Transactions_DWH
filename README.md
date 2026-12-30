# Bank transactions DWH

Star schema data warehouse for bank transaction analytics. An Airflow pipeline takes monthly CSV files, cleans them in PostgreSQL, loads the facts into ClickHouse and builds two data marts. Docker Compose describes the whole stack.

All data is synthetic. The design comes from my coursework on data warehouses at the Financial University (2025). For this repository I split the DDL into files, then added the data generator, the Airflow pipeline and the Docker setup.

Stack: PostgreSQL 16, ClickHouse 25.8, Airflow 3.2, Python, Docker Compose, GitHub Actions.

## Why a separate warehouse

A bank's core systems handle many small transactions. Questions like "what was the volume by channel last quarter" scan millions of rows and compete with that work. The warehouse moves these queries to tables built for reading.

## Architecture

```mermaid
flowchart LR
    CSV["Monthly CSV files"] --> STG[("PostgreSQL<br>stg_transactions")]
    STG --> PG[("PostgreSQL<br>dimensions and facts")]
    STG --> REJ["etl_rejected"]
    PG --> CH[("ClickHouse<br>fact_transactions")]
    CH --> M["Data marts<br>by channel, by customer"]
    PG --> CHECK{"Totals match?"}
    M --> CHECK
    CHECK --> LOG["etl_log"]
```

The CSV files stand in for an export from a core banking system. A script generates them and breaks some rows on purpose.

The two databases do different jobs. Customer and account records change, so they sit in PostgreSQL with transactions and foreign keys. The fact table only grows, so ClickHouse keeps a copy stored by column and partitions it by month for fast aggregation.

## Data model

One fact table and six dimensions, following Kimball. Each dimension is one join away from the fact table.

```mermaid
erDiagram
    DIM_CUSTOMER ||--o{ FACT_TRANSACTIONS : "makes"
    DIM_DATE ||--o{ FACT_TRANSACTIONS : "happens on"
    DIM_ACCOUNT ||--o{ FACT_TRANSACTIONS : "used in"
    DIM_CHANNEL ||--o{ FACT_TRANSACTIONS : "through"
    DIM_TRANSACTION_TYPE ||--o{ FACT_TRANSACTIONS : "classified as"
    DIM_PRODUCT ||--o{ FACT_TRANSACTIONS : "relates to"
    DIM_CUSTOMER ||--o{ DIM_ACCOUNT : "owns"
    DIM_PRODUCT ||--o{ DIM_ACCOUNT : "product type"

    DIM_CUSTOMER {
        int customer_id PK
        string full_name
        date birth_date
        string segment
        string region
        string client_type
        int risk_rating
    }
    DIM_DATE {
        int date_id PK
        date calendar_date
        int day_of_week
        int month
        int quarter
        int year
        bool is_weekend
    }
    DIM_ACCOUNT {
        int account_id PK
        string account_number
        int customer_id FK
        int product_id FK
        string account_type
        string currency
        date open_date
        date close_date
    }
    DIM_CHANNEL {
        int channel_id PK
        string channel_name
        string channel_type
    }
    DIM_TRANSACTION_TYPE {
        int type_id PK
        string type_name
        string category
    }
    DIM_PRODUCT {
        int product_id PK
        string product_name
        string product_category
    }
    FACT_TRANSACTIONS {
        bigint transaction_id PK
        int date_id FK
        int customer_id FK
        int account_id FK
        int channel_id FK
        int type_id FK
        int product_id FK
        numeric amount
        numeric fee
        string currency
        timestamp transaction_time
        numeric balance_before
        numeric balance_after
        string document_id
    }
```

I chose a star over a snowflake because these dimensions are small and flat, so splitting them would add joins without saving much space.

`dim_customer` can change over time (for example, the segment). The design calls for SCD type 2, with a new row for each change. The demo stores only the current state. Adding `valid_from`, `valid_to` and `is_current` is the next step.

## Partitioning and indexes

- PostgreSQL has indexes on `date_id`, `customer_id` and `account_id`, the columns used in filters and joins. `sql/03_indexes_and_partitioning.sql` also shows monthly range partitioning as a commented example.
- The ClickHouse table uses `PARTITION BY toYYYYMM(date)` and `ORDER BY (date, customer_id)`.
- Foreign keys stay on the fact table because the demo is small and they catch load errors. At bank scale I would drop them and check references during the load.

## Pipeline

The DAG `bank_dwh_monthly` runs once per month of data. On the first start Airflow catches up on 24 months, from January 2024 to December 2025, one month at a time.

1. `extract_to_staging` copies the CSV file into `stg_transactions` as text.
2. `transform_to_postgres` removes duplicates by `document_id`, fixes currency codes, looks up dimension keys and loads the fact table. Rows with an empty amount or an unknown account go to `etl_rejected` with the reason.
3. `load_dimensions` refreshes the channel and customer copies in ClickHouse. Customer names stay in PostgreSQL.
4. `load_facts` writes the month to a side table and swaps it in with `REPLACE PARTITION`, so nobody reads a half loaded month from the fact table.
5. `build_marts` rebuilds `mart_channel_month` and `mart_customer_month` for that month.
6. `reconcile` compares row counts and amounts in PostgreSQL, ClickHouse and both marts. If they differ, the run fails. If they match, it writes a row to `etl_log`.

You can rerun any month. Each step replaces the data for its month, so a second run gives the same totals.

One full load with the default settings:

| | rows |
|---|---|
| in the CSV files | 60,600 |
| duplicates removed | 600 |
| rejected, unknown account | 200 |
| rejected, empty amount | 129 |
| loaded to PostgreSQL and ClickHouse | 59,671 |

I got these numbers on a local run without Docker: Airflow 3.2.2, PostgreSQL 16 and chdb, the embedded version of the ClickHouse engine. All 24 DAG runs passed, and so did the tests in `tests/`. I have not run the full Docker Compose stack yet.

The workflow in `.github/workflows/pipeline.yml` is there for that check. It starts the containers, runs the tests, loads all 24 months through Airflow and compares the totals.

## Query examples

Rouble volume by channel in October 2025, from the ClickHouse mart:

```sql
SELECT channel_name, transactions, amount,
       round(100 * amount / sum(amount) OVER (), 1) AS share
FROM bank_dwh.mart_channel_month
WHERE month = '2025-10-01' AND currency = 'RUB'
ORDER BY amount DESC;
```

| channel_name | transactions | amount | share |
|---|---|---|---|
| Branch | 486 | 5,233,727.29 | 22.5 |
| ATM | 453 | 4,634,964.37 | 19.9 |
| POS Terminal | 463 | 4,480,410.86 | 19.3 |
| Mobile App | 462 | 4,462,936.34 | 19.2 |
| Internet Banking | 463 | 4,443,066.36 | 19.1 |

The amounts are random. They show that the query works and say nothing about real banks.

`sql/04_analytical_queries.sql` has 10 more queries for PostgreSQL: slice, dice, drill-down, drill-through, pivot and window functions.

## How to run

You need Docker and about 4 GB of free memory.

```bash
git clone https://github.com/ArkadiyOs23/Bank_Transactions_DWH.git
cd Bank_Transactions_DWH
docker compose up -d --build
```

Open http://localhost:8080 to watch the DAG. It starts by itself and loads the 24 months one by one. The web page has no login, so Compose opens the ports on localhost only.

```bash
# load history
docker compose exec postgres psql -U dwh_user -d bank_dwh -c "SELECT * FROM etl_log ORDER BY load_month"

# queries on the marts
docker compose exec clickhouse clickhouse-client -u dwh_user --password dwh_pass

# queries on PostgreSQL
docker compose exec -T postgres psql -U dwh_user -d bank_dwh < sql/04_analytical_queries.sql

# stop and delete the data
docker compose down -v
```

`data/generate_sample_data.py` fills PostgreSQL directly, without Airflow and ClickHouse. Use it on an empty database.

## Files

```
dags/bank_dwh_monthly.py              Airflow DAG
etl/steps.py                          ETL steps the DAG calls
sql/01_schema_postgresql.sql          star schema: 6 dimensions and the fact table
sql/02_schema_clickhouse.sql          fact table for ClickHouse (MergeTree)
sql/03_indexes_and_partitioning.sql   indexes and partitioning
sql/04_analytical_queries.sql         OLAP queries for PostgreSQL
sql/05_etl_tables.sql                 staging, rejected rows and load log
sql/06_clickhouse_marts.sql           dimension copies and data marts
data/generate_source_files.py         monthly CSV files for the pipeline
data/generate_sample_data.py          sample data generator for PostgreSQL
tests/                                ETL tests and the final check
.github/workflows/pipeline.yml        full check in Docker
requirements-dev.txt                  packages for running the tests
airflow/Dockerfile                    Airflow image with database drivers
docker-compose.yml                    PostgreSQL, ClickHouse and Airflow
```

Comments in `sql/01` to `sql/04` and in `generate_sample_data.py` are in Russian.

## License

MIT, see [LICENSE](LICENSE).
