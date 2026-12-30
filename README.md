# Bank transactions DWH

Star schema data warehouse for bank transaction analytics. The repository has the PostgreSQL schema, a ClickHouse version of the fact table, a sample data generator and OLAP queries. You can run the PostgreSQL part locally with Docker Compose.

All data is synthetic. The design comes from my coursework on data warehouses at the Financial University (2025). For this repository I split the DDL into files and added the data generator and the Docker setup.

Stack: PostgreSQL 16, ClickHouse, Python 3.11 (Faker), Docker Compose.

## Why a separate warehouse

A bank's core systems handle many small transactions. Questions like "what was the volume by channel last quarter" scan millions of rows and compete with that work. The warehouse moves these queries to tables built for reading.

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        ABS[Core banking]
        CRM[CRM]
        DBO["Internet and mobile bank logs"]
        CARD["Card processing"]
        EXT["External sources"]
    end
    Sources --> ETL["ETL (Airflow, Python, SQL)"]
    ETL --> STG[("PostgreSQL<br>staging and dimensions")]
    STG --> DWH[("ClickHouse<br>fact_transactions")]
    DWH --> BI["Power BI / Superset"]
    STG --> BI
```

This is the target design. The repository implements the schemas, the indexes, the sample data load into PostgreSQL and the queries. The Airflow pipeline is described but not coded, and Docker Compose starts PostgreSQL only.

I use two databases in the design for different jobs. Customer and account records change, so they sit in PostgreSQL with transactions and foreign keys. The fact table only grows, so ClickHouse stores it by column and partitions it by month for fast aggregation.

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

## Planned ETL

1. Extract data from the source systems into staging without changes.
2. Remove duplicates by business key, normalize currency codes, calculate `date_id` and reject rows that have no matching dimension.
3. Load dimensions first, then facts in batches. Save the load time and row count so a failed run can restart without duplicates.

## Query example

`sql/04_analytical_queries.sql` has 10 queries: slice, dice, drill-down, drill-through, pivot and window functions. I ran them on generated data with 500 customers and 20,000 transactions for 2024 and 2025.

Volume by channel, October 2025:

| channel | transaction_count | total_amount |
|---|---|---|
| POS Terminal | 161 | 1,848,031.71 |
| ATM | 191 | 1,788,768.77 |
| Internet Banking | 162 | 1,684,878.96 |
| Mobile App | 156 | 1,469,787.86 |
| Branch | 179 | 1,401,512.87 |

The amounts are random. They show that the query works and say nothing about real banks.

## How to run

```bash
git clone https://github.com/ArkadiyOs23/Bank_Transactions_DWH.git
cd Bank_Transactions_DWH

# start PostgreSQL with the schema
docker compose up -d

# generate sample data
pip install psycopg2-binary faker
python data/generate_sample_data.py \
    --dsn "postgresql://dwh_user:dwh_pass@localhost:5432/bank_dwh" \
    --customers 500 --transactions 20000

# run the queries
psql "postgresql://dwh_user:dwh_pass@localhost:5432/bank_dwh" -f sql/04_analytical_queries.sql
```

## Files

```
sql/01_schema_postgresql.sql          star schema: 6 dimensions and the fact table
sql/02_schema_clickhouse.sql          fact table for ClickHouse (MergeTree)
sql/03_indexes_and_partitioning.sql   indexes and partitioning
sql/04_analytical_queries.sql         OLAP queries
data/generate_sample_data.py          sample data generator
docker-compose.yml                    PostgreSQL with the schema
```

Comments in the SQL and Python files are in Russian.

## License

MIT, see [LICENSE](LICENSE).
