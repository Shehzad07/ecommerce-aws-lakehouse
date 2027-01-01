# ecommerce-aws-lakehouse

An end-to-end e-commerce data engineering lakehouse project built with **PostgreSQL**, **Python (`pandas`, `psycopg`, `boto3`, `pyarrow`, `numpy`)**, **Docker**, and **S3-compatible object storage (AWS S3 / MinIO)**.

The pipeline simulates an OLTP source database seeded with the Brazilian E-Commerce (Olist) dataset, extracts tables incrementally using `updated_at` watermarks, ingests daily FX rates from an external API, lands partitioned **Bronze Parquet** files in object storage, transforms them into deduplicated, FX-enriched **Silver Parquet** tables, and builds portfolio-ready **Gold analytics Parquet** tables.

---

## Project Structure

```text
ecommerce-aws-lakehouse/
├── infra/                          # Terraform configuration (main.tf, outputs.tf, variables.tf)
├── src/
│   ├── ingestion/
│   │   ├── seed_olist_postgres.py  # Bootstraps & bulk-loads Olist CSVs into PostgreSQL
│   │   ├── extract_postgres_olist.py # Incremental OLTP-to-Bronze Parquet extractor
│   │   └── fetch_fx_rates.py       # External API ingestion (BRL -> USD FX rates)
│   ├── transformation/
│   │   ├── __init__.py
│   │   ├── transform_silver.py     # Bronze-to-Silver deduplication, casts & BRL->USD FX joins
│   │   └── transform_gold.py       # Silver-to-Gold analytical aggregations & KPI tables
│   └── utils/
│       └── s3_client.py            # boto3 S3 / MinIO client & Parquet uploader
├── tests/
│   ├── __init__.py
│   └── test_transform_silver.py    # pytest unit tests for Silver transformations & FX joins
├── .env.example                    # Environment variable template
├── docker-compose.yml              # Local PostgreSQL (postgres_oltp) & MinIO services
├── requirements.txt                # Python dependencies
└── README.md
```

---

## Current Progress

- [x] Dockerized PostgreSQL OLTP source (`postgres_oltp`)
- [x] Explicit DDL + `TRUNCATE` + `COPY ... FROM STDIN` bulk seeding for all 9 Olist tables (`utf-8-sig` BOM-safe)
- [x] Docker Compose / MinIO object storage working locally (`ecommerce-lakehouse-dev`) with Bronze Parquet extracts for all 9 Olist tables (`ingest_date=2026-12-24`)
- [x] Executed `fetch_fx_rates.py` (`2026-02-08` to `2026-04-08`) and verified Bronze Parquet output (`bronze/fx_rates/ingest_date=2026-04-08/fx_brl_usd_20261225T052342Z.parquet`, 42 rows x 5 columns)
- [x] Implemented and ran Silver transformation layer (`src/transformation/transform_silver.py`) for `ingest_date=2026-12-24` with BRL-to-USD FX conversion (`price_usd`, `freight_value_usd`, `payment_value_usd`)
- [x] Added `pytest` unit tests for Silver transformations & FX join edge cases (`tests/test_transform_silver.py`)
- [x] Implemented and ran Gold analytics transformation layer (`src/transformation/transform_gold.py`) for `ingest_date=2026-12-24` generating 4 analytical Parquet tables under `gold/`
- [ ] Add `pytest` unit tests for Gold transformation layer (`tests/test_transform_gold.py`)
- [ ] Review and apply Terraform configuration in `infra/` for AWS S3 / lakehouse provisioning

---

## Prerequisites

- Docker & Docker Compose
- Python 3.11+
- [Olist Brazilian E-Commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (9 CSV files placed in `data/raw/olist/` - kept out of Git)

Required CSV files in `data/raw/olist/`:
- `olist_orders_dataset.csv`
- `olist_order_items_dataset.csv`
- `olist_order_payments_dataset.csv`
- `olist_order_reviews_dataset.csv`
- `olist_customers_dataset.csv`
- `olist_sellers_dataset.csv`
- `olist_products_dataset.csv`
- `product_category_name_translation.csv`
- `olist_geolocation_dataset.csv`

---

## Quick Start

### 1. Configure Environment & Dependencies

```bash
cp .env.example .env
set -a && source .env && set +a
pip install -r requirements.txt
```

### 2. Start PostgreSQL & MinIO

```bash
docker compose up -d postgres_oltp minio
docker compose ps
```

In VS Code / Codespaces, forward the MinIO console port (e.g., `9001`) from the **PORTS** panel if you want to browse buckets visually. When pausing work, prefer `docker compose stop` over `docker compose down -v` so containers and local data stay intact.

### 3. Seed PostgreSQL with Olist Data

Creates the 9 OLTP tables, truncates any existing rows, and streams the CSVs using PostgreSQL `COPY`:

```bash
python -m src.ingestion.seed_olist_postgres --data-dir data/raw/olist
```

### 4. Extract a Table to Bronze Parquet (S3 / MinIO)

Full extract (no watermark):

```bash
python -m src.ingestion.extract_postgres_olist \
  --table orders \
  --ingest-date 2026-12-24 \
  --bucket "${S3_BUCKET_NAME:-ecommerce-lakehouse-dev}"
```

Incremental extract (rows newer than watermark):

```bash
python -m src.ingestion.extract_postgres_olist \
  --table orders \
  --ingest-date 2026-12-24 \
  --watermark "2026-12-24T00:00:00+00:00" \
  --bucket "${S3_BUCKET_NAME:-ecommerce-lakehouse-dev}"
```

### 5. Ingest Historical FX Rates