# ecommerce-aws-lakehouse

An end-to-end e-commerce data engineering lakehouse project built with **PostgreSQL**, **Python (`pandas`, `psycopg`, `boto3`, `pyarrow`)**, **Docker**, and **S3-compatible object storage (AWS S3 / MinIO)**.

The pipeline simulates an OLTP source database seeded with the Brazilian E-Commerce (Olist) dataset, extracts tables incrementally using `updated_at` watermarks, and lands partitioned **Bronze Parquet** files in object storage.

---

## Project Structure

```text
ecommerce-aws-lakehouse/
├── infra/                          # Infrastructure configuration
├── src/
│   ├── ingestion/
│   │   ├── seed_olist_postgres.py  # Bootstraps & bulk-loads Olist CSVs into PostgreSQL
│   │   ├── extract_postgres_olist.py # Incremental OLTP-to-Bronze Parquet extractor
│   │   └── fetch_fx_rates.py       # External API ingestion (FX rates)
│   └── utils/
│       └── s3_client.py            # boto3 S3 / MinIO client & Parquet uploader
├── .env.example                    # Environment variable template
├── docker-compose.yml              # Local PostgreSQL (postgres_oltp) & MinIO services
├── requirements.txt                # Python dependencies
└── README.md
```

---

## Current Progress

- [x] Dockerized PostgreSQL OLTP source (`postgres_oltp`)
- [x] Explicit DDL + `TRUNCATE` + `COPY ... FROM STDIN` bulk seeding for all 9 Olist tables (`utf-8-sig` BOM-safe)
- [ ] Run and validate `extract_postgres_olist.py` → `s3_client.py` (Bronze Parquet upload)
- [ ] Replace deprecated `minio/minio:latest` image or connect directly to an AWS S3 bucket
- [ ] Run `fetch_fx_rates.py`
- [ ] Add Silver transformation layer (explicit casts, deduplication, joins) & `pytest` unit tests

---

## Prerequisites

- Docker & Docker Compose
- Python 3.11+
- [Olist Brazilian E-Commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (9 CSV files placed in `data/raw/olist/` — kept out of Git)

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

### 2. Start PostgreSQL (`postgres_oltp`)

> **Note:** Start `postgres_oltp` directly if your local `docker-compose.yml` still references `minio/minio:latest` (no longer publicly pullable from Docker Hub).

```bash
docker compose up -d postgres_oltp
docker compose ps
```

### 3. Seed PostgreSQL with Olist Data

Creates the 9 OLTP tables, truncates any existing rows, and streams the CSVs using PostgreSQL `COPY`:

```bash
PYTHONPATH=src python -m ingestion.seed_olist_postgres --data-dir data/raw/olist
```

### 4. Extract a Table to Bronze Parquet (S3 / MinIO)

Full extract (no watermark):

```bash
PYTHONPATH=src python -m ingestion.extract_postgres_olist \
  --table orders \
  --ingest-date 2026-12-23 \
  --bucket "$S3_BUCKET_NAME"
```

Incremental extract (rows newer than watermark):

```bash
PYTHONPATH=src python -m ingestion.extract_postgres_olist \
  --table orders \
  --ingest-date 2026-12-23 \
  --watermark "2026-12-23T00:00:00+00:00" \
  --bucket "$S3_BUCKET_NAME"
```

---

## Design Notes & Trade-offs

- **Readable, explicit SQL:** Prefers straightforward `CREATE TABLE IF NOT EXISTS`, `TRUNCATE`, and `COPY` statements over complex dynamic SQL strings.
- **UTF-8 BOM handling:** Uses `utf-8-sig` when reading Olist CSVs so headers like `product_category_name` match PostgreSQL column definitions cleanly.
- **Production improvements planned/noted:** Adding a persisted watermark state store, read-replica/chunked extraction, retry idempotency, and CDC (e.g., Debezium) to capture hard deletes.

---

## License

See [LICENSE](LICENSE) for details.