import argparse
import csv
import logging
import os
from pathlib import Path

import psycopg
from psycopg import sql

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("seed_olist_postgres")

TABLE_FILES = {
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "order_reviews": "olist_order_reviews_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "products": "olist_products_dataset.csv",
    "product_category_translation": "product_category_name_translation.csv",
    "geolocation": "olist_geolocation_dataset.csv",
}

CREATE_TABLES_SQL = """
CREATE TABLE IF NOT EXISTS orders (
    order_id TEXT,
    customer_id TEXT,
    order_status TEXT,
    order_purchase_timestamp TEXT,
    order_approved_at TEXT,
    order_delivered_carrier_date TEXT,
    order_delivered_customer_date TEXT,
    order_estimated_delivery_date TEXT,
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS order_items (
    order_id TEXT,
    order_item_id TEXT,
    product_id TEXT,
    seller_id TEXT,
    shipping_limit_date TEXT,
    price TEXT,
    freight_value TEXT,
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS order_payments (
    order_id TEXT,
    payment_sequential TEXT,
    payment_type TEXT,
    payment_installments TEXT,
    payment_value TEXT,
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS order_reviews (
    review_id TEXT,
    order_id TEXT,
    review_score TEXT,
    review_comment_title TEXT,
    review_comment_message TEXT,
    review_creation_date TEXT,
    review_answer_timestamp TEXT,
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS customers (
    customer_id TEXT,
    customer_unique_id TEXT,
    customer_zip_code_prefix TEXT,
    customer_city TEXT,
    customer_state TEXT,
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS sellers (
    seller_id TEXT,
    seller_zip_code_prefix TEXT,
    seller_city TEXT,
    seller_state TEXT,
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS products (
    product_id TEXT,
    product_category_name TEXT,
    product_name_lenght TEXT,
    product_description_lenght TEXT,
    product_photos_qty TEXT,
    product_weight_g TEXT,
    product_length_cm TEXT,
    product_height_cm TEXT,
    product_width_cm TEXT,
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS product_category_translation (
    product_category_name TEXT,
    product_category_name_english TEXT,
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS geolocation (
    geolocation_zip_code_prefix TEXT,
    geolocation_lat TEXT,
    geolocation_lng TEXT,
    geolocation_city TEXT,
    geolocation_state TEXT,
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

TRUNCATE TABLE
    orders,
    order_items,
    order_payments,
    order_reviews,
    customers,
    sellers,
    products,
    product_category_translation,
    geolocation;
"""


def get_pg_connection() -> psycopg.Connection:
    return psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "olist_oltp"),
        user=os.getenv("POSTGRES_USER", "olist_admin"),
        password=os.getenv("POSTGRES_PASSWORD", "olist_pass"),
    )


def get_csv_columns(csv_path: Path) -> list[str]:
    with csv_path.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.reader(f)
        header = next(reader, None)
        if not header:
            raise ValueError(f"CSV file is empty: {csv_path}")
        return [col.strip() for col in header]


def seed_tables(data_dir: Path, conn: psycopg.Connection) -> None:
    with conn.cursor() as cur:
        cur.execute(CREATE_TABLES_SQL)

        for table_name, file_name in TABLE_FILES.items():
            csv_path = data_dir / file_name
            if not csv_path.exists():
                raise FileNotFoundError(f"Missing expected Olist file: {csv_path}")

            csv_cols = get_csv_columns(csv_path)
            copy_stmt = sql.SQL(
                "COPY {table} ({cols}) FROM STDIN WITH (FORMAT csv, HEADER true)"
            ).format(
                table=sql.Identifier(table_name),
                cols=sql.SQL(", ").join(sql.Identifier(c) for c in csv_cols),
            )

            with csv_path.open("r", encoding="utf-8-sig") as f, cur.copy(copy_stmt) as copy:
                while chunk := f.read(1024 * 1024):
                    copy.write(chunk)

            logger.info("Seeded PostgreSQL table '%s' from %s", table_name, file_name)

    conn.commit()


def main() -> None:
    parser = argparse.ArgumentParser(description="Seed Olist CSV datasets into PostgreSQL OLTP")
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=Path("data/raw/olist"),
        help="Directory containing Olist CSV files",
    )
    args = parser.parse_args()

    with get_pg_connection() as conn:
        seed_tables(data_dir=args.data_dir, conn=conn)


if __name__ == "__main__":
    main()