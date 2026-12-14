import argparse
import logging
import os
from pathlib import Path

import pandas as pd
import psycopg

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


def get_pg_connection() -> psycopg.Connection:
    return psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "olist_oltp"),
        user=os.getenv("POSTGRES_USER", "olist_admin"),
        password=os.getenv("POSTGRES_PASSWORD", "olist_pass"),
    )


def seed_tables(data_dir: Path, conn: psycopg.Connection) -> None:
    with conn.cursor() as cur:
        for table_name, file_name in TABLE_FILES.items():
            csv_path = data_dir / file_name
            if not csv_path.exists():
                raise FileNotFoundError(f"Missing expected Olist file: {csv_path}")

            df = pd.read_csv(csv_path)
            df["updated_at"] = pd.Timestamp.utcnow().isoformat()

            cols = list(df.columns)
            col_defs = ", ".join(f'"{c}" TEXT' for c in cols)
            placeholders = ", ".join(["%s"] * len(cols))
            quoted_cols = ", ".join(f'"{c}"' for c in cols)

            cur.execute(f'DROP TABLE IF EXISTS "{table_name}" CASCADE;')
            cur.execute(f'CREATE TABLE "{table_name}" ({col_defs});')

            rows = [tuple(None if pd.isna(v) else str(v) for v in row) for row in df.itertuples(index=False)]
            cur.executemany(
                f'INSERT INTO "{table_name}" ({quoted_cols}) VALUES ({placeholders});',
                rows,
            )
            logger.info("Loaded %d rows into PostgreSQL table '%s'", len(rows), table_name)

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