import argparse
import logging
import os
from datetime import datetime, timezone
from typing import Optional

import pandas as pd
import psycopg

from src.ingestion.seed_olist_postgres import get_pg_connection
from src.utils.s3_client import upload_df_as_parquet

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("extract_postgres_olist")


def extract_table_incremental(
    conn: psycopg.Connection,
    table_name: str,
    watermark_ts: Optional[str] = None,
) -> pd.DataFrame:
    """Extract rows from Postgres incrementally using updated_at watermark."""
    if watermark_ts:
        query = f'SELECT * FROM "{table_name}" WHERE updated_at > %s ORDER BY updated_at ASC;'
        params = (watermark_ts,)
    else:
        query = f'SELECT * FROM "{table_name}" ORDER BY updated_at ASC;'
        params = ()

    with conn.cursor() as cur:
        cur.execute(query, params)
        rows = cur.fetchall()
        columns = [desc.name for desc in cur.description]

    df = pd.DataFrame(rows, columns=columns)
    df["extracted_at_utc"] = datetime.now(timezone.utc).isoformat()
    return df


def main() -> None:
    parser = argparse.ArgumentParser(description="Extract Olist table from Postgres to S3 Bronze Parquet")
    parser.add_argument("--table", required=True, help="Source table name in PostgreSQL")
    parser.add_argument("--ingest-date", required=True, help="Partition date (YYYY-MM-DD)")
    parser.add_argument("--watermark", default=None, help="Only pull rows with updated_at > watermark")
    parser.add_argument("--bucket", default=os.getenv("S3_BUCKET_NAME"), help="Target S3/MinIO bucket")
    args = parser.parse_args()

    if not args.bucket:
        raise ValueError("S3 bucket must be set via --bucket or S3_BUCKET_NAME")

    with get_pg_connection() as conn:
        df = extract_table_incremental(conn=conn, table_name=args.table, watermark_ts=args.watermark)

    if df.empty:
        logger.info("No new rows for table '%s' after watermark=%s", args.table, args.watermark)
        return

    run_ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    s3_key = f"bronze/{args.table}/ingest_date={args.ingest_date}/{args.table}_{run_ts}.parquet"
    upload_df_as_parquet(df=df, bucket=args.bucket, s3_key=s3_key)


if __name__ == "__main__":
    main()