import argparse
import io
import logging
import os
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple

import boto3
import pandas as pd

from src.utils.s3_client import upload_df_as_parquet

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("transform_silver")

# Primary keys used to deduplicate Olist Bronze extracts when building Silver tables
TABLE_DEDUP_KEYS: Dict[str, List[str]] = {
    "orders": ["order_id"],
    "order_items": ["order_id", "order_item_id"],
    "order_payments": ["order_id", "payment_sequential"],
    "order_reviews": ["review_id", "order_id"],
    "customers": ["customer_id"],
    "sellers": ["seller_id"],
    "products": ["product_id"],
    "geolocation": ["geolocation_zip_code_prefix", "geolocation_lat", "geolocation_lng"],
    "product_category_translation": ["product_category_name"],
}

BRL_AMOUNT_COLUMNS: Dict[str, List[str]] = {
    "order_items": ["price", "freight_value"],
    "order_payments": ["payment_value"],
}


def get_s3_client() -> boto3.client:
    """Create an S3/MinIO client using the same environment variables as your ingestion layer."""
    endpoint_url = os.getenv("S3_ENDPOINT_URL") or os.getenv("AWS_ENDPOINT_URL")
    region = os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION") or "us-east-1"
    kwargs = {"region_name": region}
    if endpoint_url:
        kwargs["endpoint_url"] = endpoint_url
    return boto3.client("s3", **kwargs)


def list_bronze_keys(s3_client, bucket: str, prefix: str) -> List[str]:
    """Return all Parquet object keys under a Bronze prefix, sorted deterministically."""
    paginator = s3_client.get_paginator("list_objects_v2")
    keys: List[str] = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith(".parquet"):
                keys.append(key)
    return sorted(keys)


def read_parquet_prefix(s3_client, bucket: str, prefix: str) -> pd.DataFrame:
    """Read and concatenate all Parquet files under a Bronze prefix."""
    keys = list_bronze_keys(s3_client, bucket, prefix)
    if not keys:
        raise FileNotFoundError(f"No Parquet objects found at s3://{bucket}/{prefix}")

    frames: List[pd.DataFrame] = []
    for key in keys:
        body = s3_client.get_object(Bucket=bucket, Key=key)["Body"].read()
        frames.append(pd.read_parquet(io.BytesIO(body)))
    return pd.concat(frames, ignore_index=True)


def load_fx_rates(s3_client, bucket: str, fx_prefix: str = "bronze/fx_rates/") -> pd.DataFrame:
    """Load BRL -> USD FX rates from Bronze and normalize to a daily lookup table."""
    fx_df = read_parquet_prefix(s3_client, bucket, fx_prefix)

    date_col = next((c for c in ["fx_date", "rate_date", "date"] if c in fx_df.columns), None)
    rate_col = next((c for c in ["exchange_rate", "brl_to_usd", "rate"] if c in fx_df.columns), None)
    if not date_col or not rate_col:
        raise ValueError(f"FX table missing date/rate columns. Found: {list(fx_df.columns)}")

    fx_clean = fx_df[[date_col, rate_col]].copy()
    fx_clean["fx_date"] = pd.to_datetime(fx_clean[date_col], utc=True).dt.tz_convert(None).dt.normalize()
    fx_clean["exchange_rate_brl_to_usd"] = pd.to_numeric(fx_clean[rate_col], errors="raise")
    fx_clean = (
        fx_clean.dropna(subset=["fx_date", "exchange_rate_brl_to_usd"])
        .sort_values("fx_date")
        .drop_duplicates(subset=["fx_date"], keep="last")
        [["fx_date", "exchange_rate_brl_to_usd"]]
        .reset_index(drop=True)
    )
    return fx_clean


def deduplicate_table(df: pd.DataFrame, table_name: str) -> pd.DataFrame:
    """Keep the latest record per primary key using updated_at / extracted_at_utc if present."""
    dedup_keys = [k for k in TABLE_DEDUP_KEYS.get(table_name, []) if k in df.columns]
    if not dedup_keys:
        return df.drop_duplicates().reset_index(drop=True)

    sort_cols: List[str] = []
    for col in ["updated_at", "extracted_at_utc"]:
        if col in df.columns:
            sort_cols.append(col)

    working = df.copy()
    if sort_cols:
        working = working.sort_values(sort_cols, ascending=True)
    return working.drop_duplicates(subset=dedup_keys, keep="last").reset_index(drop=True)


def attach_fx_rates(
    df: pd.DataFrame,
    fx_df: pd.DataFrame,
    orders_df: Optional[pd.DataFrame] = None,
) -> pd.DataFrame:
    """Attach daily BRL -> USD rates using merge_asof (backward fill for weekends/holidays)."""
    out = df.copy()
    if "order_purchase_timestamp" in out.columns:
        out["_fx_date"] = (
            pd.to_datetime(out["order_purchase_timestamp"], errors="coerce", utc=True)
            .dt.tz_convert(None)
            .dt.normalize()
        )
    elif orders_df is not None and {"order_id", "order_purchase_timestamp"}.issubset(orders_df.columns):
        order_dates = orders_df[["order_id", "order_purchase_timestamp"]].drop_duplicates("order_id").copy()
        order_dates["_fx_date"] = (
            pd.to_datetime(order_dates["order_purchase_timestamp"], errors="coerce", utc=True)
            .dt.tz_convert(None)
            .dt.normalize()
        )
        out = out.merge(order_dates[["order_id", "_fx_date"]], on="order_id", how="left")
    else:
        latest_rate = float(fx_df["exchange_rate_brl_to_usd"].iloc[-1])
        out["exchange_rate_brl_to_usd"] = latest_rate
        return out

    valid_mask = out["_fx_date"].notna()
    out["exchange_rate_brl_to_usd"] = pd.NA

    if valid_mask.any():
        left_valid = out.loc[valid_mask].drop(columns=["exchange_rate_brl_to_usd"]).copy()
        left_valid["_orig_idx"] = left_valid.index
        left_valid = left_valid.sort_values("_fx_date")

        merged = pd.merge_asof(
            left_valid,
            fx_df.sort_values("fx_date"),
            left_on="_fx_date",
            right_on="fx_date",
            direction="backward",
        )
        earliest_rate = float(fx_df["exchange_rate_brl_to_usd"].iloc[0])
        merged["exchange_rate_brl_to_usd"] = merged["exchange_rate_brl_to_usd"].fillna(earliest_rate)
        out.loc[merged["_orig_idx"], "exchange_rate_brl_to_usd"] = merged["exchange_rate_brl_to_usd"].values

    return out.drop(columns=["_fx_date"], errors="ignore")

def transform_table(
    table_name: str,
    df: pd.DataFrame,
    fx_df: Optional[pd.DataFrame] = None,
    orders_df: Optional[pd.DataFrame] = None,
) -> pd.DataFrame:
    """Clean types, deduplicate, trim string IDs, and convert BRL monetary columns to USD."""
    silver_df = deduplicate_table(df, table_name)

    # Standardize timestamp columns
    for col in silver_df.columns:
        if col.endswith(("_at", "_timestamp")) or col == "extracted_at_utc":
            silver_df[col] = pd.to_datetime(silver_df[col], errors="coerce", utc=True)

    # Trim whitespace on object/string columns
    obj_cols = silver_df.select_dtypes(include=["object", "string"]).columns
    for col in obj_cols:
        silver_df[col] = silver_df[col].astype("string").str.strip()

    # Convert monetary columns from BRL to USD where applicable
    brl_cols = BRL_AMOUNT_COLUMNS.get(table_name, [])
    if brl_cols and fx_df is not None and not fx_df.empty:
        silver_df = attach_fx_rates(silver_df, fx_df, orders_df=orders_df)
        rate = pd.to_numeric(silver_df["exchange_rate_brl_to_usd"], errors="coerce")
        for col in brl_cols:
            if col in silver_df.columns:
                silver_df[col] = pd.to_numeric(silver_df[col], errors="coerce")
                silver_df[f"{col}_usd"] = (silver_df[col] * rate).round(4)

    silver_df["transformed_at_utc"] = datetime.now(timezone.utc).isoformat()
    return silver_df


def run_silver_transformation(
    bucket: str,
    ingest_date: Optional[str] = None,
    tables: Optional[List[str]] = None,
) -> List[Tuple[str, str, int]]:
    """Transform Bronze tables in S3/MinIO and write Silver Parquet outputs."""
    s3_client = get_s3_client()
    target_tables = tables or list(TABLE_DEDUP_KEYS.keys())

    fx_df: Optional[pd.DataFrame] = None
    try:
        fx_df = load_fx_rates(s3_client, bucket)
        logger.info("Loaded %d daily BRL->USD FX rows", len(fx_df))
    except FileNotFoundError:
        logger.warning("No FX rates found under bronze/fx_rates/; skipping USD conversion")

    orders_silver: Optional[pd.DataFrame] = None
    if "orders" in target_tables:
        orders_prefix = (
            f"bronze/orders/ingest_date={ingest_date}/"
            if ingest_date
            else "bronze/orders/"
        )
        orders_raw = read_parquet_prefix(s3_client, bucket, orders_prefix)
        orders_silver = transform_table("orders", orders_raw)

    run_ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    results: List[Tuple[str, str, int]] = []

    for table_name in target_tables:
        prefix = (
            f"bronze/{table_name}/ingest_date={ingest_date}/"
            if ingest_date
            else f"bronze/{table_name}/"
        )
        if table_name == "orders" and orders_silver is not None:
            silver_df = orders_silver
        else:
            raw_df = read_parquet_prefix(s3_client, bucket, prefix)
            silver_df = transform_table(table_name, raw_df, fx_df=fx_df, orders_df=orders_silver)

        partition_suffix = f"ingest_date={ingest_date}/" if ingest_date else ""
        s3_key = f"silver/{table_name}/{partition_suffix}{table_name}_{run_ts}.parquet"
        upload_df_as_parquet(df=silver_df, bucket=bucket, s3_key=s3_key)
        logger.info("Wrote %d rows to s3://%s/%s", len(silver_df), bucket, s3_key)
        results.append((table_name, s3_key, len(silver_df)))

    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Transform Bronze S3/MinIO Parquet files into Silver layer")
    parser.add_argument("--ingest-date", default=None, help="Optional Bronze partition date (YYYY-MM-DD)")
    parser.add_argument(
        "--tables",
        nargs="+",
        default=None,
        help="Optional subset of Olist tables to transform (defaults to all 9 tables)",
    )
    parser.add_argument(
        "--bucket",
        default=os.getenv("S3_BUCKET_NAME") or os.getenv("S3_BUCKET"),
        help="Target S3/MinIO bucket",
    )
    args = parser.parse_args()

    if not args.bucket:
        raise ValueError("S3 bucket must be set via --bucket, S3_BUCKET_NAME, or S3_BUCKET")

    run_silver_transformation(bucket=args.bucket, ingest_date=args.ingest_date, tables=args.tables)


if __name__ == "__main__":
    main()