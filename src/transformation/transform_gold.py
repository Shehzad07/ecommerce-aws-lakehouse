import argparse
import io
import logging
import os
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple

import boto3
import numpy as np
import pandas as pd

from src.utils.s3_client import upload_df_as_parquet

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("transform_gold")

GOLD_TABLES = (
    "gold_daily_revenue_usd",
    "gold_category_performance",
    "gold_payment_mix",
    "gold_delivery_sla",
)


def get_s3_client() -> boto3.client:
    """Create an S3/MinIO client using the same environment variables as Silver/Bronze."""
    endpoint_url = os.getenv("S3_ENDPOINT_URL") or os.getenv("AWS_ENDPOINT_URL")
    region = os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION") or "us-east-1"
    kwargs = {"region_name": region}
    if endpoint_url:
        kwargs["endpoint_url"] = endpoint_url
    return boto3.client("s3", **kwargs)


def list_parquet_keys(s3_client, bucket: str, prefix: str) -> List[str]:
    """Return all Parquet object keys under a prefix, sorted deterministically."""
    paginator = s3_client.get_paginator("list_objects_v2")
    keys: List[str] = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith(".parquet"):
                keys.append(key)
    return sorted(keys)


def read_silver_table(
    s3_client,
    bucket: str,
    table_name: str,
    ingest_date: Optional[str] = None,
) -> pd.DataFrame:
    """Read Silver Parquet files for a table, preferring the ingest_date partition."""
    prefixes: List[str] = []
    if ingest_date:
        prefixes.append(f"silver/{table_name}/ingest_date={ingest_date}/")
    prefixes.append(f"silver/{table_name}/")

    keys: List[str] = []
    used_prefix = ""
    for prefix in prefixes:
        keys = list_parquet_keys(s3_client, bucket, prefix)
        if keys:
            used_prefix = prefix
            break

    if not keys:
        raise FileNotFoundError(
            f"No Silver Parquet objects found for '{table_name}' in s3://{bucket}/silver/"
        )

    logger.info("Reading %d Silver file(s) from s3://%s/%s", len(keys), bucket, used_prefix)
    frames: List[pd.DataFrame] = []
    for key in keys:
        body = s3_client.get_object(Bucket=bucket, Key=key)["Body"].read()
        frames.append(pd.read_parquet(io.BytesIO(body)))
    return pd.concat(frames, ignore_index=True)


def _metric_series(df: pd.DataFrame, usd_col: str, fallback_col: str) -> pd.Series:
    """Return numeric USD column if present, otherwise fall back to raw monetary column."""
    if usd_col in df.columns:
        return pd.to_numeric(df[usd_col], errors="coerce").fillna(0.0)
    if fallback_col in df.columns:
        return pd.to_numeric(df[fallback_col], errors="coerce").fillna(0.0)
    raise KeyError(f"Expected '{usd_col}' or '{fallback_col}' in columns: {list(df.columns)}")


def build_gold_daily_revenue_usd(
    orders: pd.DataFrame,
    order_items: pd.DataFrame,
    order_payments: pd.DataFrame,
) -> pd.DataFrame:
    """Daily GMV, freight, payment totals in USD, order count, and average order value."""
    orders_clean = orders.copy()
    orders_clean["order_purchase_ts"] = pd.to_datetime(
        orders_clean["order_purchase_timestamp"], errors="coerce", utc=True
    )
    orders_clean["order_date"] = orders_clean["order_purchase_ts"].dt.tz_convert(None).dt.normalize()

    items_clean = order_items.copy()
    items_clean["price_usd_val"] = _metric_series(items_clean, "price_usd", "price")
    items_clean["freight_usd_val"] = _metric_series(items_clean, "freight_value_usd", "freight_value")

    items_by_order = (
        items_clean.groupby("order_id", as_index=False)
        .agg(
            price_usd=("price_usd_val", "sum"),
            freight_value_usd=("freight_usd_val", "sum"),
        )
    )

    payments_clean = order_payments.copy()
    payments_clean["payment_usd_val"] = _metric_series(
        payments_clean, "payment_value_usd", "payment_value"
    )
    payments_by_order = (
        payments_clean.groupby("order_id", as_index=False)
        .agg(payment_value_usd=("payment_usd_val", "sum"))
    )

    order_level = (
        orders_clean[["order_id", "order_date"]]
        .drop_duplicates("order_id")
        .merge(items_by_order, on="order_id", how="left")
        .merge(payments_by_order, on="order_id", how="left")
    )
    order_level = order_level.dropna(subset=["order_date"])
    order_level["price_usd"] = order_level["price_usd"].fillna(0.0)
    order_level["freight_value_usd"] = order_level["freight_value_usd"].fillna(0.0)
    order_level["payment_value_usd"] = order_level["payment_value_usd"].fillna(0.0)

    daily = (
        order_level.groupby("order_date", as_index=False)
        .agg(
            order_count=("order_id", "nunique"),
            price_usd=("price_usd", "sum"),
            freight_value_usd=("freight_value_usd", "sum"),
            payment_value_usd=("payment_value_usd", "sum"),
        )
        .sort_values("order_date")
        .reset_index(drop=True)
    )
    daily["gmv_usd"] = (daily["price_usd"] + daily["freight_value_usd"]).round(4)
    daily["price_usd"] = daily["price_usd"].round(4)
    daily["freight_value_usd"] = daily["freight_value_usd"].round(4)
    daily["payment_value_usd"] = daily["payment_value_usd"].round(4)
    daily["avg_order_value_usd"] = np.where(
        daily["order_count"] > 0,
        (daily["payment_value_usd"] / daily["order_count"]).round(4),
        0.0,
    )
    return daily


def build_gold_category_performance(
    order_items: pd.DataFrame,
    orders: pd.DataFrame,
    products: pd.DataFrame,
    category_translation: Optional[pd.DataFrame],
    order_reviews: Optional[pd.DataFrame],
) -> pd.DataFrame:
    """Revenue in USD, item volume, and review score averages by product category."""
    items = order_items.copy()
    items["price_usd_val"] = _metric_series(items, "price_usd", "price")
    items["freight_usd_val"] = _metric_series(items, "freight_value_usd", "freight_value")

    prod_cols = [c for c in ["product_id", "product_category_name"] if c in products.columns]
    merged = items.merge(
        orders[["order_id", "order_status"]].drop_duplicates("order_id"),
        on="order_id",
        how="left",
    ).merge(
        products[prod_cols].drop_duplicates("product_id"),
        on="product_id",
        how="left",
    )

    if category_translation is not None and not category_translation.empty:
        trans_cols = [
            c
            for c in ["product_category_name", "product_category_name_english"]
            if c in category_translation.columns
        ]
        if len(trans_cols) == 2:
            merged = merged.merge(
                category_translation[trans_cols].drop_duplicates("product_category_name"),
                on="product_category_name",
                how="left",
            )

    if "product_category_name_english" not in merged.columns:
        merged["product_category_name_english"] = merged["product_category_name"]

    merged["product_category_name"] = merged["product_category_name"].fillna("unknown")
    merged["product_category_name_english"] = merged["product_category_name_english"].fillna(
        merged["product_category_name"]
    )

    if order_reviews is not None and not order_reviews.empty and "review_score" in order_reviews.columns:
        reviews = order_reviews.copy()
        reviews["review_score"] = pd.to_numeric(reviews["review_score"], errors="coerce")
        order_reviews_agg = (
            reviews.groupby("order_id", as_index=False)
            .agg(
                avg_order_review_score=("review_score", "mean"),
                review_count=("review_score", "count"),
            )
        )
        merged = merged.merge(order_reviews_agg, on="order_id", how="left")
    else:
        merged["avg_order_review_score"] = np.nan
        merged["review_count"] = 0

    category_df = (
        merged.groupby(
            ["product_category_name", "product_category_name_english"],
            as_index=False,
        )
        .agg(
            items_sold=("order_item_id", "count") if "order_item_id" in merged.columns else ("order_id", "count"),
            order_count=("order_id", "nunique"),
            revenue_usd=("price_usd_val", "sum"),
            freight_value_usd=("freight_usd_val", "sum"),
            avg_review_score=("avg_order_review_score", "mean"),
            review_count=("review_count", "sum"),
        )
        .sort_values("revenue_usd", ascending=False)
        .reset_index(drop=True)
    )
    category_df["revenue_usd"] = category_df["revenue_usd"].round(4)
    category_df["freight_value_usd"] = category_df["freight_value_usd"].round(4)
    category_df["avg_review_score"] = category_df["avg_review_score"].round(3)
    category_df["review_count"] = category_df["review_count"].fillna(0).astype("int64")
    return category_df


def build_gold_payment_mix(order_payments: pd.DataFrame) -> pd.DataFrame:
    """Share of payment_value_usd and transaction counts by payment_type."""
    payments = order_payments.copy()
    payments["payment_type"] = payments["payment_type"].fillna("unknown")
    payments["payment_usd_val"] = _metric_series(payments, "payment_value_usd", "payment_value")

    mix = (
        payments.groupby("payment_type", as_index=False)
        .agg(
            transaction_count=("payment_value_usd" if "payment_value_usd" in payments.columns else "payment_type", "count"),
            order_count=("order_id", "nunique"),
            payment_value_usd=("payment_usd_val", "sum"),
        )
        .sort_values("payment_value_usd", ascending=False)
        .reset_index(drop=True)
    )
    total_usd = float(mix["payment_value_usd"].sum())
    mix["payment_share_pct"] = (
        np.where(total_usd > 0, (mix["payment_value_usd"] / total_usd) * 100.0, 0.0)
    ).round(2)
    mix["payment_value_usd"] = mix["payment_value_usd"].round(4)
    return mix


def build_gold_delivery_sla(
    orders: pd.DataFrame,
    order_items: pd.DataFrame,
    customers: pd.DataFrame,
    sellers: pd.DataFrame,
) -> pd.DataFrame:
    """Delivered vs. estimated delivery delta (days) and on-time rate by seller/customer state."""
    orders_df = orders.copy()
    delivered_ts = pd.to_datetime(orders_df["order_delivered_customer_date"], errors="coerce", utc=True)
    estimated_ts = pd.to_datetime(orders_df["order_estimated_delivery_date"], errors="coerce", utc=True)

    orders_df["delivery_days"] = (
        delivered_ts - pd.to_datetime(orders_df["order_purchase_timestamp"], errors="coerce", utc=True)
    ).dt.total_seconds() / 86400.0
    orders_df["estimated_days"] = (
        estimated_ts - pd.to_datetime(orders_df["order_purchase_timestamp"], errors="coerce", utc=True)
    ).dt.total_seconds() / 86400.0
    orders_df["delivery_delta_days"] = (delivered_ts - estimated_ts).dt.total_seconds() / 86400.0
    orders_df["is_on_time"] = (delivered_ts <= estimated_ts).astype("float64")

    delivered_orders = orders_df.loc[delivered_ts.notna() & estimated_ts.notna()].copy()

    order_sellers = (
        order_items[["order_id", "seller_id"]]
        .drop_duplicates()
        .merge(sellers[["seller_id", "seller_state"]].drop_duplicates("seller_id"), on="seller_id", how="left")
    )
    order_sellers = (
        order_sellers.groupby("order_id", as_index=False)
        .agg(seller_state=("seller_state", "first"))
    )

    joined = (
        delivered_orders.merge(
            customers[["customer_id", "customer_state"]].drop_duplicates("customer_id"),
            on="customer_id",
            how="left",
        )
        .merge(order_sellers, on="order_id", how="left")
    )
    joined["seller_state"] = joined["seller_state"].fillna("UNK")
    joined["customer_state"] = joined["customer_state"].fillna("UNK")

    sla = (
        joined.groupby(["seller_state", "customer_state"], as_index=False)
        .agg(
            delivered_orders=("order_id", "nunique"),
            avg_delivery_days=("delivery_days", "mean"),
            avg_estimated_days=("estimated_days", "mean"),
            avg_delivery_delta_days=("delivery_delta_days", "mean"),
            on_time_rate=("is_on_time", "mean"),
        )
        .sort_values(["delivered_orders", "avg_delivery_delta_days"], ascending=[False, True])
        .reset_index(drop=True)
    )
    for col in ("avg_delivery_days", "avg_estimated_days", "avg_delivery_delta_days"):
        sla[col] = sla[col].round(2)
    sla["on_time_rate"] = (sla["on_time_rate"] * 100.0).round(2)
    return sla


def run_gold_transformation(
    bucket: str,
    ingest_date: str = "2026-12-24",
    tables: Optional[List[str]] = None,
) -> Dict[str, Tuple[str, int]]:
    """Build and upload Gold analytical Parquet tables from Silver inputs."""
    s3_client = get_s3_client()
    requested = set(tables or GOLD_TABLES)

    orders = read_silver_table(s3_client, bucket, "orders", ingest_date)
    order_items = read_silver_table(s3_client, bucket, "order_items", ingest_date)
    order_payments = read_silver_table(s3_client, bucket, "order_payments", ingest_date)
    customers = read_silver_table(s3_client, bucket, "customers", ingest_date)
    sellers = read_silver_table(s3_client, bucket, "sellers", ingest_date)
    products = read_silver_table(s3_client, bucket, "products", ingest_date)

    try:
        category_translation: Optional[pd.DataFrame] = read_silver_table(
            s3_client, bucket, "product_category_translation", ingest_date
        )
    except FileNotFoundError:
        logger.warning("Silver product_category_translation not found; using raw category names")
        category_translation = None

    try:
        order_reviews: Optional[pd.DataFrame] = read_silver_table(
            s3_client, bucket, "order_reviews", ingest_date
        )
    except FileNotFoundError:
        logger.warning("Silver order_reviews not found; review metrics will be null/zero")
        order_reviews = None

    outputs: Dict[str, pd.DataFrame] = {}
    if "gold_daily_revenue_usd" in requested:
        outputs["gold_daily_revenue_usd"] = build_gold_daily_revenue_usd(
            orders, order_items, order_payments
        )
    if "gold_category_performance" in requested:
        outputs["gold_category_performance"] = build_gold_category_performance(
            order_items, orders, products, category_translation, order_reviews
        )
    if "gold_payment_mix" in requested:
        outputs["gold_payment_mix"] = build_gold_payment_mix(order_payments)
    if "gold_delivery_sla" in requested:
        outputs["gold_delivery_sla"] = build_gold_delivery_sla(
            orders, order_items, customers, sellers
        )

    run_ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    now_iso = datetime.now(timezone.utc).isoformat()
    results: Dict[str, Tuple[str, int]] = {}

    for table_name, df in outputs.items():
        gold_df = df.copy()
        gold_df["ingest_date"] = ingest_date
        gold_df["built_at_utc"] = now_iso
        s3_key = f"gold/{table_name}/ingest_date={ingest_date}/{table_name}_{run_ts}.parquet"
        upload_df_as_parquet(df=gold_df, bucket=bucket, s3_key=s3_key)
        logger.info("Wrote %d rows to s3://%s/%s", len(gold_df), bucket, s3_key)
        results[table_name] = (s3_key, len(gold_df))

    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Build Gold analytics Parquet tables from Silver layer")
    parser.add_argument("--ingest-date", default="2026-12-24", help="Partition date (YYYY-MM-DD)")
    parser.add_argument(
        "--tables",
        nargs="+",
        choices=list(GOLD_TABLES),
        default=None,
        help="Optional subset of Gold tables to build",
    )
    parser.add_argument(
        "--bucket",
        default=os.getenv("S3_BUCKET_NAME") or os.getenv("S3_BUCKET"),
        help="Target S3/MinIO bucket",
    )
    args = parser.parse_args()

    if not args.bucket:
        raise ValueError("S3 bucket must be set via --bucket, S3_BUCKET_NAME, or S3_BUCKET")

    run_gold_transformation(bucket=args.bucket, ingest_date=args.ingest_date, tables=args.tables)


if __name__ == "__main__":
    main()