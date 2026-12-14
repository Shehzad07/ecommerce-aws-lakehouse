import argparse
import logging
import os
from datetime import datetime, timezone

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from src.utils.s3_client import upload_df_as_parquet

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("fetch_fx_rates")

FRANKFURTER_BASE_URL = "https://api.frankfurter.app"


def build_session() -> requests.Session:
    session = requests.Session()
    retries = Retry(
        total=3,
        backoff_factor=1.5,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    adapter = HTTPAdapter(max_retries=retries)
    session.mount("https://", adapter)
    return session


def fetch_fx_rates(start_date: str, end_date: str, base: str = "BRL", target: str = "USD") -> pd.DataFrame:
    """Fetch historical daily FX rates from Frankfurter API."""
    url = f"{FRANKFURTER_BASE_URL}/{start_date}..{end_date}"
    params = {"from": base, "to": target}

    session = build_session()
    logger.info("Requesting FX rates %s -> %s for %s..%s", base, target, start_date, end_date)
    resp = session.get(url, params=params, timeout=30)
    resp.raise_for_status()
    payload = resp.json()

    rates = payload.get("rates", {})
    if not rates:
        raise ValueError(f"No FX rates returned for range {start_date}..{end_date}")

    ingested_at = datetime.now(timezone.utc).isoformat()
    records = [
        {
            "rate_date": rate_date,
            "base_currency": base,
            "target_currency": target,
            "exchange_rate": float(currencies[target]),
            "ingested_at_utc": ingested_at,
        }
        for rate_date, currencies in sorted(rates.items())
        if target in currencies
    ]

    df = pd.DataFrame(records)
    df["rate_date"] = pd.to_datetime(df["rate_date"]).dt.strftime("%Y-%m-%d")
    return df


def main():
    parser = argparse.ArgumentParser(description="Ingest BRL->USD FX rates into S3 Bronze")
    parser.add_argument("--start-date", required=True, help="Start date (YYYY-MM-DD)")
    parser.add_argument("--end-date", required=True, help="End date (YYYY-MM-DD)")
    parser.add_argument("--bucket", default=os.getenv("S3_BUCKET_NAME"), help="Target S3 bucket")
    args = parser.parse_args()

    if not args.bucket:
        raise ValueError("S3 bucket must be set via --bucket or S3_BUCKET_NAME")

    df = fetch_fx_rates(start_date=args.start_date, end_date=args.end_date)
    run_ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    s3_key = f"bronze/fx_rates/ingest_date={args.end_date}/fx_brl_usd_{run_ts}.parquet"

    upload_df_as_parquet(df=df, bucket=args.bucket, s3_key=s3_key)


if __name__ == "__main__":
    main()