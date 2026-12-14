import io
import logging
import os
from typing import Optional

import boto3
import pandas as pd
from botocore.exceptions import ClientError

logger = logging.getLogger(__name__)


def get_s3_client():
    """Return a boto3 S3 client supporting both AWS S3 and local MinIO."""
    endpoint_url: Optional[str] = os.getenv("S3_ENDPOINT_URL") or None
    return boto3.client(
        "s3",
        endpoint_url=endpoint_url,
        region_name=os.getenv("AWS_REGION", "us-east-1"),
    )


def upload_df_as_parquet(
    df: pd.DataFrame,
    bucket: str,
    s3_key: str,
    s3_client=None,
) -> str:
    """Serialize a DataFrame to Snappy-compressed Parquet in memory and upload to S3."""
    if df.empty:
        raise ValueError(f"Refusing to upload empty DataFrame to s3://{bucket}/{s3_key}")

    client = s3_client or get_s3_client()
    buffer = io.BytesIO()
    df.to_parquet(buffer, engine="pyarrow", compression="snappy", index=False)
    buffer.seek(0)

    try:
        client.put_object(
            Bucket=bucket,
            Key=s3_key,
            Body=buffer.getvalue(),
            ContentType="application/octet-stream",
        )
    except ClientError as exc:
        logger.error("Failed to upload Parquet to s3://%s/%s: %s", bucket, s3_key, exc)
        raise

    uri = f"s3://{bucket}/{s3_key}"
    logger.info("Uploaded %d rows to %s", len(df), uri)
    return uri