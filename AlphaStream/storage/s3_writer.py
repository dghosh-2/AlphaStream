"""S3 writers for raw JSON and normalized CSV artifacts."""

from __future__ import annotations

import io
import json
import logging
from datetime import datetime, timezone
from typing import Any

import boto3
import pandas as pd
from botocore.exceptions import ClientError

from alphastream.config import get_settings

logger = logging.getLogger(__name__)


def _s3_client() -> Any:
    settings = get_settings()
    kwargs: dict[str, Any] = {
        "aws_access_key_id": settings.aws_access_key_id,
        "aws_secret_access_key": settings.aws_secret_access_key,
        "region_name": settings.aws_default_region,
    }
    if settings.aws_endpoint_url:
        kwargs["endpoint_url"] = settings.aws_endpoint_url
    return boto3.client("s3", **kwargs)


def write_raw_json(
    *,
    source: str,
    ticker_or_key: str,
    payload: dict[str, Any],
) -> str:
    """Write a raw JSON object to the raw lake prefix."""
    settings = get_settings()
    now = datetime.now(timezone.utc)
    key = (
        f"{source}/{now.year:04d}/{now.month:02d}/{now.day:02d}/"
        f"{ticker_or_key.replace('/', '_')}.json"
    )
    body = json.dumps(payload, default=str).encode("utf-8")
    _s3_client().put_object(Bucket=settings.s3_bucket_raw, Key=key, Body=body)
    logger.info("s3 raw write bucket=%s key=%s", settings.s3_bucket_raw, key)
    return key


def append_normalized_csv(*, table: str, rows: list[dict[str, Any]]) -> str:
    """Merge rows into a daily partitioned normalized CSV object."""
    if not rows:
        return ""
    settings = get_settings()
    now = datetime.now(timezone.utc).date().isoformat()
    key = f"{table}/{now}.csv"
    client = _s3_client()
    bucket = settings.s3_bucket_normalized

    new_df = pd.DataFrame(rows)
    try:
        obj = client.get_object(Bucket=bucket, Key=key)
        existing = pd.read_csv(io.BytesIO(obj["Body"].read()))
        merged = pd.concat([existing, new_df], ignore_index=True)
        merged = merged.drop_duplicates()
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        if code not in ("NoSuchKey", "404"):
            raise
        merged = new_df
    except Exception:  # noqa: BLE001
        merged = new_df

    buf = io.StringIO()
    merged.to_csv(buf, index=False)
    client.put_object(Bucket=bucket, Key=key, Body=buf.getvalue().encode("utf-8"))
    logger.info("s3 normalized write bucket=%s key=%s rows=%s", bucket, key, len(merged))
    return key
