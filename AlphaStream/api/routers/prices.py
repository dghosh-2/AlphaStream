"""Price routes."""

from __future__ import annotations

import json
from datetime import date

import redis
from fastapi import APIRouter, Depends, HTTPException, Response
from sqlalchemy import select
from sqlalchemy.orm import Session

from alphastream.api.dependencies import get_db, get_redis
from alphastream.api.schemas import DailyPriceOut
from alphastream.storage import redis_writer
from alphastream.storage.models import DailyPrice

router = APIRouter(tags=["prices"])


def _cache_get(r: redis.Redis, key: str) -> dict | list | None:
    raw = r.get(key)
    if raw is None:
        return None
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return None


@router.get("/prices/{ticker}", response_model=list[DailyPriceOut])
def get_prices(
    ticker: str,
    response: Response,
    start: date | None = None,
    end: date | None = None,
    db: Session = Depends(get_db),
    r: redis.Redis = Depends(get_redis),
) -> list[DailyPriceOut]:
    """Return historical daily prices for a ticker."""
    cache_key = f"prices:{ticker.upper()}:{start}:{end}"
    cached = _cache_get(r, f"api:{cache_key}")
    if isinstance(cached, list):
        response.headers["X-Cache"] = "HIT"
        return [DailyPriceOut.model_validate(x) for x in cached]

    q = select(DailyPrice).where(DailyPrice.ticker == ticker.upper()).order_by(DailyPrice.date)
    if start is not None:
        q = q.where(DailyPrice.date >= start)
    if end is not None:
        q = q.where(DailyPrice.date <= end)
    rows = db.scalars(q).all()
    out = [DailyPriceOut.model_validate(x, from_attributes=True) for x in rows]
    redis_writer.cache_api_response(cache_key, [o.model_dump(mode="json") for o in out])
    response.headers["X-Cache"] = "MISS"
    return out


@router.get("/prices/{ticker}/latest", response_model=DailyPriceOut)
def get_latest_price(
    ticker: str,
    db: Session = Depends(get_db),
    r: redis.Redis = Depends(get_redis),
) -> DailyPriceOut:
    """Return latest price, preferring Redis cache."""
    cached = _cache_get(r, f"price:{ticker.upper()}")
    if isinstance(cached, dict):
        return DailyPriceOut.model_validate(cached)

    row = db.scalar(
        select(DailyPrice)
        .where(DailyPrice.ticker == ticker.upper())
        .order_by(DailyPrice.date.desc())
        .limit(1)
    )
    if row is None:
        raise HTTPException(status_code=404, detail="no prices available")
    return DailyPriceOut.model_validate(row, from_attributes=True)
