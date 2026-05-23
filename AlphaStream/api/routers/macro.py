"""Macro indicator routes."""

from __future__ import annotations

import json
from datetime import date

import redis
from fastapi import APIRouter, Depends, Response
from sqlalchemy import select
from sqlalchemy.orm import Session

from alphastream.api.dependencies import get_db, get_redis
from alphastream.api.schemas import MacroPointOut
from alphastream.storage import redis_writer
from alphastream.storage.models import MacroIndicator

router = APIRouter(tags=["macro"])


def _cache_get(r: redis.Redis, key: str):
    raw = r.get(key)
    if raw is None:
        return None
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return None


@router.get("/macro/{series_id}", response_model=list[MacroPointOut])
def get_macro(
    series_id: str,
    response: Response,
    start: date | None = None,
    end: date | None = None,
    db: Session = Depends(get_db),
    r: redis.Redis = Depends(get_redis),
) -> list[MacroPointOut]:
    """Return macro time series for a FRED series id."""
    cache_key = f"macro:{series_id.upper()}:{start}:{end}"
    cached = _cache_get(r, f"api:{cache_key}")
    if isinstance(cached, list):
        response.headers["X-Cache"] = "HIT"
        return [MacroPointOut.model_validate(x) for x in cached]

    q = (
        select(MacroIndicator)
        .where(MacroIndicator.series_id == series_id.upper())
        .order_by(MacroIndicator.date)
    )
    if start is not None:
        q = q.where(MacroIndicator.date >= start)
    if end is not None:
        q = q.where(MacroIndicator.date <= end)
    rows = db.scalars(q).all()
    out = [MacroPointOut.model_validate(x, from_attributes=True) for x in rows]
    redis_writer.cache_api_response(cache_key, [o.model_dump(mode="json") for o in out])
    response.headers["X-Cache"] = "MISS"
    return out
