"""Securities routes."""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import select
from sqlalchemy.orm import Session

from alphastream.api.dependencies import get_db
from alphastream.api.schemas import SecurityOut
from alphastream.storage.models import Security

router = APIRouter(tags=["securities"])


@router.get("/securities", response_model=list[SecurityOut])
def list_securities(
    limit: int = 200,
    offset: int = 0,
    db: Session = Depends(get_db),
) -> list[SecurityOut]:
    """List tracked securities."""
    rows = db.scalars(select(Security).order_by(Security.ticker).offset(offset).limit(limit)).all()
    return [SecurityOut.model_validate(r, from_attributes=True) for r in rows]


@router.get("/securities/{ticker}", response_model=SecurityOut)
def get_security(ticker: str, db: Session = Depends(get_db)) -> SecurityOut:
    """Return metadata for a single ticker."""
    row = db.scalar(select(Security).where(Security.ticker == ticker.upper()))
    if row is None:
        raise HTTPException(status_code=404, detail="security not found")
    return SecurityOut.model_validate(row, from_attributes=True)
