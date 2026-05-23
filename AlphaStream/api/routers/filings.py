"""SEC filings routes."""

from __future__ import annotations

from fastapi import APIRouter, Depends
from sqlalchemy import desc, nullslast, select
from sqlalchemy.orm import Session

from alphastream.api.dependencies import get_db
from alphastream.api.schemas import FilingOut
from alphastream.storage.models import Filing

router = APIRouter(tags=["filings"])


@router.get("/filings/{cik}", response_model=list[FilingOut])
def get_filings(cik: str, limit: int = 50, db: Session = Depends(get_db)) -> list[FilingOut]:
    """Return filings for a company CIK."""
    cik_norm = str(int(str(cik).lstrip("0") or "0"))
    rows = db.scalars(
        select(Filing)
        .where(Filing.cik == cik_norm)
        .order_by(nullslast(desc(Filing.filed_date)))
        .limit(limit)
    ).all()
    return [FilingOut.model_validate(r, from_attributes=True) for r in rows]
