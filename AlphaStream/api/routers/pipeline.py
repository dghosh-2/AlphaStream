"""Pipeline orchestration routes."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import sys
from pathlib import Path

import redis
from fastapi import APIRouter, Depends, HTTPException

from alphastream.api.dependencies import get_redis
from alphastream.api.schemas import PipelineRunIn, PipelineStatusOut

logger = logging.getLogger(__name__)

router = APIRouter(tags=["pipeline"])

PIPELINE_LAST_RUN_KEY = "pipeline:last_run"


@router.get("/pipeline/status", response_model=PipelineStatusOut)
def pipeline_status(r: redis.Redis = Depends(get_redis)) -> PipelineStatusOut:
    """Return last pipeline and normalizer stats."""
    last = r.get(PIPELINE_LAST_RUN_KEY)
    norm = r.get("normalizer:last_stats")
    return PipelineStatusOut(
        last_run=json.loads(last) if last else None,
        normalizer=json.loads(norm) if norm else None,
    )


@router.post("/pipeline/run")
async def pipeline_run(body: PipelineRunIn) -> dict:
    """Trigger a pipeline run asynchronously."""
    sources_lower = {s.lower() for s in body.sources}
    if any(s in sources_lower for s in ("yfinance", "alphavantage")) and not body.tickers:
        raise HTTPException(status_code=400, detail="tickers required for yfinance/alphavantage")
    if "edgar" in sources_lower and not body.ciks:
        raise HTTPException(status_code=400, detail="ciks required for edgar")

    repo_root = Path(__file__).resolve().parents[3]
    cmd = [
        sys.executable,
        "-m",
        "alphastream.pipeline.run",
        "--tickers",
        ",".join([t.upper() for t in body.tickers]),
        "--sources",
        ",".join(body.sources),
    ]
    if body.ciks:
        cmd += ["--ciks", ",".join(body.ciks)]

    env = os.environ.copy()
    env["PYTHONPATH"] = str(repo_root)

    async def _run() -> None:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            cwd=str(repo_root),
            env=env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await proc.communicate()
        logger.info(
            "pipeline subprocess finished code=%s stdout_bytes=%s stderr_bytes=%s",
            proc.returncode,
            len(stdout or b""),
            len(stderr or b""),
        )

    asyncio.create_task(_run())
    return {"status": "started"}
