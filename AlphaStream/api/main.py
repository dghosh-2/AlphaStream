"""FastAPI application exposing AlphaStream REST endpoints."""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from alphastream.api.routers import filings, health, macro, pipeline, prices, securities

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    """Application lifespan hooks."""
    logging.basicConfig(level=logging.INFO)
    yield


def create_app() -> FastAPI:
    """Create and configure the FastAPI application."""
    app = FastAPI(title="AlphaStream API", version="0.1.0", lifespan=lifespan)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    app.include_router(health.router, prefix="/api/v1")
    app.include_router(securities.router, prefix="/api/v1")
    app.include_router(prices.router, prefix="/api/v1")
    app.include_router(macro.router, prefix="/api/v1")
    app.include_router(filings.router, prefix="/api/v1")
    app.include_router(pipeline.router, prefix="/api/v1")
    return app


app = create_app()
