"""
FastAPI application entry point.
"""

import subprocess
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.api.routes.batches import router as batches_router
from app.core.logging import configure_logging, get_logger
from app.db.session import engine
from app.models.batch import Base  # noqa: F401 – ensures models are registered

logger = get_logger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    configure_logging()
    logger.info("startup: running migrations via alembic")

    # Run migrations programmatically on startup
    subprocess.run(["alembic", "upgrade", "head"], check=True)

    logger.info("startup: complete")
    yield

    await engine.dispose()
    logger.info("shutdown: complete")


def create_app() -> FastAPI:
    app = FastAPI(
        title="Batch Text Analyzer",
        description="High-throughput multi-tenant text analysis service",
        version="1.0.0",
        lifespan=lifespan,
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["*"],
        allow_headers=["*"],
    )

    app.include_router(batches_router)

    @app.get("/health", tags=["ops"])
    async def health() -> dict:
        return {"status": "ok"}

    return app


app = create_app()