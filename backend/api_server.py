"""로컬 FastAPI 서버 (POST /ingest + 비동기 정제 워커).

추후 AWS 이전 시:
- POST /ingest -> API Gateway + ingest Lambda
- asyncio.Queue -> Amazon SQS + DLQ
- worker_loop -> SQS 트리거 worker Lambda
"""

from __future__ import annotations

import asyncio
import hmac
import logging
from contextlib import asynccontextmanager
from typing import Any

import uvicorn
from fastapi import Depends, FastAPI, Header, HTTPException, status

from backend.db import HotdealRepository, create_repository
from backend.services.refiner import DealRefinerService
from backend.services.telegram_client import TelegramClient
from shared.config import Settings, configure_logging, get_settings
from shared.schemas import (
    CrawlSourceConfig,
    IngestBatchRequest,
    IngestBatchResponse,
    RawPost,
)

logger = logging.getLogger(__name__)


def create_app(
    settings: Settings | None = None,
    repo: HotdealRepository | None = None,
    refiner: DealRefinerService | None = None,
    init_db: bool = True,
) -> FastAPI:
    cfg = settings or get_settings()
    queue: asyncio.Queue[list[RawPost]] = asyncio.Queue()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        active_repo = repo or create_repository(
            cfg,
            init_db=init_db,
            seed_defaults=init_db,
        )
        active_refiner = refiner or DealRefinerService(
            repo=active_repo,
            telegram=TelegramClient(cfg),
            settings=cfg,
        )
        app.state.repo = active_repo
        app.state.refiner = active_refiner
        app.state.queue = queue

        async def _worker_loop() -> None:
            logger.info("Async 3-stage batch refine worker started.")
            while True:
                batch = await queue.get()
                try:
                    summary = await asyncio.to_thread(active_refiner.process_batch, batch)
                    logger.info("Batch refined (%d posts): %s", len(batch), summary)
                except Exception as exc:
                    logger.exception("Worker failed to process batch (%d posts): %s", len(batch), exc)
                finally:
                    queue.task_done()

        worker_task = asyncio.create_task(_worker_loop())
        try:
            yield
        finally:
            worker_task.cancel()
            try:
                await worker_task
            except asyncio.CancelledError:
                pass
            logger.info("Async refine worker stopped.")

    app = FastAPI(title="Hotdeal AI Agent Ingest API (Local)", version="0.2.0", lifespan=lifespan)

    def verify_api_key(x_api_key: str | None = Header(default=None, alias="X-API-Key")) -> None:
        if cfg.ingest_api_key and not hmac.compare_digest(x_api_key or "", cfg.ingest_api_key):
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid API Key")

    auth_dep = [Depends(verify_api_key)]

    @app.get("/health")
    async def health() -> dict[str, Any]:
        return {
            "status": "ok",
            "queue_size": queue.qsize(),
            "dynamodb_endpoint": cfg.dynamodb_endpoint or "aws",
        }

    @app.get("/sources", response_model=list[CrawlSourceConfig], dependencies=auth_dep)
    async def list_sources(include_disabled: bool = False) -> list[CrawlSourceConfig]:
        rows = await asyncio.to_thread(app.state.repo.list_crawl_sources, not include_disabled)
        return [CrawlSourceConfig.model_validate(r) for r in rows]

    @app.post(
        "/ingest",
        response_model=IngestBatchResponse,
        status_code=status.HTTP_202_ACCEPTED,
        dependencies=auth_dep,
    )
    async def ingest_posts(payload: IngestBatchRequest) -> IngestBatchResponse:
        if payload.posts:
            await queue.put(payload.posts)

        queued_ids = [post.post_id for post in payload.posts]
        logger.info("Accepted batch of %d post(s) into async refine queue.", len(queued_ids))
        return IngestBatchResponse(accepted=len(queued_ids), queued_ids=queued_ids)

    return app


app = create_app()


def main() -> None:
    configure_logging()
    cfg = get_settings()
    uvicorn.run(app, host=cfg.api_host, port=cfg.api_port)


if __name__ == "__main__":
    main()
