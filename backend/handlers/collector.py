"""EventBridge Scheduler 주기 수집 Lambda (CollectorFunction 전용 — 경량 백엔드 Lambda와 의존성 격리)."""

from __future__ import annotations

import logging
import os
from collections.abc import Callable
from typing import Any

from backend.db import HotdealRepository
from backend.handlers.runtime import enqueue_ingest_batch, get_lambda_repository, get_runtime_settings
from collector.base import BaseCollector
from collector.sync_deals import (
    DEFAULT_INGEST_BATCH_SIZE,
    _build_collector,
    _matches_source_filter,
    sync_sources,
)
from shared.config import Settings
from shared.schemas import CrawlSourceConfig, IngestBatchRequest

logger = logging.getLogger(__name__)


def collector_handler(
    event: dict[str, Any],
    context: Any = None,
    *,
    settings: Settings | None = None,
    repo: HotdealRepository | None = None,
    s3_client: Any | None = None,
    sqs_client: Any | None = None,
    bucket_name: str | None = None,
    queue_url: str | None = None,
    source_filter: str | None = None,
    collector_factory: Callable[[dict[str, Any]], BaseCollector] = _build_collector,
) -> dict[str, Any]:
    """주기적(기본 30분)으로 활성 소스를 병렬 수집해 S3+SQS에 적재하고 지표·체크포인트를 갱신합니다."""
    cfg = settings or get_runtime_settings()
    active_repo = repo or get_lambda_repository(cfg)

    payload_ev = event if isinstance(event, dict) else {}
    target_filter = (
        source_filter
        or str(payload_ev.get("source_filter") or "").strip()
        or os.getenv("COLLECTOR_SOURCE_FILTER", "all").strip()
        or "all"
    )
    dry_run = bool(payload_ev.get("dry_run", False))

    rows = active_repo.list_crawl_sources(enabled_only=True)
    sources = [CrawlSourceConfig.model_validate(r).model_dump() for r in rows]
    target_sources = [s for s in sources if _matches_source_filter(s, target_filter)]
    if not target_sources:
        logger.info("No enabled crawl sources matched filter='%s'.", target_filter)
        return {
            "sources": [],
            "collected": 0,
            "enqueued_batches": 0,
            "metrics_refreshed": 0,
            "checkpoints_advanced": [],
            "dry_run": dry_run,
        }

    results = sync_sources(
        target_sources,
        status_lookup=active_repo.get_posts_status,
        max_pages_override=payload_ev.get("max_pages"),
        max_details_override=payload_ev.get("limit"),
        refresh_hours_override=payload_ev.get("refresh_hours"),
        lookback_hours_override=payload_ev.get("lookback_hours"),
        collector_factory=collector_factory,
    )

    all_posts = [post for res in results for post in res.posts]
    all_metrics = [upd for res in results for upd in res.metric_updates]
    enqueued_batches = 0
    metrics_refreshed = 0
    advanced: list[str] = []

    if not dry_run:
        if all_posts:
            target_bucket = bucket_name if bucket_name is not None else os.getenv("INGEST_BUCKET_NAME", "").strip()
            target_queue = queue_url if queue_url is not None else os.getenv("INGEST_QUEUE_URL", "").strip()
            if not target_bucket or not target_queue:
                raise RuntimeError("INGEST_BUCKET_NAME or INGEST_QUEUE_URL is not configured.")

            for i in range(0, len(all_posts), DEFAULT_INGEST_BATCH_SIZE):
                batch = IngestBatchRequest(posts=all_posts[i : i + DEFAULT_INGEST_BATCH_SIZE])
                key = enqueue_ingest_batch(
                    batch,
                    bucket=target_bucket,
                    queue_url=target_queue,
                    region=cfg.aws_region,
                    s3_client=s3_client,
                    sqs_client=sqs_client,
                )
                enqueued_batches += 1
                logger.info("Collector enqueued %d post(s) via s3://%s/%s", len(batch.posts), target_bucket, key)

        if all_metrics:
            metrics_refreshed = active_repo.refresh_posts_metrics(all_metrics)

        for res in results:
            if res.next_checkpoint:
                active_repo.update_crawl_source_checkpoint(res.source_id, res.next_checkpoint)
                advanced.append(res.source_id)

    summary = {
        "sources": [res.source_id for res in results],
        "collected": len(all_posts),
        "enqueued_batches": enqueued_batches,
        "metrics_refreshed": metrics_refreshed,
        "checkpoints_advanced": advanced,
        "dry_run": dry_run,
    }
    logger.info("Scheduled collection finished: %s", summary)
    return summary
