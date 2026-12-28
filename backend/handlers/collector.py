"""EventBridge Scheduler 주기 수집 Lambda (CollectorFunction 전용 — 경량 백엔드 Lambda와 의존성 격리)."""

from __future__ import annotations

import logging
import os
from collections.abc import Callable, Sequence
from itertools import batched
from typing import Any

from backend.db import HotdealRepository
from backend.handlers.runtime import (
    enqueue_ingest_batch,
    get_lambda_repository,
    get_runtime_settings,
    resolve_ingest_storage,
)
from collector.base import BaseCollector
from collector.runner import (
    SourceSyncResult,
    build_collector,
    matches_source_filter,
    sync_sources,
)
from shared.config import Settings
from shared.schemas import CrawlSourceConfig, IngestBatchRequest

logger = logging.getLogger(__name__)

# WorkerFunction은 1:1 독립 PENDING 추출만 수행하므로 20건 단위로 분할해 병렬 처리(:05 Dedup 전 완료 유도)
COLLECTOR_S3_BATCH_SIZE = 20


def _resolve_source_filter(payload_ev: dict[str, Any], source_filter: str | None) -> str:
    return (
        source_filter
        or str(payload_ev.get("source_filter") or "").strip()
        or os.getenv("COLLECTOR_SOURCE_FILTER", "all").strip()
        or "all"
    )


def _build_summary(
    *,
    sources: list[str],
    collected: int = 0,
    enqueued_batches: int = 0,
    metrics_refreshed: int = 0,
    checkpoints_advanced: list[str] | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    return {
        "sources": sources,
        "collected": collected,
        "enqueued_batches": enqueued_batches,
        "metrics_refreshed": metrics_refreshed,
        "checkpoints_advanced": list(checkpoints_advanced or []),
        "dry_run": dry_run,
    }


def _commit_collection_results(
    results: Sequence[SourceSyncResult],
    *,
    repo: HotdealRepository,
    region: str,
    s3_client: Any | None,
    sqs_client: Any | None,
    bucket_name: str | None,
    queue_url: str | None,
) -> tuple[int, int, list[str]]:
    all_posts = [post for res in results for post in res.posts]
    all_metrics = [upd for res in results for upd in res.metric_updates]
    enqueued_batches = 0

    if all_posts:
        target_bucket, target_queue = resolve_ingest_storage(bucket_name, queue_url)
        if not target_bucket or not target_queue:
            raise RuntimeError("INGEST_BUCKET_NAME or INGEST_QUEUE_URL is not configured.")

        for posts_chunk in batched(all_posts, COLLECTOR_S3_BATCH_SIZE):
            batch = IngestBatchRequest(posts=list(posts_chunk))
            key = enqueue_ingest_batch(
                batch,
                bucket=target_bucket,
                queue_url=target_queue,
                region=region,
                s3_client=s3_client,
                sqs_client=sqs_client,
            )
            enqueued_batches += 1
            logger.info("Collector enqueued %d post(s) via s3://%s/%s", len(batch.posts), target_bucket, key)

    metrics_refreshed = repo.refresh_posts_metrics(all_metrics) if all_metrics else 0
    advanced: list[str] = []
    for res in results:
        if res.next_checkpoint:
            repo.update_crawl_source_checkpoint(res.source_id, res.next_checkpoint)
            advanced.append(res.source_id)

    return enqueued_batches, metrics_refreshed, advanced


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
    collector_factory: Callable[[dict[str, Any]], BaseCollector] = build_collector,
) -> dict[str, Any]:
    """주기적(기본 30분)으로 활성 소스를 병렬 수집해 S3+SQS에 적재하고 지표·체크포인트를 갱신합니다."""
    cfg = settings or get_runtime_settings()
    active_repo = repo or get_lambda_repository(cfg)
    payload_ev = event if isinstance(event, dict) else {}
    target_filter = _resolve_source_filter(payload_ev, source_filter)
    dry_run = bool(payload_ev.get("dry_run", False))

    rows = active_repo.list_crawl_sources(enabled_only=True)
    sources = [CrawlSourceConfig.model_validate(r).model_dump() for r in rows]
    target_sources = [s for s in sources if matches_source_filter(s, target_filter)]
    if not target_sources:
        logger.info("No enabled crawl sources matched filter='%s'.", target_filter)
        return _build_summary(sources=[], dry_run=dry_run)

    results = sync_sources(
        target_sources,
        status_lookup=active_repo.get_posts_status,
        max_pages_override=payload_ev.get("max_pages"),
        max_details_override=payload_ev.get("limit"),
        refresh_hours_override=payload_ev.get("refresh_hours"),
        lookback_hours_override=payload_ev.get("lookback_hours"),
        collector_factory=collector_factory,
    )

    enqueued_batches, metrics_refreshed, advanced = (0, 0, [])
    if not dry_run:
        enqueued_batches, metrics_refreshed, advanced = _commit_collection_results(
            results,
            repo=active_repo,
            region=cfg.aws_region,
            s3_client=s3_client,
            sqs_client=sqs_client,
            bucket_name=bucket_name,
            queue_url=queue_url,
        )

    summary = _build_summary(
        sources=[res.source_id for res in results],
        collected=sum(len(res.posts) for res in results),
        enqueued_batches=enqueued_batches,
        metrics_refreshed=metrics_refreshed,
        checkpoints_advanced=advanced,
        dry_run=dry_run,
    )
    logger.info("Scheduled collection finished: %s", summary)
    return summary
