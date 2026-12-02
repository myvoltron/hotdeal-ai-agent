"""Lookback 목록 스캔 -> DB 상태 대조 -> 무누락 증분 수집 & 0원 지표 갱신 엔진."""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from collector.base import BaseCollector
from collector.dcinside import DCInsideCollector
from collector.naver_cafe import NaverCafeCollector
from shared.config import now_kst, parse_iso_kst
from shared.schemas import PostMetricUpdate, RawPost

logger = logging.getLogger(__name__)

# API Gateway HTTP API 10MB 페이로드 상한을 고려한 이미지 포함 배치 전송 기본 크기
DEFAULT_INGEST_BATCH_SIZE = 20
CHECKPOINT_OVERLAP_MINUTES = 5
INITIAL_LOOKBACK_HOURS = 24
_SOURCE_FILTER_ALIASES: dict[str, str] = {"dc": "dcinside", "naver": "naver_cafe"}

StatusLookupFn = Callable[[Sequence[str]], dict[str, dict[str, Any]]]
CollectorFactory = Callable[[dict[str, Any]], BaseCollector]


@dataclass
class SourceSyncResult:
    """단일 소스의 2단계 증분 수집 결과."""

    source_id: str
    posts: list[RawPost] = field(default_factory=list)
    metric_updates: list[PostMetricUpdate] = field(default_factory=list)
    next_checkpoint: str | None = None


@dataclass(frozen=True)
class _SyncOptions:
    now: datetime
    status_lookup: StatusLookupFn | None = None
    max_pages_override: int | None = None
    max_details_override: int | None = None
    refresh_hours_override: int | None = None
    lookback_hours_override: int | None = None
    collector_factory: CollectorFactory | None = None


def matches_source_filter(src: dict[str, Any], source_filter: str) -> bool:
    if source_filter == "all":
        return True
    sid = str(src.get("source_id", ""))
    stype = str(src.get("source_type", ""))
    target_type = _SOURCE_FILTER_ALIASES.get(source_filter, source_filter)
    return sid == source_filter or stype == target_type


def build_collector(src: dict[str, Any]) -> BaseCollector:
    stype = src["source_type"]
    cfg = src.get("config") or {}
    common = {
        "max_comments": int(src.get("max_comments", 10)),
        "max_images": int(src.get("max_images", 3)),
        "source_id": str(src["source_id"]),
    }

    if stype == "dcinside":
        return DCInsideCollector(
            gallery_id=str(cfg.get("gallery_id", "chicken")),
            gallery_type=str(cfg.get("gallery_type", "major")),
            **common,
        )
    if stype == "naver_cafe":
        return NaverCafeCollector(
            club_id=str(cfg.get("club_id", "30786704")),
            menu_ids=cfg.get("menu_ids") or ("21", "75", "9", "31", "33", "20"),
            per_page=int(cfg.get("per_page", 30)),
            **common,
        )
    raise ValueError(f"Unsupported source_type: {stype}")


def compute_sync_window(
    src: Mapping[str, Any],
    now: datetime,
    *,
    refresh_hours_override: int | None = None,
    lookback_hours_override: int | None = None,
) -> tuple[datetime, datetime]:
    """(목록 스캔 하한 stop_before, 기존 글 지표 갱신 하한 refresh_cutoff)을 계산합니다."""
    refresh_hours = refresh_hours_override if refresh_hours_override is not None else int(src.get("refresh_hours", 6))
    max_lookback_hours = (
        lookback_hours_override if lookback_hours_override is not None else int(src.get("max_lookback_hours", 168))
    )
    refresh_cutoff = now - timedelta(hours=max(0, refresh_hours))
    max_lookback_cutoff = now - timedelta(hours=max(1, max_lookback_hours))

    if lookback_hours_override is not None:
        return max_lookback_cutoff, refresh_cutoff

    checkpoint_dt = parse_iso_kst(src.get("synced_through_at"))
    if checkpoint_dt is not None:
        buffered_checkpoint = checkpoint_dt - timedelta(minutes=CHECKPOINT_OVERLAP_MINUTES)
        stop_before = max(min(buffered_checkpoint, refresh_cutoff), max_lookback_cutoff)
        return stop_before, refresh_cutoff

    initial_hours = min(max_lookback_hours, max(refresh_hours, INITIAL_LOOKBACK_HOURS))
    return now - timedelta(hours=initial_hours), refresh_cutoff


def _build_metric_update_if_changed(
    item: Mapping[str, Any],
    existing: Mapping[str, Any],
    *,
    post_id: str,
    refresh_cutoff: datetime,
) -> PostMetricUpdate | None:
    item_dt = parse_iso_kst(item.get("posted_at"))
    if item_dt is None or item_dt < refresh_cutoff:
        return None

    current = (int(item.get("like_count") or 0), int(item.get("view_count") or 0), int(item.get("comment_count") or 0))
    saved = (
        int(existing.get("like_count") or 0),
        int(existing.get("view_count") or 0),
        int(existing.get("comment_count") or 0),
    )
    if current == saved:
        return None
    return PostMetricUpdate(post_id=post_id, like_count=current[0], view_count=current[1], comment_count=current[2])


def plan_source_collection(
    list_items: Sequence[dict[str, Any]],
    known_statuses: Mapping[str, Mapping[str, Any]],
    *,
    refresh_cutoff: datetime,
    max_details: int | None,
) -> tuple[list[dict[str, Any]], list[PostMetricUpdate], bool]:
    """목록 항목을 (신규 상세 수집 대상, 목록 지표 갱신 대상, 상한 절단 여부)로 분류합니다."""
    missing_items: list[dict[str, Any]] = []
    metric_updates: list[PostMetricUpdate] = []

    for item in list_items:
        post_id = str(item.get("post_id") or "")
        if not post_id:
            continue

        existing = known_statuses.get(post_id)
        if existing is None:
            missing_items.append(item)
            continue

        if update := _build_metric_update_if_changed(item, existing, post_id=post_id, refresh_cutoff=refresh_cutoff):
            metric_updates.append(update)

    if max_details is not None and len(missing_items) > max_details:
        return missing_items[:max_details], metric_updates, True
    return missing_items, metric_updates, False


def _sync_single_source(src: dict[str, Any], options: _SyncOptions) -> SourceSyncResult:
    source_id = str(src["source_id"])
    max_pages = options.max_pages_override or int(src.get("max_pages") or src.get("pages") or 20)
    max_details = (
        options.max_details_override
        if options.max_details_override is not None
        else int(src.get("max_details_per_run", 60))
    )
    stop_before, refresh_cutoff = compute_sync_window(
        src,
        options.now,
        refresh_hours_override=options.refresh_hours_override,
        lookback_hours_override=options.lookback_hours_override,
    )
    factory = options.collector_factory or build_collector

    try:
        collector = factory(src)
        list_items, reached_boundary = collector.scan_list(stop_before=stop_before, max_pages=max_pages)
        known_statuses = (
            options.status_lookup([str(item["post_id"]) for item in list_items if item.get("post_id")])
            if options.status_lookup and list_items
            else {}
        )
        to_fetch, metric_updates, truncated = plan_source_collection(
            list_items,
            known_statuses,
            refresh_cutoff=refresh_cutoff,
            max_details=max_details,
        )
        posts, all_details_ok = collector.collect_items(to_fetch)

        next_checkpoint = (
            options.now.isoformat(timespec="seconds")
            if (reached_boundary and not truncated and all_details_ok)
            else None
        )
        logger.info(
            "Source '%s' sync planned: scanned=%d, new=%d (truncated=%s), metric_refresh=%d, checkpoint=%s",
            source_id,
            len(list_items),
            len(posts),
            truncated,
            len(metric_updates),
            next_checkpoint or "held",
        )
        return SourceSyncResult(
            source_id=source_id,
            posts=posts,
            metric_updates=metric_updates,
            next_checkpoint=next_checkpoint,
        )
    except Exception as exc:
        logger.exception("Collection failed for source '%s': %s", source_id, exc)
        return SourceSyncResult(source_id=source_id)


def sync_sources(
    sources: list[dict[str, Any]],
    *,
    now: datetime | None = None,
    status_lookup: StatusLookupFn | None = None,
    max_pages_override: int | None = None,
    max_details_override: int | None = None,
    refresh_hours_override: int | None = None,
    lookback_hours_override: int | None = None,
    collector_factory: CollectorFactory = build_collector,
) -> list[SourceSyncResult]:
    """활성 수집 소스들을 스레드 풀로 병렬 증분 수집합니다."""
    if not sources:
        return []
    options = _SyncOptions(
        now=now or now_kst(),
        status_lookup=status_lookup,
        max_pages_override=max_pages_override,
        max_details_override=max_details_override,
        refresh_hours_override=refresh_hours_override,
        lookback_hours_override=lookback_hours_override,
        collector_factory=collector_factory,
    )
    if len(sources) == 1:
        return [_sync_single_source(sources[0], options)]

    with ThreadPoolExecutor(max_workers=min(len(sources), 8), thread_name_prefix="collector") as pool:
        futures = [pool.submit(_sync_single_source, src, options) for src in sources]
        return [fut.result() for fut in futures]
