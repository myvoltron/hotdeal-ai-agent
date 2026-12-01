"""로컬/클라우드 Edge 수집기 (Lookback 목록 스캔 -> DB 상태 대조 -> 무누락 증분 수집 & 0원 지표 갱신).

Usage:
    uv run python -m collector.sync_deals
    uv run python -m collector.sync_deals --source naver --max-pages 5 --limit 10
    uv run python -m collector.sync_deals --source dc --lookback-hours 48 --dry-run
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from itertools import batched
from typing import Any

import httpx

from collector.base import BaseCollector
from collector.dcinside import DCInsideCollector
from collector.naver_cafe import NaverCafeCollector
from shared.config import Settings, configure_logging, get_settings, now_kst, parse_iso_kst
from shared.defaults import DEFAULT_CRAWL_SOURCES
from shared.schemas import (
    IngestBatchRequest,
    PostMetricsBatchRequest,
    PostMetricUpdate,
    PostStatusRequest,
    RawPost,
    SourceSyncCheckpointRequest,
)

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


class IngestApiClient:
    """Edge 수집기 <-> 백엔드 API(GET /sources, POST /posts/*, POST /sources/checkpoint, POST /ingest)."""

    def __init__(self, settings: Settings):
        self.base_url = settings.ingest_api_url.rstrip("/").removesuffix("/ingest")
        client_base_url = f"{self.base_url}/" if self.base_url else ""
        self._client = httpx.Client(
            base_url=client_base_url,
            headers={"X-API-Key": settings.ingest_api_key},
            timeout=60.0,
        )

    def __enter__(self) -> IngestApiClient:
        return self

    def __exit__(self, *args: Any) -> None:
        self._client.close()

    def _post_json(self, path: str, payload: dict[str, Any], *, timeout: float | None = None) -> dict[str, Any]:
        kwargs: dict[str, Any] = {"json": payload}
        if timeout is not None:
            kwargs["timeout"] = timeout
        resp = self._client.post(path, **kwargs)
        resp.raise_for_status()
        return resp.json()

    def fetch_enabled_sources(self, *, fallback_defaults: bool = False) -> list[dict[str, Any]]:
        try:
            resp = self._client.get("sources", timeout=10.0)
            resp.raise_for_status()
            return list(resp.json())
        except Exception as exc:
            if fallback_defaults:
                logger.warning("Failed to fetch GET /sources (%s); using default sources for dry-run.", exc)
                return [dict(s) for s in DEFAULT_CRAWL_SOURCES]
            raise

    def fetch_post_statuses(self, post_ids: Sequence[str], batch_size: int = 200) -> dict[str, dict[str, Any]]:
        """목록에서 발견된 post_id들의 기존 DB 저장 상태를 일괄 조회합니다."""
        statuses: dict[str, dict[str, Any]] = {}
        unique_ids = list(dict.fromkeys(pid for pid in post_ids if pid))
        for batch in batched(unique_ids, batch_size):
            req = PostStatusRequest(post_ids=list(batch))
            body = self._post_json("posts/status", req.model_dump(), timeout=20.0)
            statuses.update(body.get("statuses") or {})
        return statuses

    def send_metric_updates(self, updates: Sequence[PostMetricUpdate], batch_size: int = 100) -> int:
        """상세 크롤링 없이 목록 지표만으로 기존 글 반응지표를 0원 갱신합니다."""
        total_updated = 0
        for batch in batched(list(updates), batch_size):
            req = PostMetricsBatchRequest(updates=list(batch))
            body = self._post_json("posts/metrics", req.model_dump(), timeout=30.0)
            total_updated += int(body.get("updated", 0))
        return total_updated

    def update_source_checkpoint(self, source_id: str, synced_through_at: str) -> None:
        """구멍 없이 수집 완료된 체크포인트 시각을 백엔드 crawl_sources에 반영합니다."""
        req = SourceSyncCheckpointRequest(source_id=source_id, synced_through_at=synced_through_at)
        self._post_json("sources/checkpoint", req.model_dump(), timeout=15.0)

    def send_posts(self, posts: list[RawPost], batch_size: int = DEFAULT_INGEST_BATCH_SIZE) -> int:
        total_accepted = 0
        for batch in batched(posts, batch_size):
            req = IngestBatchRequest(posts=list(batch))
            body = self._post_json("ingest", req.model_dump())
            total_accepted += int(body.get("accepted", 0))
        return total_accepted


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


# 하위 호환 별칭
_matches_source_filter = matches_source_filter
_build_collector = build_collector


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


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="먹거리 핫딜 Edge 수집기 (무누락 Lookback 증분 수집)")
    parser.add_argument("--source", default="all", help="수집할 소스 필터 (all | dc | naver | 특정 source_id)")
    parser.add_argument(
        "--max-pages", "--pages", dest="max_pages", type=int, default=None, help="최대 목록 페이지 상한"
    )
    parser.add_argument("--limit", type=int, default=None, help="소스별 1회 신규 상세 수집 상한 오버라이드")
    parser.add_argument("--lookback-hours", type=int, default=None, help="강제 백필 시간 범위(시간) 오버라이드")
    parser.add_argument("--refresh-hours", type=int, default=None, help="기존 글 반응지표 갱신 시간 범위(시간)")
    parser.add_argument("--dry-run", action="store_true", help="/ingest 전송 없이 수집 결과만 출력")
    return parser


def _flush_sync_results(api: IngestApiClient, results: Sequence[SourceSyncResult], cfg: Settings) -> None:
    all_posts = [post for res in results for post in res.posts]
    all_metrics = [upd for res in results for upd in res.metric_updates]

    if all_posts:
        accepted = api.send_posts(all_posts)
        logger.info("Sent %d post(s) to %s (accepted=%d)", len(all_posts), cfg.ingest_api_url, accepted)

    if all_metrics:
        updated = api.send_metric_updates(all_metrics)
        logger.info("Refreshed metrics for %d existing post(s) (0 LLM cost)", updated)

    for res in results:
        if res.next_checkpoint:
            api.update_source_checkpoint(res.source_id, res.next_checkpoint)
            logger.info("Advanced checkpoint for '%s' -> %s", res.source_id, res.next_checkpoint)


def main() -> None:
    args = _build_arg_parser().parse_args()
    configure_logging()
    cfg = get_settings()

    with IngestApiClient(cfg) as api:
        try:
            sources = api.fetch_enabled_sources(fallback_defaults=args.dry_run)
        except Exception as exc:
            logger.error(
                "AWS 백엔드(%s)에서 수집 소스(GET /sources)를 가져오지 못했습니다. "
                ".env의 INGEST_API_URL / INGEST_API_KEY 설정을 확인해 주세요. (%s)",
                api.base_url or "(INGEST_API_URL 미설정)",
                exc,
            )
            sys.exit(1)

        target_sources = [s for s in sources if matches_source_filter(s, args.source)]
        if not target_sources:
            logger.warning("실행할 활성 수집 소스가 없습니다 (filter=%s).", args.source)
            return

        def _lookup(post_ids: Sequence[str]) -> dict[str, dict[str, Any]]:
            try:
                return api.fetch_post_statuses(post_ids)
            except Exception as exc:
                if args.dry_run:
                    logger.warning("Failed to fetch POST /posts/status (%s); assuming all unknown for dry-run.", exc)
                    return {}
                raise

        results = sync_sources(
            target_sources,
            status_lookup=_lookup,
            max_pages_override=args.max_pages,
            max_details_override=args.limit,
            refresh_hours_override=args.refresh_hours,
            lookback_hours_override=args.lookback_hours,
        )

        all_posts = [post for res in results for post in res.posts]
        all_metrics = [upd for res in results for upd in res.metric_updates]
        logger.info("Total collected new posts: %d | metric updates: %d", len(all_posts), len(all_metrics))

        if args.dry_run:
            for p in all_posts[:15]:
                print(f"[{p.post_id}] {p.title} (댓글 {len(p.comments)}개, 이미지 {len(p.images)}장) -> {p.post_url}")
            return

        _flush_sync_results(api, results, cfg)


if __name__ == "__main__":
    main()
