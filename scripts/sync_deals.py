"""로컬 Edge 수집기 CLI (Lookback 목록 스캔 -> Ingest API 상태 대조 -> 증분 수집 전송).

Usage:
    uv run python -m scripts.sync_deals
    uv run python -m scripts.sync_deals --source naver --max-pages 5 --limit 10
    uv run python -m scripts.sync_deals --source dc --lookback-hours 48 --dry-run
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Sequence
from itertools import batched
from typing import Any

import httpx

from collector.runner import (
    DEFAULT_INGEST_BATCH_SIZE,
    SourceSyncResult,
    matches_source_filter,
    sync_sources,
)
from shared.config import Settings, configure_logging, get_settings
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
