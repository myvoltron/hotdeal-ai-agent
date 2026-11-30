"""로컬 Edge 수집기 실행 진입점 (GET /sources 조회 -> 수집 -> POST /ingest 전송).

Usage:
    uv run python -m collector.sync_deals
    uv run python -m collector.sync_deals --source naver_cafe --pages 1 --limit 5
    uv run python -m collector.sync_deals --source dc --pages 1 --limit 3 --dry-run
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import httpx

from collector.base import BaseCollector
from collector.dcinside import DCInsideCollector
from collector.naver_cafe import NaverCafeCollector
from shared.config import Settings, configure_logging, get_settings
from shared.defaults import DEFAULT_CRAWL_SOURCES
from shared.schemas import IngestBatchRequest, RawPost

logger = logging.getLogger(__name__)

# API Gateway HTTP API 10MB 페이로드 상한을 고려한 이미지 포함 배치 전송 기본 크기
DEFAULT_INGEST_BATCH_SIZE = 20


class IngestApiClient:
    """로컬 Edge 수집기 <-> 백엔드 FastAPI(GET /sources, POST /ingest) HTTP 클라이언트."""

    def __init__(self, settings: Settings):
        self.base_url = settings.ingest_api_url.rstrip("/").removesuffix("/ingest")
        self.ingest_url = settings.ingest_api_url
        self._client = httpx.Client(headers={"X-API-Key": settings.ingest_api_key}, timeout=60.0)

    def __enter__(self) -> IngestApiClient:
        return self

    def __exit__(self, *args: Any) -> None:
        self._client.close()

    def fetch_enabled_sources(self, *, fallback_defaults: bool = False) -> list[dict[str, Any]]:
        try:
            resp = self._client.get(f"{self.base_url}/sources", timeout=10.0)
            resp.raise_for_status()
            return list(resp.json())
        except Exception as exc:
            if fallback_defaults:
                logger.warning("Failed to fetch GET /sources (%s); using default sources for dry-run.", exc)
                return [dict(s) for s in DEFAULT_CRAWL_SOURCES]
            raise

    def send_posts(self, posts: list[RawPost], batch_size: int = DEFAULT_INGEST_BATCH_SIZE) -> int:
        total_accepted = 0
        for i in range(0, len(posts), batch_size):
            req = IngestBatchRequest(posts=posts[i : i + batch_size])
            resp = self._client.post(self.ingest_url, json=req.model_dump())
            resp.raise_for_status()
            total_accepted += int(resp.json().get("accepted", 0))
        return total_accepted


def _matches_source_filter(src: dict[str, Any], source_filter: str) -> bool:
    if source_filter == "all":
        return True
    sid = str(src.get("source_id", ""))
    stype = str(src.get("source_type", ""))
    alias_map = {"dc": "dcinside", "naver": "naver_cafe"}
    target_type = alias_map.get(source_filter, source_filter)
    return sid == source_filter or stype == target_type


def _build_collector(src: dict[str, Any]) -> BaseCollector:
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
            per_page=int(cfg.get("per_page", 15)),
            **common,
        )
    raise ValueError(f"Unsupported source_type: {stype}")


def _collect_single_source(
    src: dict[str, Any],
    *,
    pages_override: int | None = None,
    limit: int | None = None,
    collector_factory: Callable[[dict[str, Any]], BaseCollector] = _build_collector,
) -> list[RawPost]:
    source_id = str(src["source_id"])
    pages = pages_override or int(src.get("pages", 1))
    try:
        return collector_factory(src).collect(pages=pages, limit=limit)
    except Exception as exc:
        logger.exception("Collection failed for source '%s': %s", source_id, exc)
        return []


def collect_sources(
    sources: list[dict[str, Any]],
    *,
    pages_override: int | None = None,
    limit: int | None = None,
    collector_factory: Callable[[dict[str, Any]], BaseCollector] = _build_collector,
) -> list[RawPost]:
    """활성 수집 소스들을 스레드 풀로 병렬 수집해 결과를 합칩니다."""
    if not sources:
        return []
    if len(sources) == 1:
        return _collect_single_source(
            sources[0],
            pages_override=pages_override,
            limit=limit,
            collector_factory=collector_factory,
        )

    all_posts: list[RawPost] = []
    with ThreadPoolExecutor(max_workers=min(len(sources), 8), thread_name_prefix="collector") as pool:
        futures = [
            pool.submit(
                _collect_single_source,
                src,
                pages_override=pages_override,
                limit=limit,
                collector_factory=collector_factory,
            )
            for src in sources
        ]
        for fut in futures:
            all_posts.extend(fut.result())
    return all_posts


def main() -> None:
    parser = argparse.ArgumentParser(description="먹거리 핫딜 로컬 Edge 수집기 (crawl_sources DB 기반)")
    parser.add_argument("--source", default="all", help="수집할 소스 필터 (all | dc | naver | 특정 source_id)")
    parser.add_argument("--pages", type=int, default=None, help="수집할 최신 페이지 수 오버라이드")
    parser.add_argument("--limit", type=int, default=None, help="소스별 최대 수집 게시글 수 (빠른 테스트용)")
    parser.add_argument("--dry-run", action="store_true", help="/ingest 전송 없이 수집 결과만 출력")
    args = parser.parse_args()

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

        target_sources = [s for s in sources if _matches_source_filter(s, args.source)]
        if not target_sources:
            logger.warning("실행할 활성 수집 소스가 없습니다 (filter=%s).", args.source)
            return

        all_posts = collect_sources(target_sources, pages_override=args.pages, limit=args.limit)

        logger.info("Total collected posts: %d", len(all_posts))
        if args.dry_run:
            for p in all_posts[:15]:
                print(f"[{p.post_id}] {p.title} (댓글 {len(p.comments)}개, 이미지 {len(p.images)}장) -> {p.post_url}")
            return

        if not all_posts:
            logger.info("No posts to send.")
            return

        accepted = api.send_posts(all_posts)
        logger.info("Sent %d post(s) to %s (accepted=%d)", len(all_posts), cfg.ingest_api_url, accepted)


if __name__ == "__main__":
    main()
