"""순수 도메인 유틸리티 (중복 제거 병합 · 키워드 매칭 · N:1 딜 병합)."""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from typing import Any, TypeVar

from shared.schemas import DealRecord

T = TypeVar("T")

_SEARCHABLE_DEAL_FIELDS: tuple[str, ...] = (
    "brand_product",
    "title",
    "summary_ko",
    "platform",
)


def chunked(items: Sequence[T], size: int) -> Iterator[Sequence[T]]:
    """시퀀스를 size 단위의 연속 청크로 분할해 순회합니다."""
    if size < 1:
        raise ValueError(f"Chunk size must be >= 1, got {size}")
    for idx in range(0, len(items), size):
        yield items[idx : idx + size]


def merge_unique(existing: Sequence[str], incoming: Sequence[str], limit: int = 12) -> list[str]:
    """기존 문자열 목록 순서를 유지하며 중복 없이 신규 항목을 상한(limit)까지 병합합니다."""
    merged: list[str] = []
    seen: set[str] = set()
    for item in (*existing, *incoming):
        cleaned = (item or "").strip()
        if cleaned and cleaned not in seen:
            seen.add(cleaned)
            merged.append(cleaned)
            if len(merged) >= limit:
                break
    return merged


def matches_keyword(item: Mapping[str, Any], keyword: str) -> bool:
    """딜 딕셔너리의 주요 텍스트 필드에 keyword가 대소문자 무시 부분 일치하는지 반환합니다."""
    kw = keyword.lower().strip()
    if not kw:
        return True
    searchable = " ".join(str(item.get(field) or "") for field in _SEARCHABLE_DEAL_FIELDS).lower()
    return kw in searchable


def merge_deal_fields(
    existing: Mapping[str, Any],
    incoming: Mapping[str, Any],
    *,
    updated_at: str | None = None,
) -> dict[str, Any]:
    """N:1 중복 딜 병합 시 갱신되는 공통 필드 딕셔너리를 계산합니다 (Stage 2 · Stage 3 단일 구현)."""
    existing_sources = [s for s in (existing.get("source_post_ids") or []) if s]
    incoming_sources = [s for s in (incoming.get("source_post_ids") or []) if s]
    source_ids = merge_unique(existing_sources, incoming_sources, limit=50)

    existing_urls = list(existing.get("post_urls") or [])
    incoming_urls = list(incoming.get("post_urls") or [])
    if not incoming_urls and incoming.get("post_url"):
        incoming_urls = [str(incoming["post_url"])]
    post_urls = merge_unique(existing_urls, incoming_urls, limit=50)

    added_sources = len(source_ids) - len(existing_sources)
    mention_count = max(len(source_ids), int(existing.get("mention_count", 1)) + max(0, added_sources))

    conditions = merge_unique(list(existing.get("conditions") or []), list(incoming.get("conditions") or []), limit=12)
    status = (
        "EXPIRED"
        if (existing.get("status") == "EXPIRED" or incoming.get("status") == "EXPIRED")
        else existing.get("status", "ACTIVE")
    )

    exp_existing = existing.get("expires_at")
    exp_incoming = incoming.get("expires_at")
    if exp_existing and exp_incoming:
        expires_at = min(str(exp_existing), str(exp_incoming))
    else:
        expires_at = exp_existing or exp_incoming

    price = existing.get("effective_price_krw")
    if price is None and incoming.get("effective_price_krw") is not None:
        price = int(incoming["effective_price_krw"])

    merged: dict[str, Any] = {
        "status": status,
        "expires_at": expires_at,
        "conditions": conditions,
        "action_url": existing.get("action_url") or incoming.get("action_url"),
        "effective_price_krw": int(price) if price is not None else None,
        "source_post_ids": source_ids,
        "post_urls": post_urls,
        "mention_count": mention_count,
        "max_like_count": max(int(existing.get("max_like_count", 0)), int(incoming.get("max_like_count", 0))),
        "max_view_count": max(int(existing.get("max_view_count", 0)), int(incoming.get("max_view_count", 0))),
        "max_comment_count": max(int(existing.get("max_comment_count", 0)), int(incoming.get("max_comment_count", 0))),
    }
    if updated_at is not None:
        merged["updated_at"] = updated_at
    return merged


def merge_candidate_records(keep: DealRecord, dup: DealRecord) -> DealRecord:
    """Stage 2 배치 내부 중복 후보 dup을 대표 후보 keep에 병합합니다."""
    updates = merge_deal_fields(keep.model_dump(), dup.model_dump())
    return keep.model_copy(update=updates)
