"""순수 도메인 유틸리티 (URL 정규화 · 임베딩 벡터 · 하이브리드 중복 후보 선별 · 키워드 매칭 · N:1 딜 병합)."""

from __future__ import annotations

import math
import struct
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from shared.config import parse_iso_kst

_SEARCHABLE_DEAL_FIELDS: tuple[str, ...] = (
    "brand_product",
    "title",
    "summary_ko",
    "platform",
)


def normalize_action_url(url: str | None) -> str:
    """http(s) 링크에서 www·끝 슬래시·utm_* 쿼리·프래그먼트를 제거해 정규화합니다."""
    cleaned = str(url or "").strip()
    if not cleaned:
        return ""
    try:
        parsed = urlsplit(cleaned)
    except ValueError:
        return ""
    scheme = parsed.scheme.lower()
    if scheme not in ("http", "https") or not parsed.netloc:
        return ""

    host = parsed.netloc.lower().removeprefix("www.")
    path = parsed.path.rstrip("/")
    kept_query = sorted(
        (k, v)
        for k, v in parse_qsl(parsed.query, keep_blank_values=False)
        if not k.lower().startswith("utm_")
    )
    return urlunsplit((scheme, host, path, urlencode(kept_query), ""))


def normalize_embedding(values: Sequence[float]) -> tuple[float, ...]:
    """벡터를 L2 정규화해 반환합니다 (빈 입력 또는 영벡터면 빈 튜플)."""
    if not values:
        return ()
    floats = tuple(float(v) for v in values)
    norm = math.sqrt(sum(v * v for v in floats))
    if norm == 0.0:
        return ()
    return tuple(v / norm for v in floats)


def pack_embedding(values: Sequence[float]) -> bytes:
    """임베딩 벡터를 L2 정규화한 뒤 little-endian float16 바이트로 압축합니다."""
    unit = normalize_embedding(values)
    if not unit:
        return b""
    return struct.pack(f"<{len(unit)}e", *unit)


def unpack_embedding(raw: Any) -> tuple[float, ...]:
    """DynamoDB Binary/bytes 또는 숫자 시퀀스를 float 튜플로 복원합니다."""
    if raw is None:
        return ()
    if isinstance(raw, (bytes, bytearray, memoryview)):
        buf = bytes(raw)
        if not buf or len(buf) % 2 != 0:
            return ()
        return struct.unpack(f"<{len(buf) // 2}e", buf)
    if hasattr(raw, "value"):
        return unpack_embedding(raw.value)
    if isinstance(raw, Sequence) and not isinstance(raw, str):
        return tuple(float(v) for v in raw)
    return ()


def cosine_similarity(left: Sequence[float], right: Sequence[float]) -> float:
    """두 벡터의 코사인 유사도를 반환합니다 (길이 불일치 또는 빈 입력이면 0.0)."""
    if not left or not right or len(left) != len(right):
        return 0.0
    dot = 0.0
    norm_l = 0.0
    norm_r = 0.0
    for a, b in zip(left, right):
        fa = float(a)
        fb = float(b)
        dot += fa * fb
        norm_l += fa * fa
        norm_r += fb * fb
    if norm_l == 0.0 or norm_r == 0.0:
        return 0.0
    return dot / (math.sqrt(norm_l) * math.sqrt(norm_r))


def _deal_recency_key(deal: Mapping[str, Any]) -> str:
    return str(deal.get("created_at") or deal.get("posted_at") or "")


def select_dedup_context_deals(
    chunk_candidates: Sequence[tuple[Mapping[str, Any], Sequence[float]]],
    active_deals: Sequence[tuple[Mapping[str, Any], Sequence[float]]],
    *,
    now_dt: datetime,
    recent_hours: int = 6,
    recent_cap: int = 15,
    per_item_top_k: int = 3,
    min_similarity: float = 0.55,
) -> list[dict[str, Any]]:
    """최근 시간 윈도우 ACTIVE 딜과 건별 임베딩 Top-K ACTIVE 딜의 합집합을 반환합니다."""
    if not chunk_candidates or not active_deals:
        return []

    cutoff_dt = now_dt - timedelta(hours=recent_hours)
    recent_matches: list[tuple[datetime, dict[str, Any]]] = []
    for deal, _ in active_deals:
        dt = parse_iso_kst(str(deal.get("created_at") or deal.get("posted_at") or ""))
        if dt is not None and dt >= cutoff_dt:
            recent_matches.append((dt, dict(deal)))
    recent_matches.sort(key=lambda row: row[0], reverse=True)
    recent_selected = [deal for _, deal in recent_matches[: max(0, recent_cap)]]

    best_sim_by_id: dict[str, float] = {}
    deal_by_id: dict[str, dict[str, Any]] = {}

    if per_item_top_k > 0:
        for _, cand_vec in chunk_candidates:
            if not cand_vec:
                continue
            scored: list[tuple[float, str, dict[str, Any]]] = []
            for active_deal, active_vec in active_deals:
                if not active_vec:
                    continue
                sim = cosine_similarity(cand_vec, active_vec)
                if sim >= min_similarity:
                    did = str(active_deal.get("deal_id") or "")
                    if did:
                        scored.append((sim, did, dict(active_deal)))
            scored.sort(key=lambda row: _deal_recency_key(row[2]), reverse=True)
            scored.sort(key=lambda row: row[0], reverse=True)
            for sim, did, deal_dict in scored[:per_item_top_k]:
                if sim > best_sim_by_id.get(did, -1.0):
                    best_sim_by_id[did] = sim
                    deal_by_id[did] = deal_dict

    sim_ordered = [
        deal_by_id[did]
        for did, _ in sorted(best_sim_by_id.items(), key=lambda kv: (-kv[1], kv[0]))
    ]
    seen: set[str] = set()
    merged: list[dict[str, Any]] = []
    for deal in (*sim_ordered, *recent_selected):
        did = str(deal.get("deal_id") or "")
        if did and did not in seen:
            seen.add(did)
            merged.append(deal)
    return merged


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
        expires_at = (
            min(str(exp_existing), str(exp_incoming))
            if status == "EXPIRED"
            else max(str(exp_existing), str(exp_incoming))
        )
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
