"""계층 2: 독립 중복 통합 서비스 (PENDING -> URL 병합 -> 소청크 순차 누적 & 임베딩 하이브리드 대조 -> ACTIVE)."""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from datetime import datetime
from itertools import batched
from typing import Any

from backend.db.repository import HotdealRepository
from backend.domain import (
    merge_deal_fields,
    normalize_action_url,
    pack_embedding,
    select_dedup_context_deals,
    unpack_embedding,
)
from backend.services.formatting import format_deal_for_dedup, format_deal_for_embedding, parse_iso_kst
from backend.services.gemini_client import GeminiClient
from shared.config import Settings, get_settings, now_kst
from shared.schemas import DbDedupResult, InBatchDedupResult, InBatchMergeGroup

logger = logging.getLogger(__name__)

PENDING_CHUNK_SIZE = 10
RECENT_ACTIVE_HOURS = 6
RECENT_ACTIVE_CAP = 15
PER_ITEM_TOP_K = 3
MIN_EMBEDDING_SIMILARITY = 0.55
EMBEDDING_FALLBACK_ACTIVE_CAP = 30

IN_BATCH_DEDUP_SYSTEM_PROMPT = """너는 중복 통합 대기(PENDING) 중인 먹거리 할인 후보 목록에서
동일한 행사·프로모션을 묶는 전문가야.

규칙:
1. 브랜드·상품, 핵심 할인 혜택(또는 동일 행사 링크/원문제목)이 실질적으로 같은 프로모션이면
   플랫폼 표기나 표현이 조금 달라도(예: `배민` vs `키링 앱`, `당근페이` vs `한솥 매장`, `치나` vs `치킨 1+1`)
   하나의 그룹(keep_index, merge_indices)으로 병합해.
2. 상위 프로모션(예: 쿠팡이츠 선착순 1만원 쿠폰)에 속하는 부분 브랜드/쿠폰 변형이나,
   같은 날 같은 플랫폼·같은 브랜드에서 메뉴명·개인 체감가만 다르게 언급된 파생 글
   (예: 쿠팡이츠 BBQ 황금올리브 9,500원 vs 속안심반반 vs 쏘이뿜 10,900원)도
   동일 회차 행사라면 대표 항목으로 병합해.
3. 원문제목과 링크도 함께 비교하되, 완전히 다른 상품·다른 할인 행사라면 병합하지 마.
4. 중복이 없으면 groups=[]를 반환해.
5. keep_index는 정보가 가장 풍부하거나 좋아요가 높은 항목을 선택해.
"""

DB_DEDUP_SYSTEM_PROMPT = """너는 신규 먹거리 할인 후보 목록을 기존 DB의 ACTIVE 딜 목록과 대조해
동일한 행사·프로모션을 매칭하는 전문가야.

규칙:
1. 신규 후보(candidate_index)가 기존 DB 딜(existing_deal_id)과 실질적으로 같은 프로모션이면
   플랫폼 표기나 제목 표현이 조금 달라도
   (예: `배민` vs `키링 앱`, `당근페이` vs `한솥 매장`, `신한카드` vs `신한SOL페이`)
   matches에 포함해. 원문제목과 링크도 함께 참고해.
2. 기존 ACTIVE 상위 프로모션(예: 쿠팡이츠 슈퍼딜 BBQ·GS25·던킨 1만원)에 포함된 부분 브랜드 언급이나,
   같은 날 같은 플랫폼·같은 브랜드에서 메뉴명·개인 체감가만 다르게 언급된 파생 글
   (예: 쿠팡이츠 BBQ 황금올리브 9,500원 vs 속안심반반 vs 쏘이뿜 10,900원)도
   동일 회차 행사라면 해당 existing_deal_id에 매칭해.
3. 완전히 다른 상품·다른 할인 행사라면 매칭하지 마.
4. existing_deal_id는 반드시 제공된 목록에 있는 문자열을 그대로 사용해.
5. 매칭되는 것이 없으면 matches=[]를 반환해.
"""


def _format_candidate_chunk(candidates: Sequence[Mapping[str, Any]]) -> str:
    return "\n".join(format_deal_for_dedup(f"[{i}]", d, include_meta=True) for i, d in enumerate(candidates))


def _merge_pending_dicts(keep: dict[str, Any], dup: Mapping[str, Any]) -> dict[str, Any]:
    merged = dict(keep)
    merged.update(merge_deal_fields(keep, dup))
    return merged


def _record_absorbed(absorbed_ids: dict[str, list[str]], keep_id: str, dup_id: str) -> None:
    nested = absorbed_ids.pop(dup_id, [])
    bucket = absorbed_ids.setdefault(keep_id, [])
    for did in (dup_id, *nested):
        if did != keep_id and did not in bucket:
            bucket.append(did)


def _apply_merge_groups(
    chunk: Sequence[dict[str, Any]],
    groups: Sequence[InBatchMergeGroup],
    absorbed_ids: dict[str, list[str]],
) -> tuple[list[dict[str, Any]], int]:
    working = [dict(d) for d in chunk]
    absorbed_indices: set[int] = set()
    for group in groups:
        k = group.keep_index
        if not (0 <= k < len(working)) or k in absorbed_indices:
            continue
        keep_id = str(working[k]["deal_id"])
        for m in group.merge_indices:
            if m == k or not (0 <= m < len(working)) or m in absorbed_indices:
                continue
            dup_id = str(working[m]["deal_id"])
            working[k] = _merge_pending_dicts(working[k], working[m])
            _record_absorbed(absorbed_ids, keep_id, dup_id)
            absorbed_indices.add(m)
    remaining = [rec for idx, rec in enumerate(working) if idx not in absorbed_indices]
    return remaining, len(absorbed_indices)


class DealDedupService:
    """PENDING 딜을 주기적으로 단일 실행 통합해 ACTIVE로 승격하는 독립 중복 제거 서비스."""

    def __init__(
        self,
        repo: HotdealRepository,
        settings: Settings | None = None,
        genai_client: Any | None = None,
        *,
        chunk_size: int = PENDING_CHUNK_SIZE,
        recent_hours: int = RECENT_ACTIVE_HOURS,
        recent_cap: int = RECENT_ACTIVE_CAP,
        per_item_top_k: int = PER_ITEM_TOP_K,
        min_similarity: float = MIN_EMBEDDING_SIMILARITY,
    ):
        self.repo = repo
        self.settings = settings or get_settings()
        self.gemini = GeminiClient(settings=self.settings, client=genai_client)
        self.chunk_size = max(2, chunk_size)
        self.recent_hours = recent_hours
        self.recent_cap = recent_cap
        self.per_item_top_k = per_item_top_k
        self.min_similarity = min_similarity

    def _safe_embed_deals(self, deals: Sequence[Mapping[str, Any]]) -> dict[str, tuple[float, ...]]:
        if not deals:
            return {}
        texts = [format_deal_for_embedding(d) or str(d.get("deal_id") or "") for d in deals]
        try:
            vectors = self.gemini.embed_texts(texts)
        except Exception as exc:
            logger.warning("Embedding generation failed; falling back to recent ACTIVE window: %s", exc)
            return {}
        result: dict[str, tuple[float, ...]] = {}
        for deal, vec in zip(deals, vectors):
            if did := str(deal.get("deal_id") or ""):
                result[did] = tuple(float(v) for v in vec)
        return result

    def _backfill_active_embeddings(
        self,
        active_pool: list[dict[str, Any]],
    ) -> tuple[dict[str, tuple[float, ...]], dict[str, str]]:
        target_model = self.settings.gemini_embedding_model
        active_vecs: dict[str, tuple[float, ...]] = {}
        active_url_index: dict[str, str] = {}
        missing_deals: list[dict[str, Any]] = []

        for deal in active_pool:
            did = str(deal.get("deal_id") or "")
            if not did:
                continue
            if norm := normalize_action_url(deal.get("action_url")):
                active_url_index.setdefault(norm, did)
            vec = unpack_embedding(deal.get("embedding"))
            stored_model = str(deal.get("embedding_model") or "")
            if vec and stored_model == target_model:
                active_vecs[did] = vec
            else:
                missing_deals.append(deal)

        if missing_deals:
            generated = self._safe_embed_deals(missing_deals)
            for deal in missing_deals:
                did = str(deal["deal_id"])
                if vec := generated.get(did):
                    packed = pack_embedding(vec)
                    if packed:
                        self.repo.update_deal_embedding(did, packed, embedding_model=target_model)
                        deal["embedding"] = packed
                        deal["embedding_model"] = target_model
                        active_vecs[did] = unpack_embedding(packed)
            if generated:
                logger.info("Backfilled embeddings (%s) for %d ACTIVE deal(s)", target_model, len(generated))

        return active_vecs, active_url_index

    @staticmethod
    def _merge_pending_by_url(
        pending: list[dict[str, Any]],
        absorbed_ids: dict[str, list[str]],
    ) -> tuple[list[dict[str, Any]], int]:
        by_url: dict[str, list[int]] = {}
        for idx, deal in enumerate(pending):
            if norm := normalize_action_url(deal.get("action_url")):
                by_url.setdefault(norm, []).append(idx)

        working = [dict(d) for d in pending]
        absorbed_indices: set[int] = set()
        for indices in by_url.values():
            if len(indices) < 2:
                continue
            keep_idx = max(indices, key=lambda i: (int(working[i].get("max_like_count", 0)), -i))
            keep_id = str(working[keep_idx]["deal_id"])
            for idx in indices:
                if idx == keep_idx:
                    continue
                dup_id = str(working[idx]["deal_id"])
                working[keep_idx] = _merge_pending_dicts(working[keep_idx], working[idx])
                _record_absorbed(absorbed_ids, keep_id, dup_id)
                absorbed_indices.add(idx)

        remaining = [rec for idx, rec in enumerate(working) if idx not in absorbed_indices]
        return remaining, len(absorbed_indices)

    def _dedup_chunk_in_batch(
        self,
        chunk: Sequence[dict[str, Any]],
        absorbed_ids: dict[str, list[str]],
    ) -> tuple[list[dict[str, Any]], int]:
        if len(chunk) < 2:
            return [dict(d) for d in chunk], 0

        prompt = "이번 중복 통합 대기(PENDING) 먹거리 할인 후보 목록:\n" + _format_candidate_chunk(chunk)
        try:
            result = self.gemini.generate_structured(
                prompt=prompt,
                system_instruction=IN_BATCH_DEDUP_SYSTEM_PROMPT,
                response_schema=InBatchDedupResult,
                thinking_level="low",
            )
        except Exception as exc:
            logger.warning("In-batch PENDING dedup failed; keeping chunk unmerged: %s", exc)
            return [dict(d) for d in chunk], 0

        return _apply_merge_groups(chunk, result.groups, absorbed_ids)

    def _match_against_active_pool(
        self,
        candidates: Sequence[dict[str, Any]],
        chunk_vecs: Mapping[str, tuple[float, ...]],
        active_pool: Sequence[dict[str, Any]],
        active_vecs: Mapping[str, tuple[float, ...]],
        active_url_index: Mapping[str, str],
        current_dt: datetime,
    ) -> dict[int, str]:
        if not candidates or not active_pool:
            return {}

        matched_map: dict[int, str] = {}
        unmatched: list[tuple[int, dict[str, Any]]] = []
        for idx, cand in enumerate(candidates):
            norm = normalize_action_url(cand.get("action_url"))
            if norm and norm in active_url_index:
                matched_map[idx] = active_url_index[norm]
            else:
                unmatched.append((idx, cand))

        if not unmatched:
            return matched_map

        has_candidate_vec = any(chunk_vecs.get(str(cand["deal_id"])) for _, cand in unmatched)
        if has_candidate_vec:
            unmatched_with_vecs = [(cand, chunk_vecs.get(str(cand["deal_id"]), ())) for _, cand in unmatched]
            active_with_vecs = [(deal, active_vecs.get(str(deal["deal_id"]), ())) for deal in active_pool]
            relevant_active = select_dedup_context_deals(
                unmatched_with_vecs,
                active_with_vecs,
                now_dt=current_dt,
                recent_hours=self.recent_hours,
                recent_cap=self.recent_cap,
                per_item_top_k=self.per_item_top_k,
                min_similarity=self.min_similarity,
            )
        else:
            relevant_active = [dict(d) for d in active_pool[:EMBEDDING_FALLBACK_ACTIVE_CAP]]

        if not relevant_active:
            logger.info("No related ACTIVE deals found via recency/embedding; skipping DB LLM dedup.")
            return matched_map

        valid_db_ids = {str(d["deal_id"]) for d in relevant_active}
        db_block = "\n".join(format_deal_for_dedup(f"- {d['deal_id']} |", d) for d in relevant_active)
        cand_block = _format_candidate_chunk([cand for _, cand in unmatched])
        prompt = f"[신규 배치 후보 목록]:\n{cand_block}\n\n[기존 DB ACTIVE 딜 목록]:\n{db_block}"

        try:
            result = self.gemini.generate_structured(
                prompt=prompt,
                system_instruction=DB_DEDUP_SYSTEM_PROMPT,
                response_schema=DbDedupResult,
                thinking_level="low",
            )
        except Exception as exc:
            logger.warning("ACTIVE DB dedup failed; promoting unmatched candidates as new deals: %s", exc)
            return matched_map

        for match in result.matches:
            if 0 <= match.candidate_index < len(unmatched) and match.existing_deal_id in valid_db_ids:
                orig_idx = unmatched[match.candidate_index][0]
                matched_map[orig_idx] = match.existing_deal_id
        return matched_map

    def _apply_merge_into_active(
        self,
        *,
        cand: dict[str, Any],
        existing_id: str,
        absorbed_ids: dict[str, list[str]],
        active_pool: list[dict[str, Any]],
        active_url_index: dict[str, str],
    ) -> bool:
        merged = self.repo.merge_duplicate_deal(deal_id=existing_id, incoming=cand)
        if merged is None:
            return False

        cand_id = str(cand["deal_id"])
        source_ids = list(dict.fromkeys([*(cand.get("source_post_ids") or []), cand_id]))
        for sp_id in source_ids:
            if sp_id:
                self.repo.update_post_deal_id(str(sp_id), existing_id)

        for dup_id in dict.fromkeys([cand_id, *absorbed_ids.get(cand_id, [])]):
            if dup_id and dup_id != existing_id:
                self.repo.delete_deal(dup_id)

        for idx, item in enumerate(active_pool):
            if str(item.get("deal_id")) == existing_id:
                active_pool[idx] = merged
                break
        if norm := normalize_action_url(merged.get("action_url")):
            active_url_index.setdefault(norm, existing_id)
        logger.info(
            "Merged PENDING deal %s into ACTIVE deal %s (mentions=%d)",
            cand_id,
            existing_id,
            int(merged.get("mention_count", 1)),
        )
        return True

    def _apply_promote_pending(
        self,
        *,
        cand: dict[str, Any],
        vec: Sequence[float],
        now_iso: str,
        absorbed_ids: dict[str, list[str]],
        active_pool: list[dict[str, Any]],
        active_vecs: dict[str, tuple[float, ...]],
        active_url_index: dict[str, str],
    ) -> None:
        cand_id = str(cand["deal_id"])
        packed = pack_embedding(vec) if vec else None
        promoted = self.repo.promote_pending_deal(
            cand,
            embedding=packed,
            embedding_model=self.settings.gemini_embedding_model if packed else None,
            updated_at=now_iso,
        )

        dups = [aid for aid in absorbed_ids.get(cand_id, []) if aid and aid != cand_id]
        if dups:
            for sp_id in promoted.get("source_post_ids") or []:
                if sp_id and sp_id != cand_id:
                    self.repo.update_post_deal_id(str(sp_id), cand_id)
            for dup_id in dups:
                self.repo.delete_deal(dup_id)

        active_pool.insert(0, promoted)
        if packed:
            active_vecs[cand_id] = unpack_embedding(packed)
        if norm := normalize_action_url(promoted.get("action_url")):
            active_url_index.setdefault(norm, cand_id)
        logger.info("Promoted PENDING deal %s to ACTIVE (absorbed=%d)", cand_id, len(dups))

    def run(self, now: datetime | None = None) -> dict[str, int]:
        """PENDING 딜 전건을 순차 소청크로 중복 통합해 ACTIVE 승격 또는 기존 딜 병합을 수행합니다."""
        stats = {
            "pending_loaded": 0,
            "expired": 0,
            "promoted": 0,
            "merged_in_batch": 0,
            "merged_into_active": 0,
        }
        pending_deals = self.repo.get_pending_deals()
        if not pending_deals:
            return stats

        current_dt = now or now_kst()
        now_iso = current_dt.isoformat(timespec="seconds")
        stats["pending_loaded"] = len(pending_deals)

        valid_pending: list[dict[str, Any]] = []
        for deal in pending_deals:
            exp_dt = parse_iso_kst(str(deal.get("expires_at") or ""))
            if exp_dt is not None and exp_dt <= current_dt:
                self.repo.expire_deal(str(deal["deal_id"]), updated_at=now_iso)
                stats["expired"] += 1
            else:
                valid_pending.append(deal)

        if not valid_pending:
            return stats

        active_pool = self.repo.get_active_deals(now_iso=now_iso, sort_by="recent", limit=None)
        active_vecs, active_url_index = self._backfill_active_embeddings(active_pool)

        absorbed_ids: dict[str, list[str]] = {}
        url_deduped, url_merged_count = self._merge_pending_by_url(valid_pending, absorbed_ids)
        stats["merged_in_batch"] += url_merged_count
        if url_merged_count:
            logger.info("PENDING URL dedup compressed %d -> %d deal(s)", len(valid_pending), len(url_deduped))

        for chunk in batched(url_deduped, self.chunk_size):
            consolidated, llm_merged_count = self._dedup_chunk_in_batch(chunk, absorbed_ids)
            stats["merged_in_batch"] += llm_merged_count

            chunk_vecs = self._safe_embed_deals(consolidated)
            db_matches = self._match_against_active_pool(
                consolidated,
                chunk_vecs,
                active_pool,
                active_vecs,
                active_url_index,
                current_dt,
            )

            for idx, cand in enumerate(consolidated):
                existing_id = db_matches.get(idx)
                if existing_id and self._apply_merge_into_active(
                    cand=cand,
                    existing_id=existing_id,
                    absorbed_ids=absorbed_ids,
                    active_pool=active_pool,
                    active_url_index=active_url_index,
                ):
                    stats["merged_into_active"] += 1
                    continue

                self._apply_promote_pending(
                    cand=cand,
                    vec=chunk_vecs.get(str(cand["deal_id"]), ()),
                    now_iso=now_iso,
                    absorbed_ids=absorbed_ids,
                    active_pool=active_pool,
                    active_vecs=active_vecs,
                    active_url_index=active_url_index,
                )
                stats["promoted"] += 1

        return stats
