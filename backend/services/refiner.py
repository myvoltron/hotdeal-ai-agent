"""3단계 청크 상한 배치 파이프라인 (Stage 1 순수 추출 -> Stage 2 배치 통합 -> Stage 3 DB 대조)."""

from __future__ import annotations

import base64
import logging
from collections.abc import Sequence
from datetime import datetime
from itertools import batched
from typing import Any

from google.genai import types

from backend.db.repository import HotdealRepository
from backend.domain import merge_candidate_records
from backend.services.briefing import run_threshold_briefing
from backend.services.discord_client import DiscordClient
from backend.services.formatting import (
    default_expires_at,
    format_deal_for_dedup,
    parse_iso_kst,
)
from backend.services.gemini_client import GeminiClient
from backend.services.prefilter import PrefilterService
from shared.config import Settings, get_settings, now_kst
from shared.schemas import (
    DbDedupResult,
    DealRecord,
    InBatchDedupResult,
    InBatchMergeGroup,
    PostRecord,
    RawPost,
    RefinedPostResult,
)

logger = logging.getLogger(__name__)

DEDUP_CHUNK_SIZE = 40
DB_ACTIVE_COMPARE_LIMIT = 50

EXTRACT_SYSTEM_PROMPT = """너는 한국 먹거리(치킨, 피자, 카페, 배달앱 쿠폰, 편의점, 가공식품, 외식) 할인 정보만
정밀하게 선별하는 데이터 정제 전문가야.
게시글의 제목, 본문, 댓글(초기+최신), 외부 링크, 첨부 이미지(결제 캡처·쿠폰 배너),
작성 시각(posted_at), 현재 시각(now)을 종합 분석해 JSON으로 추출해.

필수 규칙:
1. 먹거리/식음료/배달/신선식품 할인·쿠폰·특가와 무관한 글(단순 구매후기, 당첨자랑, 잡담,
   질문글, 바이럴·광고·홍보성 글, 단순 음식 레시피/치밥 꿀팁, 화장품/의류/전자제품/통신/금융 룰렛/퀴즈)은
   반드시 is_deal=false로 반환해.
   질문글('~되나요?', '~어디서 받나요?')은 댓글에 답이 있더라도 is_deal=false로 처리해.
2. 게시글 1건당 대표 딜 1건으로 추출해. 여러 브랜드 딜이 정리된 모음글은 개별 항목으로 쪼개지 말고
   1건의 대표 딜로 요약하되, 주요 브랜드명과 핵심 혜택을 brand_product와 summary_ko에 빠짐없이 포함해.
3. 환각(Hallucination) 금지: 본문·이미지에 없는 가격(effective_price_krw), 플랫폼, 링크는
   절대 추측하지 말고 null로 남겨. action_url은 제공된 외부 링크 중 실제 쿠폰/구매 URL만 선택해.
4. 보수적 만료 판별:
   - 본문·최신 댓글에 종료/품절/마감/끝남/놓쳤/털림/막힘/소진 언급이 있으면 status="EXPIRED".
   - 명시된 종료 시각이 현재 시각(now)보다 이전이면 반드시 status="EXPIRED".
   - 기한 미명시 선착순/당일 딜은 보수적으로 posted_at + 12시간을 expires_at(+09:00)으로 설정해.
5. deal_type은 '확정할인' | '선착순' | '타겟/계정별' | '추첨/랜덤' 중 가장 적절한 것을 골라.
6. 댓글에 나온 실전 팁(미참여 매장 주의, T멤버십 중복, 가격 변동 등)은 conditions에 반영해.
7. summary_ko는 한눈에 이해되는 한국어 한 줄 요약(40~80자)으로 작성해.
"""

IN_BATCH_DEDUP_SYSTEM_PROMPT = """너는 이번 수집 배치에서 추출된 먹거리 할인 후보 목록 중
완전히 동일한 행사(같은 브랜드 + 같은 플랫폼/결제수단 + 같은 핵심 할인 혜택)를 묶는 전문가야.

규칙:
1. 확실히 동일한 행사인 항목들만 하나의 그룹(keep_index, merge_indices)으로 묶어.
2. 브랜드만 같고 상품·플랫폼·할인 조건이 다른 별개 행사는 절대 병합하지 마.
3. 중복이 없으면 groups=[]를 반환해.
4. keep_index는 정보가 가장 풍부하거나 좋아요가 높은 항목을 선택해.
"""

DB_DEDUP_SYSTEM_PROMPT = """너는 신규 먹거리 할인 후보 목록을 기존 DB의 ACTIVE 딜 목록과 대조해
완전히 동일한 행사(같은 브랜드 + 같은 플랫폼/결제수단 + 같은 핵심 할인 혜택)만 매칭하는 전문가야.

규칙:
1. 신규 후보(candidate_index)가 기존 DB 딜(existing_deal_id)과 확실히 동일한 행사일 때만 matches에 포함해.
2. 브랜드만 같고 상품·플랫폼·할인 조건이 다른 별개 행사는 절대 매칭하지 마.
3. existing_deal_id는 반드시 제공된 목록에 있는 문자열을 그대로 사용해.
4. 매칭되는 것이 없으면 matches=[]를 반환해.
"""


def _format_candidate_chunk(candidates: Sequence[DealRecord]) -> str:
    return "\n".join(
        format_deal_for_dedup(f"[{i}]", d.model_dump(), include_meta=True) for i, d in enumerate(candidates)
    )


def _apply_merge_groups(chunk: Sequence[DealRecord], groups: Sequence[InBatchMergeGroup]) -> list[DealRecord]:
    working = list(chunk)
    absorbed: set[int] = set()
    for group in groups:
        k = group.keep_index
        if not (0 <= k < len(working)) or k in absorbed:
            continue
        for m in group.merge_indices:
            if m == k or not (0 <= m < len(working)) or m in absorbed:
                continue
            working[k] = merge_candidate_records(working[k], working[m])
            absorbed.add(m)
    return [rec for idx, rec in enumerate(working) if idx not in absorbed]


def _record_deal_link(
    deal_id: str,
    source_post_ids: Sequence[str],
    final_deal_ids: list[str],
    post_to_deal_id: dict[str, str],
) -> None:
    final_deal_ids.append(deal_id)
    for sp_id in source_post_ids:
        post_to_deal_id[sp_id] = deal_id


class DealRefinerService:
    """posts + deals 2-테이블 기반 3단계 청크 상한 배치 정제 파이프라인."""

    def __init__(
        self,
        repo: HotdealRepository,
        discord: DiscordClient | None = None,
        settings: Settings | None = None,
        genai_client: Any | None = None,
        dedup_chunk_size: int = DEDUP_CHUNK_SIZE,
    ):
        self.repo = repo
        self.settings = settings or get_settings()
        self.discord = discord or DiscordClient(self.settings)
        self.prefilter = PrefilterService(repo=self.repo)
        self.gemini = GeminiClient(settings=self.settings, client=genai_client)
        self.dedup_chunk_size = max(2, dedup_chunk_size)

    # ── Stage 1: 게시글별 순수 추출 ───────────────────────────────────

    def _build_extract_contents(self, post: RawPost, now_iso: str) -> list[Any]:
        comments_block = "\n".join(f"- {c}" for c in post.comments[:15]) if post.comments else "(댓글 없음)"
        urls_block = "\n".join(f"- {u}" for u in post.action_urls[:5]) if post.action_urls else "(없음)"

        text_prompt = (
            f"현재 시각(now): {now_iso}\n"
            f"작성 시각(posted_at): {post.posted_at}\n"
            f"출처: {post.source} (좋아요 {post.like_count}, 조회 {post.view_count}, 댓글 {post.comment_count})\n"
            f"제목: {post.title}\n"
            f"본문:\n{(post.content or '')[:3000]}\n\n"
            f"외부 구매/쿠폰 링크:\n{urls_block}\n\n"
            f"댓글 (초기 + 최신):\n{comments_block}"
        )

        contents: list[Any] = [text_prompt]
        for img in post.images[:3]:
            try:
                raw_bytes = base64.b64decode(img.data_b64)
                contents.append(types.Part.from_bytes(data=raw_bytes, mime_type=img.mime_type))
            except Exception as exc:
                logger.warning("Skipping invalid encoded image for %s: %s", post.post_id, exc)
        return contents

    def _extract_post_deal(self, post: RawPost, now_iso: str) -> RefinedPostResult:
        return self.gemini.generate_structured(
            contents=self._build_extract_contents(post, now_iso),
            system_instruction=EXTRACT_SYSTEM_PROMPT,
            response_schema=RefinedPostResult,
            log_tag=f"extract:{post.post_id}",
        )

    @staticmethod
    def _finalize_expiration(result: RefinedPostResult, post: RawPost, current_dt: datetime) -> tuple[str, str]:
        expires_dt = parse_iso_kst(result.expires_at)
        if expires_dt is None:
            expires_iso = default_expires_at(post.posted_at, hours=12)
            expires_dt = parse_iso_kst(expires_iso)
        else:
            expires_iso = expires_dt.isoformat(timespec="seconds")

        status = "EXPIRED" if (expires_dt is not None and expires_dt <= current_dt) else result.status
        return status, expires_iso

    def _handle_existing_post(self, post: RawPost, existing_post: dict[str, Any], now_iso: str) -> None:
        """이미 저장된 글: LLM 재호출 없이 반응 지표만 0원 갱신."""
        self.repo.update_post_engagement(
            post_id=post.post_id,
            like_count=post.like_count,
            view_count=post.view_count,
            comment_count=post.comment_count,
            comments=post.comments,
            last_seen_at=now_iso,
        )
        if deal_id := existing_post.get("deal_id"):
            self.repo.update_deal_metrics(str(deal_id), post.like_count, post.view_count, post.comment_count)

    def _extract_or_record_post(
        self,
        post: RawPost,
        *,
        current_dt: datetime,
        now_iso: str,
        stats: dict[str, int],
    ) -> tuple[PostRecord, DealRecord] | None:
        existing_post = self.repo.get_post(post.post_id)
        if existing_post is not None:
            self._handle_existing_post(post, existing_post, now_iso)
            stats["metrics_updated"] += 1
            return None

        passed, skip_reason = self.prefilter.evaluate(post)
        if not passed:
            logger.info("Prefilter skipped %s (%s): %s", post.post_id, skip_reason, post.title[:40])
            self.repo.upsert_post(PostRecord.from_raw_post(post, now_iso=now_iso, skip_reason=skip_reason))
            stats["skipped"] += 1
            return None

        logger.info(
            "Stage 1 extract (%s): %s [%d imgs]",
            self.settings.gemini_model,
            post.post_id,
            len(post.images),
        )
        try:
            refined = self._extract_post_deal(post, now_iso)
        except Exception as exc:
            logger.exception("Stage 1 extract failed for %s: %s", post.post_id, exc)
            return None

        if not refined.is_deal:
            self.repo.upsert_post(PostRecord.from_raw_post(post, now_iso=now_iso, is_deal=False))
            stats["not_deal"] += 1
            return None

        status, expires_iso = self._finalize_expiration(refined, post, current_dt)
        action_url = refined.action_url or (post.action_urls[0] if post.action_urls else None)
        post_rec = PostRecord.from_raw_post(post, now_iso=now_iso, is_deal=True)
        deal_rec = DealRecord.from_refined_result(
            refined,
            post,
            status=status,
            expires_at=expires_iso,
            action_url=action_url,
            now_iso=now_iso,
        )
        return post_rec, deal_rec

    def _run_stage1_extract(
        self,
        posts: list[RawPost],
        current_dt: datetime,
        now_iso: str,
    ) -> tuple[list[DealRecord], dict[str, PostRecord], dict[str, int]]:
        candidates: list[DealRecord] = []
        pending_posts: dict[str, PostRecord] = {}
        stats = {"created": 0, "merged": 0, "skipped": 0, "not_deal": 0, "metrics_updated": 0}
        seen_in_batch: set[str] = set()

        for post in posts:
            if post.post_id in seen_in_batch:
                continue
            seen_in_batch.add(post.post_id)

            extracted = self._extract_or_record_post(post, current_dt=current_dt, now_iso=now_iso, stats=stats)
            if extracted is not None:
                post_rec, deal_rec = extracted
                pending_posts[post.post_id] = post_rec
                candidates.append(deal_rec)

        return candidates, pending_posts, stats

    # ── Stage 2: 배치 내부 중복 통합 (청크 상한) ─────────────────────

    def _dedup_within_batch(self, candidates: list[DealRecord]) -> list[DealRecord]:
        """이번 배치에서 뽑힌 전체 deals 후보를 청크 상한(기본 40건) 단위로 먼저 중복 통합합니다."""
        if len(candidates) < 2:
            return candidates

        consolidated: list[DealRecord] = []
        for chunk in batched(candidates, self.dedup_chunk_size):
            if len(chunk) < 2:
                consolidated.extend(chunk)
                continue

            prompt = "이번 배치에서 추출된 먹거리 할인 후보 목록:\n" + _format_candidate_chunk(chunk)
            try:
                result = self.gemini.generate_structured(
                    contents=prompt,
                    system_instruction=IN_BATCH_DEDUP_SYSTEM_PROMPT,
                    response_schema=InBatchDedupResult,
                    log_tag=f"in_batch_dedup:{len(chunk)}",
                )
            except Exception as exc:
                logger.warning("Stage 2 in-batch dedup failed; keeping candidates unmerged: %s", exc)
                consolidated.extend(chunk)
                continue

            consolidated.extend(_apply_merge_groups(chunk, result.groups))

        if len(consolidated) < len(candidates):
            logger.info("Stage 2 in-batch dedup compressed %d -> %d deal(s)", len(candidates), len(consolidated))
        return consolidated

    # ── Stage 3: 기존 DB ACTIVE 딜 대조 (청크 상한) ──────────────────

    def _match_against_db(
        self,
        candidates: list[DealRecord],
        db_active_deals: list[dict[str, Any]],
    ) -> dict[int, str]:
        """압축된 배치 후보들을 청크 상한 단위로 DB ACTIVE 딜(최대 50건)과 대조합니다."""
        if not candidates or not db_active_deals:
            return {}

        valid_db_ids = {str(d["deal_id"]) for d in db_active_deals}
        db_block = "\n".join(
            format_deal_for_dedup(f"- {d['deal_id']} |", d) for d in db_active_deals[:DB_ACTIVE_COMPARE_LIMIT]
        )
        matched_map: dict[int, str] = {}

        for chunk_idx, chunk in enumerate(batched(candidates, self.dedup_chunk_size)):
            offset = chunk_idx * self.dedup_chunk_size
            cand_block = _format_candidate_chunk(chunk)
            prompt = f"[신규 배치 후보 목록]:\n{cand_block}\n\n[기존 DB ACTIVE 딜 목록]:\n{db_block}"

            try:
                result = self.gemini.generate_structured(
                    contents=prompt,
                    system_instruction=DB_DEDUP_SYSTEM_PROMPT,
                    response_schema=DbDedupResult,
                    log_tag=f"db_dedup:{len(chunk)}x{len(db_active_deals)}",
                )
            except Exception as exc:
                logger.warning("Stage 3 DB dedup failed; treating chunk as new deals: %s", exc)
                continue

            for m in result.matches:
                if 0 <= m.candidate_index < len(chunk) and m.existing_deal_id in valid_db_ids:
                    matched_map[offset + m.candidate_index] = m.existing_deal_id

        return matched_map

    # ── Stage 3 저장 ─────────────────────────────────────────────────

    def _persist_stage3_deals(
        self,
        consolidated: list[DealRecord],
        db_matches: dict[int, str],
        stats: dict[str, int],
    ) -> tuple[list[str], dict[str, str]]:
        final_deal_ids: list[str] = []
        post_to_deal_id: dict[str, str] = {}

        for idx, cand in enumerate(consolidated):
            existing_id = db_matches.get(idx)
            if existing_id and (merged := self.repo.merge_duplicate_deal(deal_id=existing_id, incoming=cand)):
                stats["merged"] += 1
                _record_deal_link(existing_id, cand.source_post_ids, final_deal_ids, post_to_deal_id)
                logger.info(
                    "Stage 3 merged batch deal %s into existing DB deal %s (mentions=%d)",
                    cand.deal_id,
                    existing_id,
                    merged.get("mention_count", 1),
                )
                continue

            if self.repo.save_deal(cand):
                stats["created"] += 1
                _record_deal_link(cand.deal_id, cand.source_post_ids, final_deal_ids, post_to_deal_id)
                logger.info(
                    "Created deal %s | status=%s | mentions=%d | price=%s",
                    cand.deal_id,
                    cand.status,
                    cand.mention_count,
                    cand.effective_price_krw,
                )

        return final_deal_ids, post_to_deal_id

    # ── 배치 전체 오케스트레이션 ─────────────────────────────────────

    def process_batch(self, posts: list[RawPost]) -> dict[str, Any]:
        """배치 단위 3단계 파이프라인: Stage 1 순수 추출 -> Stage 2 배치 통합 -> Stage 3 DB 대조·저장."""
        if not posts:
            return {"created": 0, "merged": 0, "skipped": 0, "not_deal": 0, "metrics_updated": 0, "deal_ids": []}

        current_dt = now_kst()
        now_iso = current_dt.isoformat(timespec="seconds")

        candidates, pending_posts, stats = self._run_stage1_extract(posts, current_dt, now_iso)
        if not candidates:
            return {**stats, "deal_ids": []}

        consolidated = self._dedup_within_batch(candidates)
        in_batch_merges = len(candidates) - len(consolidated)

        db_active_deals = self.repo.get_active_deals(now_iso=now_iso, sort_by="recent", limit=DB_ACTIVE_COMPARE_LIMIT)
        db_matches = self._match_against_db(consolidated, db_active_deals)
        final_deal_ids, post_to_deal_id = self._persist_stage3_deals(consolidated, db_matches, stats)

        for pid, prec in pending_posts.items():
            self.repo.upsert_post(prec.model_copy(update={"deal_id": post_to_deal_id.get(pid)}))

        if stats["created"] > 0:
            run_threshold_briefing(self.repo, self.discord, settings=self.settings, now=current_dt)

        stats["merged"] += in_batch_merges
        return {**stats, "deal_ids": final_deal_ids}
