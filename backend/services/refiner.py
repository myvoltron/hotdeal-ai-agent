"""계층 1: 게시글별 3단계 정제 파이프라인 (Prefilter -> Decisions 게이트 -> 멀티모달 추출 -> PENDING/EXPIRED)."""

from __future__ import annotations

import logging
from typing import Any

from backend.db.repository import HotdealRepository
from backend.services.decision_gate import DecisionGateService
from backend.services.extractor import (
    EXTRACT_SYSTEM_PROMPT,
    DealExtractorService,
    build_extract_prompt,
)
from backend.services.gemini_client import GeminiClient
from backend.services.prefilter import PrefilterService
from shared.config import Settings, get_settings, now_kst
from shared.schemas import DealRecord, DealStatus, PostRecord, RawPost

logger = logging.getLogger(__name__)

__all__ = ["DealRefinerService", "EXTRACT_SYSTEM_PROMPT", "build_extract_prompt"]


class DealRefinerService:
    """WorkerFunction 전용 3단계 정제 오케스트레이터 (중복 통합·브리핑은 별도 Lambda 계층으로 분리)."""

    def __init__(
        self,
        repo: HotdealRepository,
        settings: Settings | None = None,
        genai_client: Any | None = None,
        *,
        prefilter: PrefilterService | None = None,
        decision_gate: DecisionGateService | None = None,
        extractor: DealExtractorService | None = None,
    ):
        self.repo = repo
        self.settings = settings or get_settings()
        self.gemini = GeminiClient(settings=self.settings, client=genai_client)
        self.prefilter = prefilter or PrefilterService(repo=self.repo)
        self.decision_gate = decision_gate or DecisionGateService(gemini=self.gemini)
        self.extractor = extractor or DealExtractorService(gemini=self.gemini)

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

    def _process_single_post(
        self,
        post: RawPost,
        *,
        current_dt: Any,
        now_iso: str,
        stats: dict[str, int],
        created_deal_ids: list[str],
    ) -> None:
        existing_post = self.repo.get_post(post.post_id)
        if existing_post is not None:
            self._handle_existing_post(post, existing_post, now_iso)
            stats["metrics_updated"] += 1
            return

        # 1) 규칙 필터 (0원)
        passed, skip_reason = self.prefilter.evaluate(post)
        if not passed:
            logger.info("Prefilter skipped %s (%s): %s", post.post_id, skip_reason, post.title[:40])
            self.repo.upsert_post(PostRecord.from_raw_post(post, now_iso=now_iso, skip_reason=skip_reason))
            stats["skipped"] += 1
            return

        # 2) Decisions 게이트
        try:
            gate = self.decision_gate.evaluate(post, now_iso)
        except Exception as exc:
            logger.exception("Decision gate failed for %s: %s", post.post_id, exc)
            return

        if not gate.passed:
            logger.info(
                "Decision gate blocked %s (%s): %s",
                post.post_id,
                ", ".join(gate.reasons),
                post.title[:40],
            )
            # API 호출 후 탈락이므로 skip_reason은 None으로 유지 (list_llm_rejected_posts 호환)
            self.repo.upsert_post(PostRecord.from_raw_post(post, now_iso=now_iso, is_deal=False))
            stats["gate_blocked"] += 1
            return

        # 3) 멀티모달 추출
        logger.info(
            "Extractor (%s): %s [%d imgs] (%s)",
            self.settings.gemini_model,
            post.post_id,
            len(post.images),
            gate.format_summary(),
        )
        try:
            refined = self.extractor.extract(post, now_iso)
        except Exception as exc:
            logger.exception("Deal extraction failed for %s: %s", post.post_id, exc)
            return

        if not refined.is_deal:
            self.repo.upsert_post(PostRecord.from_raw_post(post, now_iso=now_iso, is_deal=False))
            stats["not_deal"] += 1
            return

        resolved_status, expires_iso = self.extractor.finalize_expiration(refined, post, current_dt)
        stored_status: DealStatus = "EXPIRED" if resolved_status == "EXPIRED" else "PENDING"
        action_url = refined.action_url or (post.action_urls[0] if post.action_urls else None)
        deal_rec = DealRecord.from_refined_result(
            refined,
            post,
            status=stored_status,
            expires_at=expires_iso,
            action_url=action_url,
            now_iso=now_iso,
        )
        self.repo.upsert_post(
            PostRecord.from_raw_post(post, now_iso=now_iso, is_deal=True, deal_id=deal_rec.deal_id)
        )
        saved = self.repo.save_deal(deal_rec)
        if saved:
            stats["created"] += 1
            if stored_status == "EXPIRED":
                stats["expired"] += 1
            else:
                stats["pending"] += 1
            created_deal_ids.append(deal_rec.deal_id)
            logger.info(
                "Extracted deal %s | status=%s | price=%s",
                deal_rec.deal_id,
                stored_status,
                deal_rec.effective_price_krw,
            )

    def process_batch(self, posts: list[RawPost]) -> dict[str, Any]:
        """배치 내 신규 글을 3단계로 정제해 유효 딜은 PENDING, 만료 딜은 EXPIRED로 저장합니다."""
        stats = {
            "created": 0,
            "pending": 0,
            "expired": 0,
            "skipped": 0,
            "gate_blocked": 0,
            "not_deal": 0,
            "metrics_updated": 0,
        }
        if not posts:
            return {**stats, "deal_ids": []}

        current_dt = now_kst()
        now_iso = current_dt.isoformat(timespec="seconds")
        created_deal_ids: list[str] = []
        seen_in_batch: set[str] = set()

        for post in posts:
            if post.post_id in seen_in_batch:
                continue
            seen_in_batch.add(post.post_id)
            self._process_single_post(
                post,
                current_dt=current_dt,
                now_iso=now_iso,
                stats=stats,
                created_deal_ids=created_deal_ids,
            )

        return {**stats, "deal_ids": created_deal_ids}
