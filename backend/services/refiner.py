"""계층 1: 게시글별 순수 정제 파이프라인 (1차 필터 -> Stage 1 멀티모달 추출 -> PENDING/EXPIRED 저장)."""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Any

from backend.db.repository import HotdealRepository
from backend.services.formatting import default_expires_at, parse_iso_kst
from backend.services.gemini_client import GeminiClient
from backend.services.prefilter import PrefilterService
from shared.config import Settings, get_settings, now_kst
from shared.schemas import (
    DealRecord,
    DealStatus,
    PostRecord,
    RawPost,
    RefinedPostResult,
)

logger = logging.getLogger(__name__)

EXTRACT_SYSTEM_PROMPT = """너는 한국 외식·배달·카페·편의점 할인 정보만
정밀하게 선별하는 데이터 정제 전문가야.
게시글의 제목, 본문, 댓글(초기+최신), 외부 링크, 첨부 이미지(결제 캡처·쿠폰 배너),
작성 시각(posted_at), 현재 시각(now)을 종합 분석해 JSON으로 추출해.

필수 규칙:
1. 포함 대상(is_deal=true):
   - 다른 사람이 따라 참여·발급·구매할 수 있는 구체적 신규 할인 행사·쿠폰 안내글이어야 해.
   - 대상 카테고리: 외식(치킨, 피자, 버거, 패스트푸드, 프랜차이즈 음식점),
     배달앱(배민, 요기요, 쿠팡이츠, 땡겨요),
     카페·디저트·베이커리(스타벅스, 메가커피, 컴포즈, 이디야, 투썸, 배스킨라빈스, 던킨, 파리바게뜨, 설빙 등),
     편의점(GS25, CU, 세븐일레븐, 이마트24)의 할인·쿠폰·특가·픽업·교환권 정보.
   - 네이버쇼핑·SSG·카카오톡 선물하기·OK캐시백 등 온라인에서 판매하더라도 위 외식·카페·편의점 브랜드의
     기프티콘·모바일 금액권 할인은 is_deal=true로 포함해.
2. 제외 대상(반드시 is_deal=false):
   - 온라인 마켓 택배 장보기·신선식품·식자재·냉동/간편식·가공식품·음료/생수/과자/라면 박스·건강식품
     (예: 쿠팡·네이버쇼핑·지마켓·오늘의집·톡딜의 사과, 양파, 고기, 미트볼, 곱창, 햇반, 콤부차, 그릭요거트,
     생수, 과자 등).
   - 대형마트(이마트·이마트몰·홈플러스·롯데마트·코스트코·트레이더스)의 장보기·픽업·할인.
   - 고향사랑기부 답례품, 캐릭터/애니메이션 굿즈, 비먹거리(화장품/의류/전자제품/생필품/영화/여행/통신/금융/
     룰렛/퀴즈/앱테크), 바이럴·광고·홍보성 글, 단순 음식 레시피/치밥 꿀팁.
   - 개인 결제창·영수증·주문서·쿠폰함 스크린샷이 첨부되어 있더라도, 이미 받은 선착순 쿠폰·개인 지점할인·
     카드할인을 조합해 본인이 얼마에 주문했다/시킬까 하는 인증·구매 후기·메뉴 고민·자랑·한탄·질문·잡담글은
     구체적 할인 금액이나 낮은 결제 가격이 찍혀 있어도 반드시 is_deal=false로 처리해.
     (예: "황올 9500원 컷", "16000원 할인 드가자잇", "속안심반반 4천원 시키냐?", "쏘이뿜 10900원은 못참겠네",
     "우승!!", "3일연속 성공", "ㅅㅅㅅ", "야이 시발 알려준다매", "이거 쓸 새끼잇냐??", "베라는 쓰기 애매하노",
     본문이 "ㅋㅋ"·"야미"·"쿠팡이 미래다" 등 1줄 감상, "~먹는다", "~묵는다", "~개꿀", "~시켜먹음", "~완",
     "~되나요?", "~어디서 받나요?", "~먹으면되냐?", "~먹을만한가", "~괜찮은가", "~버그임?", "~매출 어느정도?")
     댓글에 답이 있더라도 신규 할인 행사 안내가 아니면 is_deal=false로 처리해.
3. 게시글 1건당 대표 딜 1건으로 추출해. 여러 브랜드 딜이 정리된 모음글은 개별 항목으로 쪼개지 말고
   1건의 대표 딜로 요약하되, 주요 브랜드명과 핵심 혜택을 brand_product와 summary_ko에 빠짐없이 포함해.
4. 환각(Hallucination) 금지 및 금액 구분:
   - 본문·이미지에 없는 가격(effective_price_krw), 플랫폼, 브랜드, 링크, 카테고리는 절대 추측하지 말고 null로 남겨.
   - 특히 출처가 dc_chicken(치킨갤)이라는 이유만으로 본문에 없는 '치킨·배달·기프티콘' 키워드를 절대 지어내지 말고,
     외식·배달·카페·편의점 대상임이 확인되지 않는 범용 쇼핑 쿠폰은 is_deal=false로 처리해.
   - 최종 결제 금액(effective_price_krw, 예: "9500원 컷", "4천원에 시킨다")과 할인 금액(예: "16,000원 할인")을
     절대 거꾸로 혼동하지 마.
   - action_url은 제공된 외부 링크 중 실제 쿠폰/구매 URL만 선택해.
5. 보수적 만료 판별:
   - 제목·본문·최신 댓글에 종료/품절/마감/끝남/놓쳤/털림/막힘/소진 언급이 있으면 status="EXPIRED".
   - 명시된 종료 시각이 현재 시각(now)보다 이전이면 반드시 status="EXPIRED".
   - 기한 미명시 선착순/당일 딜은 보수적으로 posted_at + 12시간을 expires_at(+09:00)으로 설정해.
6. deal_type은 '확정할인' | '선착순' | '타겟/계정별' | '추첨/랜덤' 중 가장 적절한 것을 골라.
7. 댓글에 나온 실전 팁(미참여 매장 주의, T멤버십 중복, 가격 변동 등)은 conditions에 반영해.
8. summary_ko는 한눈에 이해되는 한국어 한 줄 요약(40~80자)으로 작성해.
"""


def build_extract_prompt(post: RawPost, now_iso: str) -> str:
    """Stage 1 정제용 텍스트 프롬프트를 생성합니다 (프로덕션·테스트 CLI 공용)."""
    comments_block = "\n".join(f"- {c}" for c in post.comments[:15]) if post.comments else "(댓글 없음)"
    urls_block = "\n".join(f"- {u}" for u in post.action_urls[:5]) if post.action_urls else "(없음)"

    return (
        f"현재 시각(now): {now_iso}\n"
        f"작성 시각(posted_at): {post.posted_at}\n"
        f"출처: {post.source} (좋아요 {post.like_count}, 조회 {post.view_count}, 댓글 {post.comment_count})\n"
        f"제목: {post.title}\n"
        f"본문:\n{(post.content or '')[:3000]}\n\n"
        f"외부 구매/쿠폰 링크:\n{urls_block}\n\n"
        f"댓글 (초기 + 최신):\n{comments_block}"
    )


class DealRefinerService:
    """WorkerFunction 전용 순수 추출 서비스 (중복 통합·브리핑은 별도 Lambda 계층으로 분리)."""

    def __init__(
        self,
        repo: HotdealRepository,
        settings: Settings | None = None,
        genai_client: Any | None = None,
    ):
        self.repo = repo
        self.settings = settings or get_settings()
        self.prefilter = PrefilterService(repo=self.repo)
        self.gemini = GeminiClient(settings=self.settings, client=genai_client)

    def _extract_post_deal(self, post: RawPost, now_iso: str) -> RefinedPostResult:
        return self.gemini.generate_structured(
            prompt=build_extract_prompt(post, now_iso),
            images=post.images,
            system_instruction=EXTRACT_SYSTEM_PROMPT,
            response_schema=RefinedPostResult,
            thinking_level="minimal",
        )

    @staticmethod
    def _finalize_expiration(result: RefinedPostResult, post: RawPost, current_dt: datetime) -> tuple[DealStatus, str]:
        expires_dt = parse_iso_kst(result.expires_at)
        if expires_dt is None:
            expires_iso = default_expires_at(post.posted_at, hours=12)
            expires_dt = parse_iso_kst(expires_iso)
        else:
            expires_iso = expires_dt.isoformat(timespec="seconds")

        resolved: DealStatus = "EXPIRED" if (expires_dt is not None and expires_dt <= current_dt) else result.status
        return resolved, expires_iso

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
        current_dt: datetime,
        now_iso: str,
        stats: dict[str, int],
        created_deal_ids: list[str],
    ) -> None:
        existing_post = self.repo.get_post(post.post_id)
        if existing_post is not None:
            self._handle_existing_post(post, existing_post, now_iso)
            stats["metrics_updated"] += 1
            return

        passed, skip_reason = self.prefilter.evaluate(post)
        if not passed:
            logger.info("Prefilter skipped %s (%s): %s", post.post_id, skip_reason, post.title[:40])
            self.repo.upsert_post(PostRecord.from_raw_post(post, now_iso=now_iso, skip_reason=skip_reason))
            stats["skipped"] += 1
            return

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
            return

        if not refined.is_deal:
            self.repo.upsert_post(PostRecord.from_raw_post(post, now_iso=now_iso, is_deal=False))
            stats["not_deal"] += 1
            return

        resolved_status, expires_iso = self._finalize_expiration(refined, post, current_dt)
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
        """배치 내 신규 글을 순수 추출해 유효 딜은 PENDING, 만료 딜은 EXPIRED로 저장합니다."""
        stats = {"created": 0, "pending": 0, "expired": 0, "skipped": 0, "not_deal": 0, "metrics_updated": 0}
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
