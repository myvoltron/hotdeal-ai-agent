"""Worker Decisions 게이트: Gemini Decisions API 기반 멀티모달 사전 필터."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from backend.services.extractor import build_extract_prompt
from backend.services.gemini_client import GeminiClient
from shared.schemas import RawPost

# FN(진짜 딜 누락) 방지 여유를 둔 기본 임계치
DEFAULT_DEAL_THRESHOLD = 0.40
DEFAULT_CATEGORY_THRESHOLD = 0.40
DEFAULT_REVIEW_MAX = 0.60

GATE_QUESTIONS: dict[str, dict[str, Any]] = {
    "is_actionable_deal": {
        "type": "noul",
        "instructions": (
            "다른 사람이 따라 참여·발급·구매할 수 있는 구체적인 신규 할인 행사·쿠폰·특가·기프티콘 안내글인가?"
        ),
        "criteria": {
            "true_description": "누구나(또는 대상자가) 참여·발급·구매 가능한 구체적인 할인 행사·쿠폰·특가 안내글",
            "false_description": "할인 안내가 아닌 잡담·질문·후기·인증·자랑·한탄·홍보성 바이럴·단순 레시피",
        },
    },
    "is_target_category": {
        "type": "noul",
        "instructions": (
            "대상이 외식(치킨·피자·버거·프랜차이즈 음식점), 배달앱(배민·요기요·쿠팡이츠·땡겨요), "
            "카페·디저트·베이커리, 편의점(GS25·CU·세븐일레븐·이마트24)의 할인·기프티콘인가? "
            "모음글이나 첨부 이미지 안에 해당 브랜드 할인·쿠폰이 1개 이상 포함되어 있어도 해당한다."
        ),
        "criteria": {
            "true_description": (
                "외식·배달앱·카페·디저트·편의점 할인 또는 해당 브랜드 기프티콘·모바일 금액권"
                "(모음글·이미지 내 1개 이상 포함 시 해당)"
            ),
            "false_description": (
                "온라인 택배 장보기·신선식품·가공식품·음료/과자 박스, "
                "대형마트(이마트·홈플러스·롯데마트·코스트코·트레이더스), "
                "고향사랑기부, 굿즈, 금융·카드·퀴즈·앱테크, 비먹거리, 대상 불명 범용 쿠폰"
            ),
        },
    },
    "is_personal_chatter_or_review": {
        "type": "noul",
        "instructions": (
            "개인 결제창·영수증·주문서·쿠폰함 캡처 유무와 무관하게, 본인이 얼마에 주문했다/먹었다/시킬까 하는 "
            "개인 결제 인증·구매 후기·메뉴 고민·자랑·한탄·질문·잡담글인가?"
        ),
        "criteria": {
            "true_description": "개인 주문 인증, 구매 후기, 메뉴 고민, 성공 자랑, 하소연, 질문글, 1줄 감상 잡담",
            "false_description": "다른 사람에게 할인 행사·쿠폰 정보 자체를 공유하는 안내글",
        },
    },
}


@dataclass(frozen=True)
class DecisionGateResult:
    """Decisions API 3개 축 확률 및 통과 여부."""

    passed: bool
    p_deal: float
    p_category: float
    p_review: float
    reasons: tuple[str, ...] = ()

    def format_summary(self) -> str:
        return f"deal={self.p_deal:.2f}, cat={self.p_category:.2f}, rev={self.p_review:.2f}"


class DecisionGateService:
    """명백한 비딜·비대상·개인 잡담 글을 초저가 Decisions API로 사전 차단합니다."""

    def __init__(
        self,
        gemini: GeminiClient,
        *,
        deal_threshold: float = DEFAULT_DEAL_THRESHOLD,
        category_threshold: float = DEFAULT_CATEGORY_THRESHOLD,
        review_max: float = DEFAULT_REVIEW_MAX,
    ):
        self.gemini = gemini
        self.deal_threshold = deal_threshold
        self.category_threshold = category_threshold
        self.review_max = review_max

    def evaluate(self, post: RawPost, now_iso: str) -> DecisionGateResult:
        probs = self.gemini.evaluate_decisions(
            prompt=build_extract_prompt(post, now_iso),
            questions=GATE_QUESTIONS,
            images=post.images,
        )
        p_deal = probs["is_actionable_deal"]
        p_cat = probs["is_target_category"]
        p_review = probs["is_personal_chatter_or_review"]

        reasons: list[str] = []
        if p_deal < self.deal_threshold:
            reasons.append(f"deal={p_deal:.2f}<{self.deal_threshold:.2f}")
        if p_cat < self.category_threshold:
            reasons.append(f"cat={p_cat:.2f}<{self.category_threshold:.2f}")
        if p_review >= self.review_max:
            reasons.append(f"rev={p_review:.2f}>={self.review_max:.2f}")

        return DecisionGateResult(
            passed=(not reasons),
            p_deal=p_deal,
            p_category=p_cat,
            p_review=p_review,
            reasons=tuple(reasons),
        )
