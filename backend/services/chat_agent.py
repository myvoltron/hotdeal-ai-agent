"""Track 3: 개인용 대화형 텔레그램 봇 서비스 (이모지 없음, HTML 형식, Gemini Tool Calling).

주의: Python 3.14 + google-genai 자동 Tool Calling 호환을 위해
`from __future__ import annotations`를 사용하지 않으며 도구 함수 인자는 순수 `str` 타입을 유지합니다.
"""

import logging
from typing import Any

from backend.db.repository import HotdealRepository
from backend.services.briefing import run_briefing
from backend.services.formatting import format_deals_for_tool
from backend.services.gemini_client import GeminiClient
from backend.services.telegram_client import TelegramClient
from shared.config import Settings, get_settings, now_kst

logger = logging.getLogger(__name__)

CHAT_AGENT_SYSTEM_PROMPT = """너는 먹거리 할인 정보 전담 AI 비서야.
사용자의 질문에 답할 때 절대 추측하지 말고 반드시 제공된 도구를 먼저 호출해 DynamoDB 데이터를 조회한 뒤 한국어로 답변해.

도구 선택 규칙:
1. "지금 / 오늘 쓸 수 있는 / 현재 진행 중인 / 추천" 할인 질문 -> 반드시 get_active_deals 호출.
   - 전체 추천이나 막연한 질문이면 category="", keyword="" 로 호출해 전체 유효 딜을 확인해.
   - 특정 음식/브랜드 질문이면 keyword에 핵심어(예: "치킨", "BHC", "커피", "배민")를 넣어 호출해.
2. "예전에 얼마였어 / 역대 최저가 / 최근에 얼마까지 떨어졌어" 같은 과거 이력 질문 -> 반드시 search_past_deals 호출.

출력 형식 규칙 (반드시 준수):
- 이모지는 절대 사용하지 마.
- 마크다운(**, *, [](...)) 대신 텔레그램 HTML 태그만 사용해
  (<b>굵게</b>, <a href="URL">바로가기</a>, <a href="URL">원문</a>).
- 담백하고 간결하게 핵심 3~6개만 추려 항목당 최대 2줄로 답해:
  1. <b>[플랫폼] 상품명 · 가격</b>
     마감시각 · 경과시간 · <a href="바로가기URL">바로가기</a> · <a href="원문URL">원문</a>
- 없는 가격이나 종료 시각을 지어내지 마.
- 도구를 호출했는데도 정말 결과가 없을 때만 '현재 조건에 맞는 할인 정보가 없습니다.'라고 담백하게 답해.
"""

_CATEGORY_ALIASES: dict[str, str] = {
    "치킨": "치킨/피자",
    "피자": "치킨/피자",
    "버거": "치킨/피자",
    "카페": "카페/음료",
    "커피": "카페/음료",
    "음료": "카페/음료",
    "디저트": "카페/음료",
    "배달": "배달쿠폰",
    "배민": "배달쿠폰",
    "요기요": "배달쿠폰",
    "쿠폰": "배달쿠폰",
    "편의점": "편의점",
    "식품": "가공식품",
    "마트": "가공식품",
    "외식": "외식/프랜차이즈",
}

_KEYWORD_SYNONYMS: dict[str, tuple[str, ...]] = {
    "배민": ("배민", "배달의민족"),
    "배달의민족": ("배달의민족", "배민"),
    "배라": ("배라", "배스킨라빈스", "배스킨"),
    "배스킨라빈스": ("배스킨라빈스", "배라", "배스킨"),
    "네페": ("네페", "네이버페이"),
    "네이버페이": ("네이버페이", "네페"),
    "카페": ("카페", "커피", "아메리카노", "라떼"),
    "커피": ("커피", "카페", "아메리카노", "라떼"),
}

_EMPTY_FILTER_TOKENS = frozenset({"none", "null", "all", "전체"})


def _normalize_filter(raw: str) -> str | None:
    cleaned = (raw or "").strip()
    if not cleaned or cleaned.lower() in _EMPTY_FILTER_TOKENS:
        return None
    return cleaned


def _normalize_category(raw: str) -> str | None:
    cleaned = _normalize_filter(raw)
    return _CATEGORY_ALIASES.get(cleaned, cleaned) if cleaned else None


def _dedup_deals(batches: list[list[dict[str, Any]]], limit: int = 15) -> list[dict[str, Any]]:
    seen: set[str] = set()
    results: list[dict[str, Any]] = []
    for batch in batches:
        for d in batch:
            did = d["deal_id"]
            if did not in seen:
                seen.add(did)
                results.append(d)
                if len(results) >= limit:
                    return results
    return results


class HotdealChatService:
    """로컬 Polling과 추후 AWS Webhook Lambda 모두에서 공유하는 챗봇 핵심 로직."""

    def __init__(
        self,
        repo: HotdealRepository,
        settings: Settings | None = None,
        genai_client: Any = None,
    ):
        self.repo = repo
        self.settings = settings or get_settings()
        self.gemini = GeminiClient(settings=self.settings, client=genai_client)

    def handle_start(self) -> str:
        return (
            "<b>먹거리 핫딜 비서</b>\n\n"
            "명령어\n"
            "/brief - 즉시 브리핑 받기\n\n"
            "질문 예시\n"
            "- 오늘 쓸 수 있는 카페 할인 있어?\n"
            "- 최근에 뿌링클 얼마까지 떨어졌었어?"
        )

    def handle_brief(self, chat_id: int, telegram: TelegramClient) -> str:
        """수동 브리핑 트리거 (/brief) — 로컬 Polling 및 AWS Webhook 공용."""
        result = run_briefing(self.repo, telegram, settings=self.settings, chat_id=chat_id)
        return f"브리핑 완료: 만료정리 {result['expired']}건, 신규브리핑 {result['briefed_deals']}건"

    def _query_active_with_fallback(self, category: str | None, keyword: str | None) -> list[dict[str, Any]]:
        keywords = _KEYWORD_SYNONYMS.get(keyword, (keyword,)) if keyword else (None,)
        results = _dedup_deals(
            [self.repo.get_active_deals(category=category, keyword=kw, sort_by="popular", limit=15) for kw in keywords]
        )
        if results:
            return results

        if category and keyword:
            fallback = _dedup_deals(
                [self.repo.get_active_deals(category=None, keyword=kw, sort_by="popular", limit=15) for kw in keywords]
            )
            if fallback:
                return fallback
            return self.repo.get_active_deals(category=category, keyword=None, sort_by="popular", limit=15)

        return []

    def handle_question(self, question: str) -> str:
        query_active = self._query_active_with_fallback
        repo = self.repo

        def get_active_deals(category: str = "", keyword: str = "") -> str:
            """현재 유효한(ACTIVE & 마감 전) 먹거리 할인 정보를 조회합니다.

            Args:
                category: 카테고리 필터 (치킨/피자, 카페/음료, 배달쿠폰, 편의점, 가공식품, 외식/프랜차이즈, 기타)
                keyword: 브랜드/상품/플랫폼 검색 키워드 (예: 치킨, 커피, 배민, 뿌링클). 전체 조회는 빈 문자열.
            """
            deals = query_active(_normalize_category(category), _normalize_filter(keyword))
            return format_deals_for_tool(deals, include_status=False)

        def search_past_deals(keyword: str) -> str:
            """과거 종료(EXPIRED) 이력까지 포함해 특정 키워드의 할인/최저가 이력을 조회합니다.

            Args:
                keyword: 검색할 브랜드, 메뉴, 상품명 (예: 뿌링클, 메가커피, BBQ)
            """
            kw = _normalize_filter(keyword) or ""
            synonyms = _KEYWORD_SYNONYMS.get(kw, (kw,))
            deals = _dedup_deals([repo.search_past_deals(keyword=term, limit=15) for term in synonyms])
            return format_deals_for_tool(deals, include_status=True)

        reply = self.gemini.generate_with_tools(
            contents=f"현재 시각: {now_kst().isoformat(timespec='seconds')}\n사용자 질문: {question}",
            system_instruction=CHAT_AGENT_SYSTEM_PROMPT,
            tools=[get_active_deals, search_past_deals],
            temperature=0.2,
        )
        return reply or "답변을 생성하지 못했습니다."
