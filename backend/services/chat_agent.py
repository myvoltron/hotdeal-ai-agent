"""Track 3: 디스코드 슬래시 명령어 봇 서비스 (Structured Output deal_id 선별 + 코드 카드 렌더링)."""

from __future__ import annotations

import logging
from typing import Any

from backend.db.repository import HotdealRepository
from backend.services.briefing import run_briefing
from backend.services.discord_client import DiscordClient
from backend.services.formatting import format_deals_for_tool, format_qa_response
from backend.services.llm_client import LlmClient
from shared.config import Settings, get_settings, now_kst
from shared.schemas import ChatDealSelection

logger = logging.getLogger(__name__)

QA_MAX_RESULTS = 8

HELP_MESSAGE = (
    "**먹거리 핫딜 비서**\n\n"
    "명령어\n"
    "/ask <질문> - 현재/과거 할인 정보 질문하기\n"
    "/brief - 즉시 브리핑 받기\n"
    "/help - 사용법 보기\n\n"
    "질문 예시\n"
    "- /ask 오늘 쓸 수 있는 카페 할인 있어?\n"
    "- /ask 최근에 뿌링클 얼마까지 떨어졌었어?"
)

QA_ACTIVE_SYSTEM_PROMPT = """너는 먹거리 할인 정보 전담 AI 비서야.
제공된 [현재 진행 중인 할인 목록]만 보고 사용자의 질문에 해당하는 deal_id들을 JSON으로 선별해.

필수 규칙:
1. 목록에 없는 상품·가격·deal_id는 절대 지어내지 마. deal_ids에는 제공된 목록의 deal_id 문자열만 정확히 넣어.
2. 사용자가 "지금 / 오늘 쓸 수 있는 / 현재 진행 중인 / 추천" 할인을 물으면:
   - past_search_keyword는 null로 두고, 질문과 직접 관련된 deal_id를 관련도/인기순으로 최대 8개 골라.
   - intro에는 담백한 한 줄 안내만 작성해 (예: "현재 진행 중인 카페 할인입니다.").
   - 목록에 해당하는 딜이 없으면 deal_ids=[], intro="현재 조건에 맞는 할인 정보가 없습니다."로 반환해.
3. 사용자가 "예전에 얼마였어 / 역대 최저가 / 최근에 얼마까지 떨어졌어"처럼 종료된 과거 이력까지 필요한 질문을 하면:
   - past_search_keyword에 핵심 브랜드나 메뉴명 1개만 넣어 (예: "뿌링클", "메가커피", "BBQ").
4. 이모지는 절대 사용하지 마. 링크나 딜 목록 텍스트는 시스템이 deal_ids로 자동 생성하니 intro에 쓰지 마.
"""

QA_PAST_SYSTEM_PROMPT = """너는 먹거리 할인 이력 분석 AI 비서야.
제공된 [과거 포함 할인 이력 목록]만 보고 사용자의 질문에 답하는 한 줄 요약(intro)과 근거 deal_ids를 JSON으로 반환해.

필수 규칙:
1. 목록에 없는 가격이나 deal_id는 절대 추측하지 마.
2. intro에는 최저가·최근 시세 등 핵심 답변만 이모지 없이 한 줄로 요약해.
3. deal_ids에는 답변의 근거가 되는 deal_id를 최신/저가순으로 최대 8개 담아 (목록의 deal_id만 그대로 사용).
4. past_search_keyword는 항상 null로 반환해.
"""


class HotdealChatService:
    """디스코드 슬래시 명령어 봇 서비스 (/ask, /brief, /help)."""

    def __init__(
        self,
        repo: HotdealRepository,
        settings: Settings | None = None,
        genai_client: Any = None,
        llm_client: LlmClient | None = None,
    ):
        self.repo = repo
        self.settings = settings or get_settings()
        self.llm = llm_client or LlmClient(settings=self.settings, genai_client=genai_client)

    def handle_help(self) -> str:
        return HELP_MESSAGE

    def handle_brief(self, discord: DiscordClient) -> str:
        """수동 브리핑 트리거 (/brief) — 채널 Webhook으로 발송 후 결과 요약을 반환합니다."""
        result = run_briefing(self.repo, discord, settings=self.settings)
        return f"브리핑 완료: 만료정리 {result['expired']}건, 신규브리핑 {result['briefed_deals']}건"

    @staticmethod
    def _pick_deals(deal_ids: list[str], deals_by_id: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
        picked: list[dict[str, Any]] = []
        seen: set[str] = set()
        for raw_id in deal_ids:
            did = str(raw_id or "").strip()
            if did and did not in seen and did in deals_by_id:
                seen.add(did)
                picked.append(deals_by_id[did])
                if len(picked) >= QA_MAX_RESULTS:
                    break
        return picked

    def _select_deals(
        self,
        question: str,
        deals: list[dict[str, Any]],
        *,
        now_iso: str,
        system_prompt: str,
        list_header: str,
        include_status: bool,
        log_tag: str,
    ) -> ChatDealSelection:
        return self.llm.generate_structured(
            prompt=(
                f"현재 시각: {now_iso}\n"
                f"사용자 질문: {question}\n\n"
                f"{list_header}\n{format_deals_for_tool(deals, include_status=include_status)}"
            ),
            system_instruction=system_prompt,
            response_schema=ChatDealSelection,
            log_tag=log_tag,
            gemini_model=self.settings.gemini_chat_model,
        )

    def handle_question(self, question: str) -> str:
        current = now_kst()
        now_iso = current.isoformat(timespec="seconds")

        active_deals = self.repo.get_active_deals(now_iso=now_iso, sort_by="popular", limit=50)
        active_by_id = {str(d["deal_id"]): d for d in active_deals}

        selection = self._select_deals(
            question,
            active_deals,
            now_iso=now_iso,
            system_prompt=QA_ACTIVE_SYSTEM_PROMPT,
            list_header="[현재 진행 중인 할인 목록]",
            include_status=False,
            log_tag="qa:active",
        )

        past_kw = (selection.past_search_keyword or "").strip()
        if past_kw:
            past_deals = self.repo.search_past_deals(keyword=past_kw, limit=15)
            if not past_deals:
                return f"'{past_kw}' 관련 과거 할인 이력이 없습니다."

            past_by_id = {str(d["deal_id"]): d for d in past_deals}
            past_selection = self._select_deals(
                question,
                past_deals,
                now_iso=now_iso,
                system_prompt=QA_PAST_SYSTEM_PROMPT,
                list_header=f"[과거 포함 할인 이력 목록 (검색어: {past_kw})]",
                include_status=True,
                log_tag=f"qa:past:{past_kw}",
            )
            picked_past = self._pick_deals(past_selection.deal_ids, past_by_id)
            return format_qa_response(past_selection.intro, picked_past, now=current, include_status=True)

        picked_active = self._pick_deals(selection.deal_ids, active_by_id)
        return format_qa_response(selection.intro, picked_active, now=current, include_status=False)
