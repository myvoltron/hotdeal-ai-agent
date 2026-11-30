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
1. "지금 / 오늘 쓸 수 있는 / 현재 진행 중인 / 추천" 할인 질문
   -> 반드시 get_active_deals 호출해 전체 유효 딜을 확인한 뒤 질문과 관련된 항목만 골라 답해.
2. "예전에 얼마였어 / 역대 최저가 / 최근에 얼마까지 떨어졌어" 같은 과거 이력 질문
   -> 반드시 search_past_deals 호출.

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


class HotdealChatService:
    """개인용 대화형 텔레그램 봇 서비스 (권한 검증 · 명령 라우팅 · Gemini Tool Calling)."""

    def __init__(
        self,
        repo: HotdealRepository,
        settings: Settings | None = None,
        genai_client: Any = None,
    ):
        self.repo = repo
        self.settings = settings or get_settings()
        self.gemini = GeminiClient(settings=self.settings, client=genai_client)

    def dispatch_message(self, chat_id: int, text: str, telegram: TelegramClient) -> str:
        """chat_id 허용 검증 후 /start, /brief, 자연어 질문을 처리해 회신합니다."""
        cleaned = (text or "").strip()
        if not cleaned:
            return "ignored"

        if self.settings.telegram_chat_id is not None and chat_id != self.settings.telegram_chat_id:
            logger.warning("Ignoring Telegram message from unauthorized chat_id=%s", chat_id)
            return "unauthorized_chat"

        command = cleaned.split()[0].split("@")[0].lower() if cleaned.startswith("/") else ""
        if command and command not in ("/start", "/brief"):
            return "unknown_command"

        try:
            if command == "/start":
                reply = self.handle_start()
            elif command == "/brief":
                reply = self.handle_brief(chat_id, telegram)
            else:
                reply = self.handle_question(cleaned)
            telegram.send_message(chat_id, reply)
            return "replied"
        except Exception as exc:
            logger.exception("Chat dispatch error (chat_id=%s): %s", chat_id, exc)
            telegram.send_message(chat_id, "처리 중 오류가 발생했습니다. 잠시 후 다시 시도해 주세요.")
            return "error"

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

    def handle_question(self, question: str) -> str:
        repo = self.repo

        def get_active_deals() -> str:
            """현재 유효한(ACTIVE & 마감 전) 먹거리 할인 정보 전체를 조회합니다."""
            deals = repo.get_active_deals(sort_by="popular", limit=50)
            return format_deals_for_tool(deals, include_status=False)

        def search_past_deals(keyword: str) -> str:
            """과거 종료(EXPIRED) 이력까지 포함해 특정 키워드의 할인/최저가 이력을 조회합니다.

            Args:
                keyword: 검색할 브랜드, 메뉴, 상품명 (예: 뿌링클, 메가커피, BBQ)
            """
            deals = repo.search_past_deals(keyword=keyword.strip(), limit=15)
            return format_deals_for_tool(deals, include_status=True)

        reply = self.gemini.generate_with_tools(
            contents=f"현재 시각: {now_kst().isoformat(timespec='seconds')}\n사용자 질문: {question}",
            system_instruction=CHAT_AGENT_SYSTEM_PROMPT,
            tools=[get_active_deals, search_past_deals],
            temperature=0.2,
        )
        return reply or "답변을 생성하지 못했습니다."
