"""
bot/telegram.py - 텔레그램 핫딜 비서 봇

3가지 핵심 기능:
  A. 키워드 등록 + 실시간 알림 (Push)
  B. 2시간 단위 정기 브리핑 리포트
  C. 에이전트 Q&A (Pull)

Usage:
    # 단독 실행
    python -m bot.telegram

    # main.py 스케줄러에서 자동 실행
    python main.py
"""

import asyncio
import logging
import sys
import os

# 프로젝트 루트 디렉토리를 sys.path에 추가 (직접 실행 시 모듈 참조를 위함)
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dotenv import load_dotenv
from telegram import Update
from telegram.ext import (
    Application,
    CommandHandler,
    MessageHandler,
    filters,
    ContextTypes,
)

from database import (
    create_database_if_not_exists,
    create_tables,
    add_keyword,
    remove_keyword,
    get_keywords_by_chat,
    get_all_keywords_with_chat_ids,
    get_unreported_deals,
    mark_deals_reported,
    insert_report,
    search_deals,
)

load_dotenv()
logger = logging.getLogger(__name__)

# ── 전역 Application 인스턴스 ────────────────────────────────────

_app: Application | None = None


def _get_bot_token():
    token = os.getenv("TELEGRAM_BOT_TOKEN")
    if not token:
        raise ValueError("TELEGRAM_BOT_TOKEN 환경 변수가 설정되지 않았습니다.")
    return token


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# 기능 A: 키워드 등록 + 실시간 알림 (Push)
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """봇 시작 메시지"""
    await update.message.reply_text(
        "🔥 *핫딜 비서 봇*에 오신 걸 환영합니다\\!\n\n"
        "📌 *명령어 안내*\n"
        "`/add 키워드` \\- 알림 키워드 등록\n"
        "`/list` \\- 등록된 키워드 조회\n"
        "`/remove 키워드` \\- 키워드 삭제\n\n"
        "💬 자유롭게 질문하면 AI가 딜을 검색해 답변합니다\\!",
        parse_mode="MarkdownV2",
    )


async def cmd_add(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/add [키워드] - 알림 키워드 등록"""
    if not context.args:
        await update.message.reply_text("사용법: /add 키워드\n예: /add 치킨")
        return

    keyword = " ".join(context.args).strip()
    chat_id = update.effective_chat.id

    if add_keyword(chat_id, keyword):
        await update.message.reply_text(f"✅ 키워드 '{keyword}' 등록 완료!")
    else:
        await update.message.reply_text(f"ℹ️ 이미 등록된 키워드입니다: '{keyword}'")


async def cmd_list(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/list - 등록된 키워드 조회"""
    chat_id = update.effective_chat.id
    keywords = get_keywords_by_chat(chat_id)

    if keywords:
        kw_list = "\n".join(f"  • {kw}" for kw in keywords)
        await update.message.reply_text(f"📋 등록된 키워드 ({len(keywords)}개):\n{kw_list}")
    else:
        await update.message.reply_text("등록된 키워드가 없습니다.\n/add 키워드 로 추가하세요.")


async def cmd_remove(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/remove [키워드] - 키워드 삭제"""
    if not context.args:
        await update.message.reply_text("사용법: /remove 키워드\n예: /remove 치킨")
        return

    keyword = " ".join(context.args).strip()
    chat_id = update.effective_chat.id

    if remove_keyword(chat_id, keyword):
        await update.message.reply_text(f"🗑️ 키워드 '{keyword}' 삭제 완료!")
    else:
        await update.message.reply_text(f"⚠️ 등록되지 않은 키워드입니다: '{keyword}'")


async def _send_message_async(chat_id, text, parse_mode=None):
    """비동기로 텔레그램 메시지를 전송합니다."""
    global _app
    if _app and _app.bot:
        try:
            await _app.bot.send_message(
                chat_id=chat_id, text=text, parse_mode=parse_mode
            )
        except Exception as e:
            logger.error(f"메시지 전송 실패 (chat_id={chat_id}): {e}")


def notify_keyword_match(deal_data):
    """
    새 딜에 매칭되는 키워드가 있으면 즉시 알림을 전송합니다.
    pipeline.py에서 deal INSERT 직후 호출됩니다.

    Args:
        deal_data: dict with keys: product_name, discount_price, summary 등
    """
    keyword_map = get_all_keywords_with_chat_ids()
    if not keyword_map:
        return

    product = deal_data.get("product_name", "")
    summary = deal_data.get("summary", "")
    match_text = f"{product} {summary}".lower()

    notified_chats = set()

    for keyword, chat_ids in keyword_map.items():
        if keyword.lower() in match_text:
            for chat_id in chat_ids:
                if chat_id in notified_chats:
                    continue
                notified_chats.add(chat_id)

                msg = (
                    f"🔔 키워드 알림: '{keyword}'\n\n"
                    f"🏷️ {product}\n"
                    f"💰 {deal_data.get('discount_price') or '가격 미기재'}\n"
                    f"📝 {summary}"
                )

                # 이벤트 루프에서 실행
                try:
                    loop = asyncio.get_event_loop()
                    if loop.is_running():
                        asyncio.ensure_future(_send_message_async(chat_id, msg))
                    else:
                        loop.run_until_complete(_send_message_async(chat_id, msg))
                except RuntimeError:
                    asyncio.run(_send_message_async(chat_id, msg))

    if notified_chats:
        logger.info(f"🔔 키워드 알림 전송: {len(notified_chats)}명")


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# 기능 B: 2시간 단위 정기 리포트
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━


def _generate_report_with_llm(deals):
    """LLM으로 마크다운 브리핑 리포트를 생성합니다."""
    from langchain_google_genai import ChatGoogleGenerativeAI
    from langchain_core.prompts import ChatPromptTemplate

    deals_text = "\n".join(
        f"- {d['product_name']}: {d.get('discount_price') or '가격 미기재'} "
        f"({d.get('summary', '')})"
        for d in deals
    )

    prompt = ChatPromptTemplate.from_messages([
        ("system",
         "너는 핫딜 정보를 요약하는 비서야. "
         "아래 할인 정보 목록을 바탕으로 '핫딜 브리핑' 형식의 마크다운 리포트를 작성해. "
         "각 딜을 간결하게 정리하고, 마지막에 '오늘의 픽'을 1~2개 추천해. "
         "텔레그램에서 보기 좋게 이모지를 적절히 사용해."),
        ("human", "최신 핫딜 목록:\n{deals_text}"),
    ])

    llm = ChatGoogleGenerativeAI(
        model="gemini-2.5-flash",
        google_api_key=os.getenv("GOOGLE_API_KEY"),
        temperature=0.3,
    )

    chain = prompt | llm
    result = chain.invoke({"deals_text": deals_text})
    return result.content


def send_periodic_report():
    """
    미리포트 딜을 모아 LLM 브리핑을 생성하고 텔레그램으로 전송합니다.
    2시간마다 스케줄러에서 호출됩니다.
    """
    deals = get_unreported_deals()

    if not deals:
        logger.info("📭 리포트할 새 딜이 없습니다.")
        return

    logger.info(f"📊 리포트 생성 중: {len(deals)}개 딜")

    try:
        report_content = _generate_report_with_llm(deals)
    except Exception as e:
        logger.error(f"❌ 리포트 LLM 생성 실패: {e}")
        return

    # DB에 리포트 저장
    insert_report(report_content, len(deals))

    # 딜 리포트 완료 표시
    deal_ids = [d["id"] for d in deals]
    mark_deals_reported(deal_ids)

    # 텔레그램 전송 (TELEGRAM_CHAT_ID로 전송)
    chat_id = os.getenv("TELEGRAM_CHAT_ID")
    if chat_id:
        header = f"📊 *핫딜 브리핑* ({len(deals)}개 딜)\n\n"
        msg = header + report_content

        try:
            loop = asyncio.get_event_loop()
            if loop.is_running():
                asyncio.ensure_future(_send_message_async(int(chat_id), msg))
            else:
                loop.run_until_complete(_send_message_async(int(chat_id), msg))
        except RuntimeError:
            asyncio.run(_send_message_async(int(chat_id), msg))

        logger.info(f"✅ 리포트 전송 완료: {len(deals)}개 딜")
    else:
        logger.warning("⚠️ TELEGRAM_CHAT_ID가 설정되지 않아 리포트 전송 생략")


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# 기능 C: 에이전트 Q&A (Pull)
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

_agent_executor = None


def _get_agent():
    """LangChain 에이전트를 lazily 초기화합니다."""
    global _agent_executor
    if _agent_executor is not None:
        return _agent_executor

    from langchain_google_genai import ChatGoogleGenerativeAI
    from langchain_core.prompts import ChatPromptTemplate, MessagesPlaceholder
    from langchain_core.tools import tool
    from langgraph.prebuilt import create_react_agent

    @tool
    def search_deals_in_db(query: str, limit: int = 5) -> str:
        """DB에서 할인/핫딜 정보를 검색합니다. query에 검색할 키워드를, limit에 최대 결과 수를 입력하세요."""
        results = search_deals(query, limit)
        if not results:
            return f"'{query}'에 대한 검색 결과가 없습니다."

        output = []
        for d in results:
            line = (
                f"• {d['product_name']}"
                f" | 할인가: {d.get('discount_price') or '미기재'}"
                f" | 원가: {d.get('original_price') or '미기재'}"
                f" | 조건: {d.get('discount_condition') or '없음'}"
                f" | 요약: {d.get('summary', '')}"
                f" | 등록일: {d.get('created_at', '')}"
            )
            output.append(line)
        return "\n".join(output)

    llm = ChatGoogleGenerativeAI(
        model="gemini-2.5-flash",
        google_api_key=os.getenv("GOOGLE_API_KEY"),
        temperature=0.3,
    )

    system_prompt = (
        "너는 '핫딜 비서'야. 사용자의 질문에 친절하게 답변해. "
        "할인이나 핫딜 관련 질문이면 반드시 search_deals_in_db 도구를 사용해서 DB를 검색한 뒤 답변해. "
        "검색 결과가 없으면 솔직하게 '현재 관련 딜이 없다'고 알려줘. "
        "답변은 한국어로, 이모지를 적절히 사용해서 친근하게 해줘."
    )

    _agent_executor = create_react_agent(
        llm,
        tools=[search_deals_in_db],
        prompt=system_prompt,
    )
    return _agent_executor


async def handle_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """일반 텍스트 메시지를 에이전트로 처리합니다."""
    user_msg = update.message.text
    chat_id = update.effective_chat.id

    logger.info(f"💬 Q&A 요청 (chat_id={chat_id}): {user_msg}")

    try:
        agent = _get_agent()
        result = agent.invoke(
            {"messages": [{"role": "user", "content": user_msg}]}
        )

        # 에이전트 응답 추출
        response_text = result["messages"][-1].content

        await update.message.reply_text(response_text)

    except Exception as e:
        logger.error(f"❌ 에이전트 오류: {e}")
        await update.message.reply_text("⚠️ 처리 중 오류가 발생했습니다. 잠시 후 다시 시도해주세요.")


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# 봇 실행
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━


def start_bot():
    """텔레그램 봇을 시작합니다 (블로킹)."""
    global _app
    token = _get_bot_token()

    _app = Application.builder().token(token).build()

    # 명령어 핸들러
    _app.add_handler(CommandHandler("start", cmd_start))
    _app.add_handler(CommandHandler("add", cmd_add))
    _app.add_handler(CommandHandler("list", cmd_list))
    _app.add_handler(CommandHandler("remove", cmd_remove))

    # 일반 메시지 → 에이전트 Q&A
    _app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_message))

    logger.info("🤖 텔레그램 봇 시작!")
    _app.run_polling(allowed_updates=Update.ALL_TYPES)


def start_bot_in_thread():
    """별도 스레드에서 텔레그램 봇을 실행합니다 (main.py 스케줄러와 병행)."""
    import threading

    global _app
    token = _get_bot_token()

    _app = Application.builder().token(token).build()

    # 핸들러 등록
    _app.add_handler(CommandHandler("start", cmd_start))
    _app.add_handler(CommandHandler("add", cmd_add))
    _app.add_handler(CommandHandler("list", cmd_list))
    _app.add_handler(CommandHandler("remove", cmd_remove))
    _app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_message))

    def _run():
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        loop.run_until_complete(_app.initialize())
        loop.run_until_complete(_app.start())
        loop.run_until_complete(_app.updater.start_polling(allowed_updates=Update.ALL_TYPES))
        logger.info("🤖 텔레그램 봇 시작! (스레드)")
        loop.run_forever()

    thread = threading.Thread(target=_run, daemon=True)
    thread.start()
    return thread


# ── 단독 실행 ────────────────────────────────────────────────────

if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    create_database_if_not_exists()
    create_tables()
    start_bot()
