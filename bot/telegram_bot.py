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

from database.database import (
    create_database_if_not_exists,
    create_tables,
    add_keyword,
    remove_keyword,
    get_keywords_by_chat,
    get_all_keywords_with_chat_ids,
    get_pending_reports,
    mark_report_sent,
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
        "*핫딜 비서 봇*에 오신 걸 환영합니다\\!\n\n"
        "*명령어 안내*\n"
        "`/add 키워드` \\- 알림 키워드 등록\n"
        "`/list` \\- 등록된 키워드 조회\n"
        "`/remove 키워드` \\- 키워드 삭제\n\n"
        "자유롭게 질문하면 AI가 딜을 검색해 답변합니다\\!",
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
        await update.message.reply_text(f"키워드 '{keyword}' 등록 완료!")
    else:
        await update.message.reply_text(f"이미 등록된 키워드입니다: '{keyword}'")


async def cmd_list(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/list - 등록된 키워드 조회"""
    chat_id = update.effective_chat.id
    keywords = get_keywords_by_chat(chat_id)

    if keywords:
        kw_list = "\n".join(f"  • {kw}" for kw in keywords)
        await update.message.reply_text(f"등록된 키워드 ({len(keywords)}개):\n{kw_list}")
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
        await update.message.reply_text(f"키워드 '{keyword}' 삭제 완료!")
    else:
        await update.message.reply_text(f"등록되지 않은 키워드입니다: '{keyword}'")


async def _send_message_async(chat_id, text, parse_mode=None):
    """비동기로 텔레그램 메시지를 전송합니다."""
    global _app
    if _app and _app.bot:
        try:
            await _app.bot.send_message(
                chat_id=chat_id, text=text, parse_mode=parse_mode
            )
        except Exception as e:
            logger.error(f"Failed to send message (chat_id={chat_id}): {e}")


def process_report_queue():
    """
    1분 주기 스케줄러에서 비동기로 호출되어 'pending' 상태의 보고서를 전송합니다.
    """
    logger.info("Starting Telegram report queue processing")
    
    pending_reports = get_pending_reports()
    if not pending_reports:
        return
        
    chat_id = os.getenv("TELEGRAM_CHAT_ID")
    if not chat_id:
        logger.warning("TELEGRAM_CHAT_ID not set, unable to send report")
        return
        
    for report in pending_reports:
        msg = f"*핫딜 브리핑* ({report['deal_count']}개 딜)\n\n" + report['report_content']
        
        try:
            loop = asyncio.get_event_loop()
            if loop.is_running():
                asyncio.ensure_future(_send_message_async(int(chat_id), msg))
            else:
                loop.run_until_complete(_send_message_async(int(chat_id), msg))
                
            # 성공 시 sent 상태로 변경
            mark_report_sent(report["id"])
            logger.info(f"Report(ID: {report['id']}) sent and marked as 'sent'!")
        except Exception as e:
            logger.error(f"Error sending report: {e}")
            
    logger.info("Telegram report queue processing complete")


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
                f"• {d['title']}"
                f" | 레벨: {d.get('level', 0)}"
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
        "답변은 한국어로 해줘."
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

    logger.info(f"Q&A Request (chat_id={chat_id}): {user_msg}")

    try:
        agent = _get_agent()
        result = agent.invoke(
            {"messages": [{"role": "user", "content": user_msg}]}
        )

        # 에이전트 응답 추출
        response_text = result["messages"][-1].content

        await update.message.reply_text(response_text)

    except Exception as e:
        logger.error(f"Agent error: {e}")
        await update.message.reply_text("처리 중 오류가 발생했습니다. 잠시 후 다시 시도해주세요.")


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

    logger.info("Telegram bot started!")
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
        logger.info("Telegram bot started! (Thread)")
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
