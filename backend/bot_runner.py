"""로컬 텔레그램 봇(Polling) + 정기 브리핑 스케줄러(APScheduler) 실행 진입점.

Usage:
    uv run python -m backend.bot_runner
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from telegram import Update
from telegram.ext import Application, CommandHandler, ContextTypes, MessageHandler, filters

from backend.db import create_repository
from backend.services.briefing import run_briefing
from backend.services.chat_agent import HotdealChatService
from backend.services.telegram_client import TelegramClient
from shared.config import KST, configure_logging, get_settings

logger = logging.getLogger(__name__)


async def _reply_html(update: Update, text: str) -> None:
    if not update.message:
        return
    try:
        await update.message.reply_text(text, parse_mode="HTML", disable_web_page_preview=True)
    except Exception:
        await update.message.reply_text(text, disable_web_page_preview=True)


def _wrap_command(
    fn: Callable[[int, list[str]], str],
) -> Callable[[Update, ContextTypes.DEFAULT_TYPE], object]:
    async def _handler(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not update.effective_chat or not update.message:
            return
        reply = await asyncio.to_thread(fn, update.effective_chat.id, list(context.args or []))
        await _reply_html(update, reply)

    return _handler


def main() -> None:
    configure_logging()

    cfg = get_settings()
    if not cfg.telegram_bot_token:
        raise ValueError("TELEGRAM_BOT_TOKEN 환경변수가 설정되지 않았습니다.")

    repo = create_repository(cfg, init_db=True)
    telegram_client = TelegramClient(cfg)
    chat_service = HotdealChatService(repo=repo, settings=cfg)

    async def handle_message(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not update.effective_chat or not update.message or not update.message.text:
            return
        try:
            reply = await asyncio.to_thread(chat_service.handle_question, update.message.text)
            await _reply_html(update, reply)
        except Exception as exc:
            logger.exception("Chat agent error: %s", exc)
            await _reply_html(update, "처리 중 오류가 발생했습니다. 잠시 후 다시 시도해 주세요.")

    scheduler = AsyncIOScheduler(timezone=KST)

    async def scheduled_briefing() -> None:
        logger.info("Running scheduled Track 2 briefing...")
        await asyncio.to_thread(run_briefing, repo, telegram_client, cfg)

    async def post_init(application: Application) -> None:
        scheduler.add_job(
            scheduled_briefing,
            trigger=CronTrigger.from_crontab(cfg.briefing_cron, timezone=KST),
            id="track2_briefing",
            replace_existing=True,
        )
        scheduler.start()
        logger.info("Briefing scheduler started with cron='%s' (KST)", cfg.briefing_cron)

    async def post_shutdown(application: Application) -> None:
        if scheduler.running:
            scheduler.shutdown(wait=False)
        logger.info("Briefing scheduler stopped.")

    application = (
        Application.builder()
        .token(cfg.telegram_bot_token)
        .post_init(post_init)
        .post_shutdown(post_shutdown)
        .build()
    )

    command_routes: list[tuple[str | list[str], Callable[[int, list[str]], str]]] = [
        ("start", lambda _cid, _args: chat_service.handle_start()),
        ("brief", lambda cid, _args: chat_service.handle_brief(cid, telegram_client)),
    ]
    for cmd, handler_fn in command_routes:
        application.add_handler(CommandHandler(cmd, _wrap_command(handler_fn)))
    application.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_message))

    logger.info("Starting Telegram bot (Polling) + Briefing scheduler...")
    application.run_polling(allowed_updates=Update.ALL_TYPES)


if __name__ == "__main__":
    main()
