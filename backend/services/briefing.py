"""Track 2: 임계치(기본 5건) + 정기 슬롯(09/12/17시) 하이브리드 브리핑 서비스."""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Any

from backend.db.repository import HotdealRepository
from backend.services.formatting import format_briefing_messages
from backend.services.telegram_client import TelegramClient
from shared.config import Settings, now_kst
from shared.domain import chunked

logger = logging.getLogger(__name__)

BRIEFING_PAGE_SIZE = 15


def _expire_overdue_deals(repo: HotdealRepository, now_iso: str) -> int:
    expired_count = repo.expire_overdue_deals(now_iso=now_iso)
    if expired_count:
        logger.info("Marked %d overdue deal(s) as EXPIRED", expired_count)
    return expired_count


def _deliver_briefing(
    repo: HotdealRepository,
    telegram: TelegramClient,
    deals: list[dict[str, Any]],
    current: datetime,
    expired_count: int,
    target_chat_id: int | None,
) -> dict[str, int]:
    if target_chat_id is None:
        logger.warning("TELEGRAM_CHAT_ID not configured; skipping briefing send.")
        return {"expired": expired_count, "briefed_deals": 0, "sent": 0}

    messages = format_briefing_messages(deals, now=current, page_size=BRIEFING_PAGE_SIZE)
    sent_ids: list[str] = []
    for message, deal_chunk in zip(messages, chunked(deals, BRIEFING_PAGE_SIZE)):
        if telegram.send_message(target_chat_id, message):
            sent_ids.extend(d["deal_id"] for d in deal_chunk)

    if sent_ids:
        repo.mark_deals_briefed(sent_ids)
        logger.info("Briefing sent (%d/%d deals) to chat_id=%s", len(sent_ids), len(deals), target_chat_id)

    return {"expired": expired_count, "briefed_deals": len(sent_ids), "sent": 1 if sent_ids else 0}


def run_briefing(
    repo: HotdealRepository,
    telegram: TelegramClient,
    settings: Settings | None = None,
    now: datetime | None = None,
    chat_id: int | None = None,
) -> dict[str, int]:
    """만료된 딜 정리 후 미브리핑 ACTIVE 딜이 1건 이상 있으면 인기순으로 발송합니다."""
    cfg = settings or repo.settings
    current = now or now_kst()
    now_iso = current.isoformat(timespec="seconds")

    expired_count = _expire_overdue_deals(repo, now_iso)
    deals = repo.get_active_deals(now_iso=now_iso, only_unbriefed=True, sort_by="popular", limit=50)
    if not deals:
        logger.info("No new ACTIVE deals for briefing; skipping send.")
        return {"expired": expired_count, "briefed_deals": 0, "sent": 0}

    target_chat_id = chat_id if chat_id is not None else cfg.telegram_chat_id
    return _deliver_briefing(repo, telegram, deals, current, expired_count, target_chat_id)


def run_threshold_briefing(
    repo: HotdealRepository,
    telegram: TelegramClient,
    settings: Settings | None = None,
    now: datetime | None = None,
) -> dict[str, int] | None:
    """미브리핑 ACTIVE 딜이 임계치(기본 5건) 이상 모이면 즉시 브리핑을 발송합니다."""
    cfg = settings or repo.settings
    current = now or now_kst()

    if cfg.briefing_threshold <= 0:
        return None

    now_iso = current.isoformat(timespec="seconds")
    deals = repo.get_active_deals(now_iso=now_iso, only_unbriefed=True, sort_by="popular", limit=50)
    if len(deals) < cfg.briefing_threshold:
        return None

    logger.info(
        "Unbriefed ACTIVE deals reached threshold (%d >= %d); triggering immediate briefing.",
        len(deals),
        cfg.briefing_threshold,
    )
    expired_count = _expire_overdue_deals(repo, now_iso)
    return _deliver_briefing(repo, telegram, deals, current, expired_count, cfg.telegram_chat_id)
