"""경량 httpx 기반 텔레그램 발송 클라이언트 (HTML 모드 기본 + 안전 분할/폴백)."""

from __future__ import annotations

import logging
import re

import httpx

from shared.config import Settings, get_settings

logger = logging.getLogger(__name__)

MAX_TELEGRAM_TEXT_LEN = 3900
_HTML_TAG_RE = re.compile(r"<[^>]+>")


class TelegramClient:
    """Telegram Bot HTTP API sendMessage 래퍼."""

    def __init__(self, settings: Settings | None = None):
        self.settings = settings or get_settings()

    @property
    def enabled(self) -> bool:
        return bool(self.settings.telegram_bot_token)

    def _split_chunks(self, text: str) -> list[str]:
        if len(text) <= MAX_TELEGRAM_TEXT_LEN:
            return [text]
        chunks: list[str] = []
        remaining = text
        while remaining:
            if len(remaining) <= MAX_TELEGRAM_TEXT_LEN:
                chunks.append(remaining)
                break
            split_idx = remaining.rfind("\n", 0, MAX_TELEGRAM_TEXT_LEN)
            if split_idx <= 0:
                split_idx = MAX_TELEGRAM_TEXT_LEN
            chunks.append(remaining[:split_idx].rstrip())
            remaining = remaining[split_idx:].lstrip()
        return chunks

    @staticmethod
    def _send_chunk(
        client: httpx.Client,
        url: str,
        chat_id: int,
        chunk: str,
        *,
        disable_web_page_preview: bool,
        parse_mode: str | None,
    ) -> bool:
        payload: dict[str, object] = {
            "chat_id": int(chat_id),
            "text": chunk,
            "disable_web_page_preview": disable_web_page_preview,
        }
        if parse_mode:
            payload["parse_mode"] = parse_mode

        try:
            resp = client.post(url, json=payload)
            if resp.status_code == 400 and parse_mode:
                logger.warning("Telegram HTML parse failed (chat_id=%s); retrying as plain text", chat_id)
                resp = client.post(
                    url,
                    json={
                        "chat_id": int(chat_id),
                        "text": _HTML_TAG_RE.sub("", chunk),
                        "disable_web_page_preview": disable_web_page_preview,
                    },
                )
            resp.raise_for_status()
            return True
        except Exception as exc:
            logger.error("Failed to send Telegram message (chat_id=%s): %s", chat_id, exc)
            return False

    def send_message(
        self,
        chat_id: int,
        text: str,
        disable_web_page_preview: bool = True,
        parse_mode: str | None = "HTML",
    ) -> bool:
        """텔레그램 채팅방에 메시지를 분할/폴백 안전하게 발송합니다."""
        if not self.enabled:
            logger.warning("TELEGRAM_BOT_TOKEN not configured; skipping send_message(chat_id=%s)", chat_id)
            return False

        url = f"https://api.telegram.org/bot{self.settings.telegram_bot_token}/sendMessage"
        ok = True
        with httpx.Client(timeout=15.0) as client:
            for chunk in self._split_chunks(text):
                if not self._send_chunk(
                    client,
                    url,
                    chat_id,
                    chunk,
                    disable_web_page_preview=disable_web_page_preview,
                    parse_mode=parse_mode,
                ):
                    ok = False
        return ok
