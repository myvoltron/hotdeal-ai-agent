"""경량 httpx 기반 디스코드 Webhook(단일/복수) · Interaction Follow-up 클라이언트 및 Ed25519 서명 검증."""

from __future__ import annotations

import logging
import re
import time

import httpx
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from shared.config import Settings, get_settings

logger = logging.getLogger(__name__)

MAX_DISCORD_TEXT_LEN = 1900
MAX_DISCORD_QUESTION_LEN = 500
SIGNATURE_MAX_AGE_SECONDS = 300
SUPPRESS_EMBEDS_FLAG = 1 << 2  # 4: 링크 미리보기(임베드) 억제
EPHEMERAL_FLAG = 1 << 6  # 64: 본인에게만 보이는 임시 응답
DISCORD_API_BASE = "https://discord.com/api/v10"
_WEBHOOK_SPLIT_RE = re.compile(r"[,\n]+")


def parse_webhook_urls(raw: str | None) -> list[str]:
    """쉼표 또는 줄바꿈으로 구분된 Webhook URL 문자열을 중복 없이 리스트로 반환합니다."""
    if not raw:
        return []
    urls: list[str] = []
    for part in _WEBHOOK_SPLIT_RE.split(raw):
        cleaned = part.strip()
        if cleaned and cleaned not in urls:
            urls.append(cleaned)
    return urls


def parse_guild_ids(raw: str | None) -> set[str]:
    """쉼표 또는 줄바꿈으로 구분된 허용 Discord Guild(서버) ID 집합을 반환합니다."""
    if not raw:
        return set()
    return {part.strip() for part in _WEBHOOK_SPLIT_RE.split(raw) if part.strip()}


def is_valid_interaction_target(application_id: str, token: str) -> bool:
    """Discord Interaction Follow-up URL에 사용될 application_id·token 형식을 검증합니다."""
    app_id = (application_id or "").strip()
    tok = (token or "").strip()
    if not app_id.isdigit() or not tok:
        return False
    return "/" not in tok and ".." not in tok and not any(ch.isspace() for ch in tok)


def verify_discord_signature(
    public_key_hex: str,
    signature_hex: str,
    timestamp: str,
    raw_body: str,
    *,
    now: float | None = None,
    max_age_seconds: int = SIGNATURE_MAX_AGE_SECONDS,
) -> bool:
    """Discord Interactions Ed25519 요청 서명과 타임스탬프 신선도(기본 ±300초)를 검증합니다."""
    if not public_key_hex or not signature_hex or not timestamp:
        return False
    try:
        ts = int(timestamp.strip())
    except ValueError:
        return False

    current_ts = time.time() if now is None else now
    if abs(current_ts - ts) > max_age_seconds:
        return False

    try:
        key = Ed25519PublicKey.from_public_bytes(bytes.fromhex(public_key_hex.strip()))
        key.verify(bytes.fromhex(signature_hex.strip()), (timestamp + raw_body).encode("utf-8"))
        return True
    except (ValueError, InvalidSignature):
        return False


def split_discord_chunks(text: str, max_len: int = MAX_DISCORD_TEXT_LEN) -> list[str]:
    """디스코드 2,000자 제한을 고려해 줄바꿈 기준으로 안전하게 메시지를 분할합니다."""
    cleaned = (text or "").strip()
    if not cleaned:
        return []
    if len(cleaned) <= max_len:
        return [cleaned]

    chunks: list[str] = []
    remaining = cleaned
    while remaining:
        if len(remaining) <= max_len:
            chunks.append(remaining)
            break
        split_idx = remaining.rfind("\n", 0, max_len)
        if split_idx <= 0:
            split_idx = max_len
        chunks.append(remaining[:split_idx].rstrip())
        remaining = remaining[split_idx:].lstrip()
    return chunks


class DiscordClient:
    """Discord Webhook 발송(단일/다중 채널) 및 Slash Command Interaction Follow-up 래퍼."""

    def __init__(self, settings: Settings | None = None):
        self.settings = settings or get_settings()

    @property
    def enabled(self) -> bool:
        return bool(parse_webhook_urls(self.settings.discord_webhook_url))

    @staticmethod
    def _build_payload(chunk: str, *, suppress_embeds: bool) -> dict[str, object]:
        payload: dict[str, object] = {"content": chunk}
        if suppress_embeds:
            payload["flags"] = SUPPRESS_EMBEDS_FLAG
        return payload

    @staticmethod
    def _log_request_error(target_label: str, exc: Exception) -> None:
        """Webhook/Interaction 토큰이 포함된 URL이 로그에 남지 않도록 상태코드/예외명만 기록합니다."""
        if isinstance(exc, httpx.HTTPStatusError):
            logger.error("Failed to send Discord %s: status=%d", target_label, exc.response.status_code)
        else:
            logger.error("Failed to send Discord %s: error=%s", target_label, type(exc).__name__)

    def send_message(
        self,
        text: str,
        *,
        webhook_url: str | None = None,
        suppress_embeds: bool = True,
    ) -> bool:
        """등록된 모든 디스코드 Webhook URL(쉼표 구분 복수 지원)에 메시지를 분할 발송합니다."""
        raw_urls = webhook_url if webhook_url is not None else self.settings.discord_webhook_url
        urls = parse_webhook_urls(raw_urls)
        if not urls:
            logger.warning("DISCORD_WEBHOOK_URL not configured; skipping send_message.")
            return False

        chunks = split_discord_chunks(text)
        if not chunks:
            return False

        any_succeeded = False
        with httpx.Client(timeout=15.0) as client:
            for url_idx, target_url in enumerate(urls, start=1):
                url_ok = True
                for chunk in chunks:
                    try:
                        resp = client.post(
                            target_url,
                            json=self._build_payload(chunk, suppress_embeds=suppress_embeds),
                        )
                        resp.raise_for_status()
                    except Exception as exc:
                        self._log_request_error(f"webhook #{url_idx}", exc)
                        url_ok = False
                if url_ok:
                    any_succeeded = True
        return any_succeeded

    def edit_interaction_response(
        self,
        application_id: str,
        token: str,
        text: str,
        *,
        suppress_embeds: bool = True,
    ) -> bool:
        """Deferred Interaction(@original) 응답을 갱신하고 초과분은 Follow-up 메시지로 이어 보냅니다."""
        if not is_valid_interaction_target(application_id, token):
            logger.warning("Invalid Discord interaction target; skipping response edit.")
            return False

        chunks = split_discord_chunks(text)
        if not chunks:
            return False

        base_url = f"{DISCORD_API_BASE}/webhooks/{application_id.strip()}/{token.strip()}"
        ok = True
        with httpx.Client(timeout=15.0) as client:
            for idx, chunk in enumerate(chunks):
                payload = self._build_payload(chunk, suppress_embeds=suppress_embeds)
                try:
                    if idx == 0:
                        resp = client.patch(f"{base_url}/messages/@original", json=payload)
                    else:
                        resp = client.post(base_url, json=payload)
                    resp.raise_for_status()
                except Exception as exc:
                    self._log_request_error(f"interaction response (part {idx + 1})", exc)
                    ok = False
        return ok
