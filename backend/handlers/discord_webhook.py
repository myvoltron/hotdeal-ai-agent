"""초경량 Discord Interactions 접수 전용 Lambda 핸들러 (콜드 스타트 3초 제한 대응).

google-genai · pydantic · httpx · DB 모듈을 전혀 import하지 않고
표준 라이브러리 + cryptography(Ed25519) + boto3만으로 서명·서버 검증 후
즉시 응답(/help) 또는 DiscordWorkerFunction 비동기 위임(type=5 Deferred)을 수행합니다.
"""

from __future__ import annotations

import base64
import json
import logging
import os
import re
import time
from functools import lru_cache
from typing import Any

import boto3
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

MAX_DISCORD_QUESTION_LEN = 500
SIGNATURE_MAX_AGE_SECONDS = 300
SUPPRESS_EMBEDS_FLAG = 1 << 2  # 4: 링크 미리보기(임베드) 억제
EPHEMERAL_FLAG = 1 << 6  # 64: 본인에게만 보이는 임시 응답

_DISCORD_INTERACTION_PING = 1
_DISCORD_INTERACTION_COMMAND = 2
_DISCORD_RESPONSE_PONG = 1
_DISCORD_RESPONSE_CHANNEL_MESSAGE = 4
_DISCORD_RESPONSE_DEFERRED_MESSAGE = 5
_SPLIT_RE = re.compile(r"[,\n]+")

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


def parse_guild_ids(raw: str | None) -> set[str]:
    """쉼표 또는 줄바꿈으로 구분된 허용 Discord Guild(서버) ID 집합을 반환합니다."""
    if not raw:
        return set()
    return {part.strip() for part in _SPLIT_RE.split(raw) if part.strip()}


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


@lru_cache(maxsize=2)
def _get_lambda_client(region: str) -> Any:
    return boto3.client("lambda", region_name=region)


def _get_header(event: dict[str, Any], name: str) -> str:
    target = name.lower()
    for key, val in (event.get("headers") or {}).items():
        if str(key).lower() == target and val is not None:
            return str(val)
    return ""


def _decode_event_body(event: dict[str, Any]) -> str:
    raw = event.get("body")
    if raw is None:
        return ""
    return base64.b64decode(raw).decode("utf-8") if event.get("isBase64Encoded") else str(raw)


def _json_response(status_code: int, body: Any) -> dict[str, Any]:
    return {
        "statusCode": status_code,
        "headers": {"Content-Type": "application/json; charset=utf-8"},
        "body": json.dumps(body, ensure_ascii=False),
    }


def _discord_message_response(content: str, *, ephemeral: bool = False) -> dict[str, Any]:
    flags = EPHEMERAL_FLAG if ephemeral else SUPPRESS_EMBEDS_FLAG
    return _json_response(
        200,
        {"type": _DISCORD_RESPONSE_CHANNEL_MESSAGE, "data": {"content": content, "flags": flags}},
    )


def _extract_command_option(data: dict[str, Any], name: str) -> str:
    for opt in data.get("options") or []:
        if isinstance(opt, dict) and str(opt.get("name") or "") == name:
            return str(opt.get("value") or "").strip()
    return ""


def _resolve_setting(explicit: str | None, settings: Any | None, attr: str, env_key: str, default: str = "") -> str:
    if explicit is not None:
        return explicit.strip()
    if settings is not None:
        return str(getattr(settings, attr, default) or default).strip()
    return os.getenv(env_key, default).strip()


def _verify_and_parse_interaction(
    event: dict[str, Any],
    expected_key: str,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    if not expected_key:
        logger.error("DISCORD_PUBLIC_KEY is not configured.")
        return None, _json_response(500, {"detail": "Discord public key is not configured"})

    raw_body = _decode_event_body(event)
    signature = _get_header(event, "X-Signature-Ed25519")
    timestamp = _get_header(event, "X-Signature-Timestamp")
    if not verify_discord_signature(expected_key, signature, timestamp, raw_body):
        return None, _json_response(401, {"detail": "Invalid request signature"})

    try:
        return json.loads(raw_body or "{}"), None
    except json.JSONDecodeError:
        return None, _json_response(400, {"detail": "Invalid JSON payload"})


def discord_webhook_handler(
    event: dict[str, Any],
    context: Any = None,
    *,
    settings: Any | None = None,
    public_key: str | None = None,
    allowed_guild_ids: str | None = None,
    worker_function_name: str | None = None,
    lambda_client: Any | None = None,
) -> dict[str, Any]:
    """API Gateway Discord Interactions 접수 전용 Lambda (서명·서버 인가 후 즉시 응답 또는 Worker 위임)."""
    _ = context
    expected_key = _resolve_setting(public_key, settings, "discord_public_key", "DISCORD_PUBLIC_KEY")
    interaction, err = _verify_and_parse_interaction(event, expected_key)
    if err or interaction is None:
        return err  # type: ignore[return-value]

    interaction_type = int(interaction.get("type") or 0)
    if interaction_type == _DISCORD_INTERACTION_PING:
        return _json_response(200, {"type": _DISCORD_RESPONSE_PONG})
    if interaction_type != _DISCORD_INTERACTION_COMMAND:
        return _json_response(400, {"detail": "Unsupported interaction type"})

    raw_allowed = _resolve_setting(
        allowed_guild_ids,
        settings,
        "allowed_discord_guild_ids",
        "ALLOWED_DISCORD_GUILD_IDS",
    )
    allowed = parse_guild_ids(raw_allowed)
    guild_id = str(interaction.get("guild_id") or "").strip()
    if not allowed or not guild_id or guild_id not in allowed:
        logger.warning("Rejected Discord command from unauthorized guild_id=%s", guild_id or "(none)")
        return _discord_message_response("접근 권한이 없습니다.", ephemeral=True)

    data = interaction.get("data") or {}
    cmd_name = str(data.get("name") or "").strip().lower()

    if cmd_name in ("help", "start"):
        return _discord_message_response(HELP_MESSAGE)

    if cmd_name not in ("ask", "brief"):
        return _discord_message_response("지원하지 않는 명령어입니다. /help를 확인해 주세요.", ephemeral=True)

    question = _extract_command_option(data, "question") if cmd_name == "ask" else ""
    if cmd_name == "ask":
        if not question:
            return _discord_message_response("질문 내용을 입력해 주세요.", ephemeral=True)
        if len(question) > MAX_DISCORD_QUESTION_LEN:
            return _discord_message_response(
                f"질문은 {MAX_DISCORD_QUESTION_LEN}자 이하로 입력해 주세요.",
                ephemeral=True,
            )

    target_fn = (
        worker_function_name if worker_function_name is not None else os.getenv("DISCORD_WORKER_FUNCTION_NAME", "")
    ).strip()
    if not target_fn:
        logger.error("DISCORD_WORKER_FUNCTION_NAME is not configured.")
        return _json_response(500, {"detail": "Discord worker function is not configured"})

    application_id = str(interaction.get("application_id") or "").strip()
    token = str(interaction.get("token") or "").strip()
    if not is_valid_interaction_target(application_id, token):
        logger.warning("Invalid interaction target metadata received for command '%s'.", cmd_name)
        return _json_response(400, {"detail": "Invalid interaction metadata"})

    async_payload = {
        "command": cmd_name,
        "question": question,
        "application_id": application_id,
        "token": token,
    }
    region = _resolve_setting(None, settings, "aws_region", "AWS_REGION", "ap-northeast-2") or "ap-northeast-2"
    lmb = lambda_client or _get_lambda_client(region)
    lmb.invoke(
        FunctionName=target_fn,
        InvocationType="Event",
        Payload=json.dumps(async_payload, ensure_ascii=False).encode("utf-8"),
    )
    return _json_response(200, {"type": _DISCORD_RESPONSE_DEFERRED_MESSAGE})
