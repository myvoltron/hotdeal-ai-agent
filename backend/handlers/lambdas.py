"""AWS Lambda 진입점 4종 (Ingest API · SQS Worker · EventBridge Briefing · Telegram Webhook)."""

from __future__ import annotations

import hmac
import json
import logging
import os
from typing import Any
from uuid import uuid4

from pydantic import ValidationError

from backend.db import HotdealRepository
from backend.handlers.runtime import (
    decode_event_body,
    get_aws_client,
    get_header,
    get_lambda_repository,
    get_runtime_settings,
    json_response,
)
from backend.services.briefing import run_briefing
from backend.services.chat_agent import HotdealChatService
from backend.services.refiner import DealRefinerService
from backend.services.telegram_client import TelegramClient
from shared.config import Settings, now_kst
from shared.schemas import CrawlSourceConfig, IngestBatchRequest, IngestBatchResponse

logger = logging.getLogger(__name__)


def _extract_route(event: dict[str, Any]) -> tuple[str, str]:
    http_ctx = (event.get("requestContext") or {}).get("http") or {}
    method = str(http_ctx.get("method") or event.get("httpMethod") or "GET").upper()
    raw_path = str(event.get("rawPath") or event.get("path") or "/")
    return method, "/" + raw_path.strip("/")


def ingest_handler(
    event: dict[str, Any],
    context: Any = None,
    *,
    settings: Settings | None = None,
    repo: HotdealRepository | None = None,
    s3_client: Any | None = None,
    sqs_client: Any | None = None,
    bucket_name: str | None = None,
    queue_url: str | None = None,
) -> dict[str, Any]:
    """API Gateway HTTP API 핸들러 (GET /health, GET /sources, POST /ingest -> S3 + SQS)."""
    cfg = settings or get_runtime_settings()
    method, path = _extract_route(event)

    if method == "GET" and path.endswith("/health"):
        return json_response(200, {"status": "ok", "mode": "aws-lambda"})

    if not cfg.ingest_api_key:
        logger.error("INGEST_API_KEY is not configured.")
        return json_response(500, {"detail": "Server authentication is not configured"})

    if not hmac.compare_digest(get_header(event, "X-API-Key"), cfg.ingest_api_key):
        return json_response(401, {"detail": "Invalid API Key"})

    if method == "GET" and path.endswith("/sources"):
        query = event.get("queryStringParameters") or {}
        include_disabled = str(query.get("include_disabled", "")).lower() in ("1", "true", "yes")
        active_repo = repo or get_lambda_repository(cfg)
        rows = active_repo.list_crawl_sources(enabled_only=not include_disabled)
        return json_response(200, [CrawlSourceConfig.model_validate(r).model_dump() for r in rows])

    if method == "POST" and path.endswith("/ingest"):
        try:
            payload = IngestBatchRequest.model_validate_json(decode_event_body(event) or "{}")
        except ValidationError as exc:
            return json_response(422, {"detail": exc.errors()})

        queued_ids = [post.post_id for post in payload.posts]
        if payload.posts:
            target_bucket = bucket_name if bucket_name is not None else os.getenv("INGEST_BUCKET_NAME", "").strip()
            target_queue = queue_url if queue_url is not None else os.getenv("INGEST_QUEUE_URL", "").strip()
            if not target_bucket or not target_queue:
                logger.error("INGEST_BUCKET_NAME or INGEST_QUEUE_URL is not configured.")
                return json_response(500, {"detail": "Ingest queue storage is not configured"})

            key = f"ingest/{now_kst().strftime('%Y%m%dT%H%M%S')}_{uuid4().hex[:12]}.json"
            s3 = s3_client or get_aws_client("s3", cfg.aws_region)
            sqs = sqs_client or get_aws_client("sqs", cfg.aws_region)

            s3.put_object(
                Bucket=target_bucket,
                Key=key,
                Body=payload.model_dump_json().encode("utf-8"),
                ContentType="application/json",
            )
            sqs.send_message(
                QueueUrl=target_queue,
                MessageBody=json.dumps({"bucket": target_bucket, "key": key, "count": len(queued_ids)}),
            )
            logger.info("Enqueued %d post(s) via s3://%s/%s", len(queued_ids), target_bucket, key)

        return json_response(202, IngestBatchResponse(accepted=len(queued_ids), queued_ids=queued_ids).model_dump())

    return json_response(404, {"detail": "Not Found"})


def worker_handler(
    event: dict[str, Any],
    context: Any = None,
    *,
    settings: Settings | None = None,
    repo: HotdealRepository | None = None,
    refiner: DealRefinerService | None = None,
    s3_client: Any | None = None,
) -> dict[str, list[dict[str, str]]]:
    """SQS 트리거 정제 워커 Lambda (S3 Claim-Check 로드 -> DealRefinerService.process_batch)."""
    cfg = settings or get_runtime_settings()
    active_repo = repo or get_lambda_repository(cfg)
    active_refiner = refiner or DealRefinerService(repo=active_repo, telegram=TelegramClient(cfg), settings=cfg)
    s3 = s3_client or get_aws_client("s3", cfg.aws_region)

    failures: list[dict[str, str]] = []
    for record in event.get("Records", []):
        msg_id = str(record.get("messageId", "unknown"))
        try:
            envelope = json.loads(record["body"])
            raw_bytes = s3.get_object(Bucket=str(envelope["bucket"]), Key=str(envelope["key"]))["Body"].read()
            payload = IngestBatchRequest.model_validate_json(raw_bytes)
            summary = active_refiner.process_batch(payload.posts)
            logger.info("SQS record %s refined (%d posts): %s", msg_id, len(payload.posts), summary)
        except Exception as exc:
            logger.exception("Failed to process SQS record %s: %s", msg_id, exc)
            failures.append({"itemIdentifier": msg_id})

    return {"batchItemFailures": failures}


def briefing_handler(
    event: dict[str, Any],
    context: Any = None,
    *,
    settings: Settings | None = None,
    repo: HotdealRepository | None = None,
    telegram: Any | None = None,
) -> dict[str, int]:
    """EventBridge Scheduler 정기 브리핑 Lambda (09:00 / 12:00 / 17:00 KST)."""
    cfg = settings or get_runtime_settings()
    result = run_briefing(repo or get_lambda_repository(cfg), telegram or TelegramClient(cfg), settings=cfg)
    logger.info("Scheduled briefing finished: %s", result)
    return result


def telegram_webhook_handler(
    event: dict[str, Any],
    context: Any = None,
    *,
    settings: Settings | None = None,
    repo: HotdealRepository | None = None,
    telegram: Any | None = None,
    chat_service: HotdealChatService | None = None,
    webhook_secret: str | None = None,
) -> dict[str, Any]:
    """API Gateway 텔레그램 Webhook Lambda (/start, /brief, 자연어 Q&A)."""
    cfg = settings or get_runtime_settings()
    expected = webhook_secret if webhook_secret is not None else os.getenv("TELEGRAM_WEBHOOK_SECRET", "").strip()
    if not expected:
        logger.error("TELEGRAM_WEBHOOK_SECRET is not configured.")
        return json_response(500, {"detail": "Webhook secret is not configured"})

    if not hmac.compare_digest(get_header(event, "X-Telegram-Bot-Api-Secret-Token"), expected):
        return json_response(401, {"detail": "Invalid webhook secret"})

    try:
        update = json.loads(decode_event_body(event) or "{}")
    except json.JSONDecodeError:
        return json_response(400, {"detail": "Invalid JSON payload"})

    message = update.get("message") or {}
    chat_id = (message.get("chat") or {}).get("id")
    text = str(message.get("text") or "").strip()
    if chat_id is None or not text:
        return json_response(200, {"ok": True, "ignored": True})

    chat_id_int = int(chat_id)
    if cfg.telegram_chat_id is not None and chat_id_int != cfg.telegram_chat_id:
        logger.warning("Ignoring Telegram message from unauthorized chat_id=%s", chat_id_int)
        return json_response(200, {"ok": True, "ignored": "unauthorized_chat"})

    active_repo = repo or get_lambda_repository(cfg)
    active_telegram = telegram or TelegramClient(cfg)
    active_chat = chat_service or HotdealChatService(repo=active_repo, settings=cfg)

    try:
        command = text.split()[0].split("@")[0].lower() if text.startswith("/") else ""
        if command == "/start":
            reply = active_chat.handle_start()
        elif command == "/brief":
            reply = active_chat.handle_brief(chat_id_int, active_telegram)
        elif command:
            return json_response(200, {"ok": True, "ignored": "unknown_command"})
        else:
            reply = active_chat.handle_question(text)

        active_telegram.send_message(chat_id_int, reply)
    except Exception as exc:
        logger.exception("Telegram webhook error (chat_id=%s): %s", chat_id_int, exc)
        active_telegram.send_message(chat_id_int, "처리 중 오류가 발생했습니다. 잠시 후 다시 시도해 주세요.")

    return json_response(200, {"ok": True})
