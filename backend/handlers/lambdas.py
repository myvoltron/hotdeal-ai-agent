"""AWS Lambda 진입점 5종 (Ingest API · SQS Worker · EventBridge Briefing · Discord Webhook·Worker)."""

from __future__ import annotations

import hmac
import json
import logging
import os
from typing import Any, TypeVar

from pydantic import BaseModel, ValidationError

from backend.db import HotdealRepository
from backend.handlers.runtime import (
    decode_event_body,
    enqueue_ingest_batch,
    get_aws_client,
    get_header,
    get_lambda_repository,
    get_runtime_settings,
    json_response,
    resolve_ingest_storage,
)
from backend.services.briefing import run_briefing
from backend.services.chat_agent import HELP_MESSAGE, HotdealChatService
from backend.services.discord_client import (
    EPHEMERAL_FLAG,
    MAX_DISCORD_QUESTION_LEN,
    SUPPRESS_EMBEDS_FLAG,
    DiscordClient,
    is_valid_interaction_target,
    parse_guild_ids,
    verify_discord_signature,
)
from backend.services.refiner import DealRefinerService
from shared.config import Settings, configure_logging, get_settings
from shared.schemas import (
    CrawlSourceConfig,
    IngestBatchRequest,
    IngestBatchResponse,
    PostMetricsBatchRequest,
    PostStatusItem,
    PostStatusRequest,
    PostStatusResponse,
    SourceSyncCheckpointRequest,
)

logger = logging.getLogger(__name__)

ModelT = TypeVar("ModelT", bound=BaseModel)

_DISCORD_INTERACTION_PING = 1
_DISCORD_INTERACTION_COMMAND = 2
_DISCORD_RESPONSE_PONG = 1
_DISCORD_RESPONSE_CHANNEL_MESSAGE = 4
_DISCORD_RESPONSE_DEFERRED_MESSAGE = 5


def _extract_route(event: dict[str, Any]) -> tuple[str, str]:
    http_ctx = (event.get("requestContext") or {}).get("http") or {}
    method = str(http_ctx.get("method") or event.get("httpMethod") or "GET").upper()
    raw_path = str(event.get("rawPath") or event.get("path") or "/")
    return method, "/" + raw_path.strip("/")


def _parse_json_body(event: dict[str, Any], model_cls: type[ModelT]) -> tuple[ModelT | None, dict[str, Any] | None]:
    try:
        return model_cls.model_validate_json(decode_event_body(event) or "{}"), None
    except ValidationError as exc:
        return None, json_response(422, {"detail": exc.errors()})


def _handle_sources(event: dict[str, Any], repo: HotdealRepository) -> dict[str, Any]:
    query = event.get("queryStringParameters") or {}
    include_disabled = str(query.get("include_disabled", "")).lower() in ("1", "true", "yes")
    rows = repo.list_crawl_sources(enabled_only=not include_disabled)
    return json_response(200, [CrawlSourceConfig.model_validate(r).model_dump() for r in rows])


def _handle_checkpoint(event: dict[str, Any], repo: HotdealRepository) -> dict[str, Any]:
    cp, err = _parse_json_body(event, SourceSyncCheckpointRequest)
    if err or cp is None:
        return err  # type: ignore[return-value]
    if not repo.update_crawl_source_checkpoint(cp.source_id, cp.synced_through_at):
        return json_response(404, {"detail": "Crawl source not found"})
    return json_response(200, {"status": "ok", "source_id": cp.source_id, "synced_through_at": cp.synced_through_at})


def _handle_posts_status(event: dict[str, Any], repo: HotdealRepository) -> dict[str, Any]:
    req, err = _parse_json_body(event, PostStatusRequest)
    if err or req is None:
        return err  # type: ignore[return-value]
    raw_statuses = repo.get_posts_status(req.post_ids)
    statuses = {pid: PostStatusItem.model_validate(data) for pid, data in raw_statuses.items()}
    return json_response(200, PostStatusResponse(statuses=statuses).model_dump())


def _handle_posts_metrics(event: dict[str, Any], repo: HotdealRepository) -> dict[str, Any]:
    metrics_req, err = _parse_json_body(event, PostMetricsBatchRequest)
    if err or metrics_req is None:
        return err  # type: ignore[return-value]
    updated = repo.refresh_posts_metrics(metrics_req.updates)
    return json_response(200, {"updated": updated})


def _handle_ingest(
    event: dict[str, Any],
    cfg: Settings,
    *,
    s3_client: Any | None,
    sqs_client: Any | None,
    bucket_name: str | None,
    queue_url: str | None,
) -> dict[str, Any]:
    payload, err = _parse_json_body(event, IngestBatchRequest)
    if err or payload is None:
        return err  # type: ignore[return-value]

    queued_ids = [post.post_id for post in payload.posts]
    if payload.posts:
        target_bucket, target_queue = resolve_ingest_storage(bucket_name, queue_url)
        if not target_bucket or not target_queue:
            logger.error("INGEST_BUCKET_NAME or INGEST_QUEUE_URL is not configured.")
            return json_response(500, {"detail": "Ingest queue storage is not configured"})

        key = enqueue_ingest_batch(
            payload,
            bucket=target_bucket,
            queue_url=target_queue,
            region=cfg.aws_region,
            s3_client=s3_client,
            sqs_client=sqs_client,
        )
        logger.info("Enqueued %d post(s) via s3://%s/%s", len(queued_ids), target_bucket, key)

    return json_response(202, IngestBatchResponse(accepted=len(queued_ids), queued_ids=queued_ids).model_dump())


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
    """API Gateway HTTP API 핸들러 (GET /sources, POST /posts/*, POST /sources/checkpoint, POST /ingest)."""
    _ = context
    cfg = settings or get_runtime_settings()
    method, path = _extract_route(event)

    if not cfg.ingest_api_key:
        logger.error("INGEST_API_KEY is not configured.")
        return json_response(500, {"detail": "Server authentication is not configured"})

    if not hmac.compare_digest(get_header(event, "X-API-Key"), cfg.ingest_api_key):
        return json_response(401, {"detail": "Invalid API Key"})

    if method == "POST" and path == "/ingest":
        return _handle_ingest(
            event,
            cfg,
            s3_client=s3_client,
            sqs_client=sqs_client,
            bucket_name=bucket_name,
            queue_url=queue_url,
        )

    repo_routes = {
        ("GET", "/sources"): _handle_sources,
        ("POST", "/sources/checkpoint"): _handle_checkpoint,
        ("POST", "/posts/status"): _handle_posts_status,
        ("POST", "/posts/metrics"): _handle_posts_metrics,
    }
    handler = repo_routes.get((method, path))
    if handler is not None:
        return handler(event, repo or get_lambda_repository(cfg))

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
    _ = context
    cfg = settings or get_runtime_settings()
    active_repo = repo or get_lambda_repository(cfg)
    active_refiner = refiner or DealRefinerService(repo=active_repo, discord=DiscordClient(cfg), settings=cfg)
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
    discord: Any | None = None,
) -> dict[str, int]:
    """EventBridge Scheduler 정기 브리핑 Lambda (09:00 / 12:00 / 17:00 KST)."""
    _ = (event, context)
    cfg = settings or get_runtime_settings()
    result = run_briefing(repo or get_lambda_repository(cfg), discord or DiscordClient(cfg), settings=cfg)
    logger.info("Scheduled briefing finished: %s", result)
    return result


def _discord_message_response(content: str, *, ephemeral: bool = False) -> dict[str, Any]:
    flags = EPHEMERAL_FLAG if ephemeral else SUPPRESS_EMBEDS_FLAG
    return json_response(200, {"type": _DISCORD_RESPONSE_CHANNEL_MESSAGE, "data": {"content": content, "flags": flags}})


def _extract_command_option(data: dict[str, Any], name: str) -> str:
    for opt in data.get("options") or []:
        if isinstance(opt, dict) and str(opt.get("name") or "") == name:
            return str(opt.get("value") or "").strip()
    return ""


def _verify_and_parse_interaction(
    event: dict[str, Any],
    expected_key: str,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    if not expected_key:
        logger.error("DISCORD_PUBLIC_KEY is not configured.")
        return None, json_response(500, {"detail": "Discord public key is not configured"})

    raw_body = decode_event_body(event)
    signature = get_header(event, "X-Signature-Ed25519")
    timestamp = get_header(event, "X-Signature-Timestamp")
    if not verify_discord_signature(expected_key, signature, timestamp, raw_body):
        return None, json_response(401, {"detail": "Invalid request signature"})

    try:
        return json.loads(raw_body or "{}"), None
    except json.JSONDecodeError:
        return None, json_response(400, {"detail": "Invalid JSON payload"})


def _get_webhook_settings() -> Settings:
    """DiscordWebhookFunction 전용 경량 설정 로드 (SSM 시크릿 조회 생략)."""
    configure_logging(logging.INFO)
    return get_settings()


def discord_webhook_handler(
    event: dict[str, Any],
    context: Any = None,
    *,
    settings: Settings | None = None,
    public_key: str | None = None,
    allowed_guild_ids: str | None = None,
    worker_function_name: str | None = None,
    lambda_client: Any | None = None,
) -> dict[str, Any]:
    """API Gateway Discord Interactions 접수 전용 Lambda (서명·서버 인가 후 즉시 응답 또는 Worker 위임)."""
    _ = context
    cfg = settings or _get_webhook_settings()

    expected_key = (public_key if public_key is not None else cfg.discord_public_key).strip()
    interaction, err = _verify_and_parse_interaction(event, expected_key)
    if err or interaction is None:
        return err  # type: ignore[return-value]

    interaction_type = int(interaction.get("type") or 0)
    if interaction_type == _DISCORD_INTERACTION_PING:
        return json_response(200, {"type": _DISCORD_RESPONSE_PONG})
    if interaction_type != _DISCORD_INTERACTION_COMMAND:
        return json_response(400, {"detail": "Unsupported interaction type"})

    allowed = parse_guild_ids(allowed_guild_ids if allowed_guild_ids is not None else cfg.allowed_discord_guild_ids)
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
        return json_response(500, {"detail": "Discord worker function is not configured"})

    application_id = str(interaction.get("application_id") or "").strip()
    token = str(interaction.get("token") or "").strip()
    if not is_valid_interaction_target(application_id, token):
        logger.warning("Invalid interaction target metadata received for command '%s'.", cmd_name)
        return json_response(400, {"detail": "Invalid interaction metadata"})

    async_payload = {
        "command": cmd_name,
        "question": question,
        "application_id": application_id,
        "token": token,
    }
    lmb = lambda_client or get_aws_client("lambda", cfg.aws_region)
    lmb.invoke(
        FunctionName=target_fn,
        InvocationType="Event",
        Payload=json.dumps(async_payload, ensure_ascii=False).encode("utf-8"),
    )
    return json_response(200, {"type": _DISCORD_RESPONSE_DEFERRED_MESSAGE})


def discord_worker_handler(
    event: dict[str, Any],
    context: Any = None,
    *,
    settings: Settings | None = None,
    repo: HotdealRepository | None = None,
    discord: Any | None = None,
    chat_service: HotdealChatService | None = None,
) -> dict[str, Any]:
    """내부 비동기 처리 전용 Discord Worker Lambda (/ask, /brief 실행 후 Follow-up API 응답 갱신)."""
    _ = context
    cfg = settings or get_runtime_settings()
    payload = event if isinstance(event, dict) else {}

    command = str(payload.get("command") or "").strip().lower()
    question = str(payload.get("question") or "").strip()[:MAX_DISCORD_QUESTION_LEN]
    application_id = str(payload.get("application_id") or "").strip()
    token = str(payload.get("token") or "").strip()

    if not is_valid_interaction_target(application_id, token):
        logger.warning("Ignoring Discord worker invocation with invalid target metadata.")
        return {"ok": False, "command": command}

    active_repo = repo or get_lambda_repository(cfg)
    active_discord = discord or DiscordClient(cfg)
    active_chat = chat_service or HotdealChatService(repo=active_repo, settings=cfg)

    try:
        if command == "brief":
            reply = active_chat.handle_brief(active_discord)
        elif command == "ask":
            reply = active_chat.handle_question(question)
        else:
            reply = "지원하지 않는 명령어입니다."
    except Exception as exc:
        logger.exception("Async Discord command '%s' failed: %s", command, exc)
        reply = "처리 중 오류가 발생했습니다. 잠시 후 다시 시도해 주세요."

    sent = active_discord.edit_interaction_response(application_id, token, reply)
    return {"ok": sent, "command": command}
