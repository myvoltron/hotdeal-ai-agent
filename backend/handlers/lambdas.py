"""AWS Lambda 진입점 5종 (Ingest API · SQS Worker · Dedup · Briefing · Discord Worker)."""

from __future__ import annotations

import hmac
import json
import logging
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
from backend.services.briefing import run_briefing, run_threshold_briefing
from backend.services.chat_agent import HotdealChatService
from backend.services.dedup import DealDedupService
from backend.services.discord_client import (
    MAX_DISCORD_QUESTION_LEN,
    DiscordClient,
    is_valid_interaction_target,
)
from backend.services.refiner import DealRefinerService
from shared.config import Settings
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
    """SQS 트리거 순수 추출 워커 Lambda (S3 Claim-Check 로드 -> PENDING/EXPIRED 저장)."""
    _ = context
    cfg = settings or get_runtime_settings()
    active_repo = repo or get_lambda_repository(cfg)
    active_refiner = refiner or DealRefinerService(repo=active_repo, settings=cfg)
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


def dedup_handler(
    event: dict[str, Any],
    context: Any = None,
    *,
    settings: Settings | None = None,
    repo: HotdealRepository | None = None,
    dedup_service: DealDedupService | None = None,
) -> dict[str, int]:
    """EventBridge Scheduler 독립 중복 통합 Lambda (PENDING -> ACTIVE 승격·병합)."""
    _ = (event, context)
    cfg = settings or get_runtime_settings()
    active_repo = repo or get_lambda_repository(cfg)
    active_dedup = dedup_service or DealDedupService(repo=active_repo, settings=cfg)
    result = active_dedup.run()
    logger.info("Scheduled dedup finished: %s", result)
    return result


def briefing_handler(
    event: dict[str, Any],
    context: Any = None,
    *,
    settings: Settings | None = None,
    repo: HotdealRepository | None = None,
    discord: Any | None = None,
) -> dict[str, int]:
    """EventBridge Scheduler 브리핑 Lambda (mode=scheduled | mode=threshold)."""
    _ = context
    cfg = settings or get_runtime_settings()
    active_repo = repo or get_lambda_repository(cfg)
    active_discord = discord or DiscordClient(cfg)
    payload_ev = event if isinstance(event, dict) else {}
    mode = str(payload_ev.get("mode") or "scheduled").strip().lower()

    if mode == "threshold":
        result = run_threshold_briefing(active_repo, active_discord, settings=cfg) or {
            "expired": 0,
            "briefed_deals": 0,
            "sent": 0,
        }
    else:
        result = run_briefing(active_repo, active_discord, settings=cfg)
    logger.info("Briefing (%s) finished: %s", mode, result)
    return result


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
