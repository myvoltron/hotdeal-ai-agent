"""AWS Lambda 공용 부트스트랩 (로깅 · SSM SecureString 지연 로드 · boto3/리포지토리 캐시 · HTTP 헬퍼)."""

from __future__ import annotations

import base64
import json
import logging
import os
from functools import lru_cache
from typing import Any
from uuid import uuid4

import boto3

from backend.db import HotdealRepository, create_repository
from shared.config import Settings, configure_logging, get_settings, now_kst
from shared.schemas import IngestBatchRequest

logger = logging.getLogger(__name__)

SSM_SECRET_MAP: dict[str, str] = {
    "GOOGLE_API_KEY": "google-api-key",
    "NVIDIA_API_KEY": "nvidia-api-key",
    "DISCORD_WEBHOOK_URL": "discord-webhook-url",
    "INGEST_API_KEY": "ingest-api-key",
}
OPTIONAL_SSM_ENV_KEYS: frozenset[str] = frozenset({"NVIDIA_API_KEY"})

_secrets_loaded: bool = False
_cached_repo: HotdealRepository | None = None


@lru_cache(maxsize=8)
def get_aws_client(service: str, region: str) -> Any:
    """컨테이너 warm 재사용용 boto3 클라이언트(S3/SQS/SSM 등)를 반환합니다."""
    return boto3.client(service, region_name=region)


def reset_runtime_cache() -> None:
    """단위 테스트용 모듈 캐시 초기화."""
    global _secrets_loaded, _cached_repo
    from backend.services.llm_client import reset_nvidia_runtime_state

    _secrets_loaded = False
    _cached_repo = None
    get_settings.cache_clear()
    get_aws_client.cache_clear()
    reset_nvidia_runtime_state()


def load_ssm_secrets(*, ssm_client: Any | None = None, force: bool = False) -> None:
    """SSM_PARAM_PREFIX가 설정된 경우 누락된 비밀키를 Parameter Store에서 1회 로드합니다."""
    global _secrets_loaded
    if _secrets_loaded and not force:
        return

    prefix = os.getenv("SSM_PARAM_PREFIX", "").strip().rstrip("/")
    missing = {env_key: suffix for env_key, suffix in SSM_SECRET_MAP.items() if not os.getenv(env_key, "").strip()}
    if not prefix or not missing:
        _secrets_loaded = True
        return

    name_to_env = {f"{prefix}/{suffix}": env_key for env_key, suffix in missing.items()}
    client = ssm_client or get_aws_client("ssm", os.getenv("AWS_REGION", "ap-northeast-2"))
    resp = client.get_parameters(Names=list(name_to_env), WithDecryption=True)

    loaded = 0
    for param in resp.get("Parameters", []):
        env_key = name_to_env.get(str(param.get("Name", "")))
        value = param.get("Value")
        if env_key and value is not None:
            os.environ[env_key] = str(value)
            loaded += 1

    if invalid := resp.get("InvalidParameters"):
        optional_names = {f"{prefix}/{SSM_SECRET_MAP[k]}" for k in OPTIONAL_SSM_ENV_KEYS}
        required_missing = [p for p in invalid if p not in optional_names]
        optional_missing = [p for p in invalid if p in optional_names]
        if required_missing:
            logger.warning("SSM parameters not found: %s", ", ".join(required_missing))
        if optional_missing:
            logger.info("Optional SSM parameters not configured: %s", ", ".join(optional_missing))
    if loaded:
        get_settings.cache_clear()
        logger.info("Loaded %d secret(s) from SSM Parameter Store (%s).", loaded, prefix)

    _secrets_loaded = True


def get_runtime_settings() -> Settings:
    """로깅 초기화 및 SSM 비밀키 로드 후 Settings 싱글톤을 반환합니다."""
    configure_logging(logging.INFO)
    load_ssm_secrets()
    return get_settings()


def get_lambda_repository(settings: Settings | None = None) -> HotdealRepository:
    """컨테이너 warm 재사용용 DynamoDB 리포지토리(init_db=False)를 반환합니다."""
    global _cached_repo
    if _cached_repo is None:
        _cached_repo = create_repository(settings or get_runtime_settings(), init_db=False, seed_defaults=False)
    return _cached_repo


def get_header(event: dict[str, Any], name: str) -> str:
    """API Gateway 이벤트 헤더를 대소문자 무시로 조회합니다."""
    target = name.lower()
    for key, val in (event.get("headers") or {}).items():
        if str(key).lower() == target and val is not None:
            return str(val)
    return ""


def decode_event_body(event: dict[str, Any]) -> str:
    """API Gateway 요청 바디를 문자열로 디코딩합니다(isBase64Encoded 지원)."""
    raw = event.get("body")
    if raw is None:
        return ""
    return base64.b64decode(raw).decode("utf-8") if event.get("isBase64Encoded") else str(raw)


def json_response(status_code: int, body: Any) -> dict[str, Any]:
    """API Gateway HTTP API v2.0 JSON 응답 딕셔너리를 생성합니다."""
    return {
        "statusCode": status_code,
        "headers": {"Content-Type": "application/json; charset=utf-8"},
        "body": json.dumps(body, ensure_ascii=False),
    }


def resolve_ingest_storage(
    bucket_name: str | None = None,
    queue_url: str | None = None,
) -> tuple[str, str]:
    """S3 Claim-Check 버킷명과 SQS 큐 URL을 인자 우선 -> 환경변수 순으로 해석합니다."""
    target_bucket = bucket_name if bucket_name is not None else os.getenv("INGEST_BUCKET_NAME", "").strip()
    target_queue = queue_url if queue_url is not None else os.getenv("INGEST_QUEUE_URL", "").strip()
    return target_bucket, target_queue


def enqueue_ingest_batch(
    payload: IngestBatchRequest,
    *,
    bucket: str,
    queue_url: str,
    region: str,
    s3_client: Any | None = None,
    sqs_client: Any | None = None,
) -> str:
    """IngestBatchRequest를 S3 Claim-Check에 저장하고 SQS에 키를 전송합니다."""
    key = f"ingest/{now_kst().strftime('%Y%m%dT%H%M%S')}_{uuid4().hex[:12]}.json"
    s3 = s3_client or get_aws_client("s3", region)
    sqs = sqs_client or get_aws_client("sqs", region)

    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=payload.model_dump_json().encode("utf-8"),
        ContentType="application/json",
    )
    sqs.send_message(
        QueueUrl=queue_url,
        MessageBody=json.dumps({"bucket": bucket, "key": key, "count": len(payload.posts)}),
    )
    return key
