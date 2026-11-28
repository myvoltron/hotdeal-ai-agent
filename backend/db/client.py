"""DynamoDB 리소스 초기화 및 4개 테이블/GSI 선언적 자동 생성."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from shared.config import Settings, get_settings

logger = logging.getLogger(__name__)

STATUS_EXPIRES_INDEX = "StatusExpiresIndex"


@dataclass(frozen=True)
class _TableSpec:
    name: str
    pk: tuple[str, str]
    sk: tuple[str, str] | None = None
    gsis: tuple[tuple[str, tuple[str, str], tuple[str, str]], ...] = ()

    def to_create_kwargs(self) -> dict[str, Any]:
        attrs: dict[str, str] = {self.pk[0]: self.pk[1]}
        key_schema = [{"AttributeName": self.pk[0], "KeyType": "HASH"}]
        if self.sk:
            attrs[self.sk[0]] = self.sk[1]
            key_schema.append({"AttributeName": self.sk[0], "KeyType": "RANGE"})

        kwargs: dict[str, Any] = {
            "KeySchema": key_schema,
            "BillingMode": "PAY_PER_REQUEST",
        }
        if self.gsis:
            gsi_defs = []
            for idx_name, gsi_pk, gsi_sk in self.gsis:
                attrs[gsi_pk[0]] = gsi_pk[1]
                attrs[gsi_sk[0]] = gsi_sk[1]
                gsi_defs.append(
                    {
                        "IndexName": idx_name,
                        "KeySchema": [
                            {"AttributeName": gsi_pk[0], "KeyType": "HASH"},
                            {"AttributeName": gsi_sk[0], "KeyType": "RANGE"},
                        ],
                        "Projection": {"ProjectionType": "ALL"},
                    }
                )
            kwargs["GlobalSecondaryIndexes"] = gsi_defs

        kwargs["AttributeDefinitions"] = [{"AttributeName": k, "AttributeType": v} for k, v in attrs.items()]
        return kwargs


def get_dynamodb_resource(settings: Settings | None = None) -> Any:
    """로컬 Docker DynamoDB 또는 AWS DynamoDB 리소스를 반환합니다.

    DYNAMODB_ENDPOINT 환경변수가 비어 있으면 실제 AWS DynamoDB에 연결되며,
    IAM Role · STS(AWS_SESSION_TOKEN 포함) · 프로필 등 boto3 기본 자격증명 체인을 사용합니다.
    """
    cfg = settings or get_settings()
    kwargs: dict[str, Any] = {"region_name": cfg.aws_region}
    if cfg.dynamodb_endpoint:
        kwargs["endpoint_url"] = cfg.dynamodb_endpoint
        kwargs["config"] = Config(
            connect_timeout=5,
            read_timeout=10,
            retries={"max_attempts": 2},
        )
        if cfg.aws_access_key_id and cfg.aws_secret_access_key:
            kwargs["aws_access_key_id"] = cfg.aws_access_key_id
            kwargs["aws_secret_access_key"] = cfg.aws_secret_access_key
    return boto3.resource("dynamodb", **kwargs)


def _create_table_if_missing(dynamodb: Any, spec: _TableSpec) -> None:
    client = dynamodb.meta.client
    try:
        client.describe_table(TableName=spec.name)
        logger.debug("DynamoDB table already exists: %s", spec.name)
        return
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") != "ResourceNotFoundException":
            raise

    logger.info("Creating DynamoDB table: %s", spec.name)
    table = dynamodb.create_table(TableName=spec.name, **spec.to_create_kwargs())
    table.wait_until_exists()
    logger.info("DynamoDB table ready: %s", spec.name)


def ensure_tables_exist(dynamodb: Any | None = None, settings: Settings | None = None) -> None:
    """4개 테이블(posts, deals + StatusExpiresIndex, filter_rules, crawl_sources)을 생성합니다."""
    cfg = settings or get_settings()
    ddb = dynamodb or get_dynamodb_resource(cfg)

    specs = (
        _TableSpec(cfg.posts_table, pk=("post_id", "S")),
        _TableSpec(
            cfg.deals_table,
            pk=("deal_id", "S"),
            gsis=((STATUS_EXPIRES_INDEX, ("status", "S"), ("expires_at", "S")),),
        ),
        _TableSpec(cfg.filter_rules_table, pk=("rule_type", "S"), sk=("keyword", "S")),
        _TableSpec(cfg.crawl_sources_table, pk=("source_id", "S")),
    )
    for spec in specs:
        _create_table_if_missing(ddb, spec)
