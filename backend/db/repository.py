"""DynamoDB 데이터 접근 계층 (posts / deals / filter_rules / crawl_sources)."""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterator, Mapping, Sequence
from decimal import Decimal
from itertools import batched
from typing import Any

from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError

from backend.db.client import STATUS_EXPIRES_INDEX, ensure_tables_exist, get_dynamodb_resource
from backend.domain import matches_keyword, merge_deal_fields
from shared.config import Settings, get_settings, now_kst_iso
from shared.defaults import DEFAULT_CRAWL_SOURCES
from shared.schemas import DealRecord, PostMetricUpdate, PostRecord

logger = logging.getLogger(__name__)


def _normalize_decimals(obj: Any) -> Any:
    """DynamoDB Decimal 값을 일반 int/float으로 변환합니다."""
    if isinstance(obj, Decimal):
        return int(obj) if obj % 1 == 0 else float(obj)
    if isinstance(obj, list):
        return [_normalize_decimals(v) for v in obj]
    if isinstance(obj, dict):
        return {k: _normalize_decimals(v) for k, v in obj.items()}
    return obj


def _extract_post_status(raw: dict[str, Any]) -> tuple[str, dict[str, Any]] | None:
    item = _normalize_decimals(raw)
    pid = str(item.get("post_id") or "")
    if not pid:
        return None
    return pid, {
        "post_id": pid,
        "like_count": int(item.get("like_count") or 0),
        "view_count": int(item.get("view_count") or 0),
        "comment_count": int(item.get("comment_count") or 0),
        "last_seen_at": str(item.get("last_seen_at") or ""),
    }


def _sort_deals(items: list[dict[str, Any]], sort_by: str) -> None:
    if sort_by == "popular":
        items.sort(
            key=lambda d: (
                -(int(d.get("max_like_count", 0)) + int(d.get("mention_count", 1)) * 5),
                d.get("expires_at", ""),
            )
        )
    elif sort_by == "recent":
        items.sort(key=lambda d: str(d.get("created_at") or d.get("posted_at") or ""), reverse=True)


class HotdealRepository:
    """4개 DynamoDB 테이블(posts, deals, filter_rules, crawl_sources) 리포지토리."""

    def __init__(self, dynamodb: Any | None = None, settings: Settings | None = None):
        self.settings = settings or get_settings()
        self.dynamodb = dynamodb or get_dynamodb_resource(self.settings)
        self.posts_table = self.dynamodb.Table(self.settings.posts_table)
        self.deals_table = self.dynamodb.Table(self.settings.deals_table)
        self.filter_rules_table = self.dynamodb.Table(self.settings.filter_rules_table)
        self.crawl_sources_table = self.dynamodb.Table(self.settings.crawl_sources_table)

    # ── 공통 DynamoDB 헬퍼 ───────────────────────────────────────────

    @staticmethod
    def _get_item(table: Any, key: dict[str, Any]) -> dict[str, Any] | None:
        item = table.get_item(Key=key).get("Item")
        return _normalize_decimals(item) if item else None

    @staticmethod
    def _put_if_absent(table: Any, item: dict[str, Any], key_attr: str) -> bool:
        try:
            table.put_item(Item=item, ConditionExpression=f"attribute_not_exists({key_attr})")
            return True
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
                return False
            raise

    @staticmethod
    def _iter_items(op: Callable[..., dict[str, Any]], **params: Any) -> Iterator[dict[str, Any]]:
        """query/scan 페이지네이션을 공통 처리하며 Decimal 정규화된 항목을 순회합니다."""
        last_key: dict[str, Any] | None = None
        while True:
            req = dict(params)
            if last_key:
                req["ExclusiveStartKey"] = last_key
            res = op(**req)
            for raw in res.get("Items", []):
                yield _normalize_decimals(raw)
            last_key = res.get("LastEvaluatedKey")
            if not last_key:
                break

    # ── posts (원본 · 반응지표 · 판정 기록) ──────────────────────────

    def get_post(self, post_id: str) -> dict[str, Any] | None:
        return self._get_item(self.posts_table, {"post_id": post_id})

    def get_posts_status(self, post_ids: Sequence[str]) -> dict[str, dict[str, Any]]:
        """BatchGetItem으로 게시글 존재 여부 및 최신 반응지표를 일괄 조회합니다 (최대 100건 청크)."""
        unique_ids = list(dict.fromkeys(pid.strip() for pid in post_ids if pid and pid.strip()))
        if not unique_ids:
            return {}

        table_name = self.settings.posts_table
        result: dict[str, dict[str, Any]] = {}
        for id_batch in batched(unique_ids, 100):
            keys: list[dict[str, Any]] = [{"post_id": pid} for pid in id_batch]
            while keys:
                resp = self.dynamodb.batch_get_item(
                    RequestItems={
                        table_name: {
                            "Keys": keys,
                            "ProjectionExpression": "post_id, like_count, view_count, comment_count, last_seen_at",
                        }
                    }
                )
                for raw in resp.get("Responses", {}).get(table_name, []):
                    if parsed := _extract_post_status(raw):
                        result[parsed[0]] = parsed[1]
                keys = resp.get("UnprocessedKeys", {}).get(table_name, {}).get("Keys", [])
        return result

    def upsert_post(self, post: PostRecord) -> None:
        self.posts_table.put_item(Item=post.to_dynamodb_item())

    def update_post_engagement(
        self,
        post_id: str,
        like_count: int,
        view_count: int,
        comment_count: int,
        comments: list[str] | None = None,
        last_seen_at: str | None = None,
    ) -> None:
        """LLM 호출 없이 기존 게시글의 반응 지표(좋아요/조회수/댓글수)를 갱신합니다."""
        expr = "SET like_count = :lc, view_count = :vc, comment_count = :cc, last_seen_at = :ts"
        values: dict[str, Any] = {
            ":lc": int(like_count),
            ":vc": int(view_count),
            ":cc": int(comment_count),
            ":ts": last_seen_at or now_kst_iso(),
        }
        if comments is not None:
            expr += ", comments = :cmts"
            values[":cmts"] = comments[:20]
        self.posts_table.update_item(
            Key={"post_id": post_id},
            UpdateExpression=expr,
            ExpressionAttributeValues=values,
        )

    def refresh_posts_metrics(self, updates: Sequence[PostMetricUpdate], now_iso: str | None = None) -> int:
        """상세 크롤링 없이 목록 지표만으로 기존 posts 및 연결 deals의 반응지표를 0원 갱신합니다."""
        if not updates:
            return 0
        ts = now_iso or now_kst_iso()
        updated = 0
        for item in updates:
            existing = self.get_post(item.post_id)
            if existing is None:
                continue
            self.update_post_engagement(
                post_id=item.post_id,
                like_count=item.like_count,
                view_count=item.view_count,
                comment_count=item.comment_count,
                comments=None,
                last_seen_at=ts,
            )
            if deal_id := existing.get("deal_id"):
                self.update_deal_metrics(str(deal_id), item.like_count, item.view_count, item.comment_count)
            updated += 1
        return updated

    # ── deals (순수 정제 핫딜 영구 저장소) ────────────────────────────

    def get_deal(self, deal_id: str) -> dict[str, Any] | None:
        return self._get_item(self.deals_table, {"deal_id": deal_id})

    def save_deal(self, deal: DealRecord) -> bool:
        """중복 deal_id는 무시(Idempotency)하며 신규 정제 딜을 저장합니다."""
        return self._put_if_absent(self.deals_table, deal.to_dynamodb_item(), "deal_id")

    def update_deal_metrics(self, deal_id: str, like_count: int, view_count: int, comment_count: int) -> None:
        """연결된 원본 글의 반응지표가 증가했을 때 대표 딜 지표를 0원으로 갱신합니다."""
        existing = self.get_deal(deal_id)
        if not existing:
            return
        prev = (
            int(existing.get("max_like_count", 0)),
            int(existing.get("max_view_count", 0)),
            int(existing.get("max_comment_count", 0)),
        )
        updated = (max(prev[0], int(like_count)), max(prev[1], int(view_count)), max(prev[2], int(comment_count)))
        if updated == prev:
            return
        self.deals_table.update_item(
            Key={"deal_id": deal_id},
            UpdateExpression=(
                "SET max_like_count = :ml, max_view_count = :mv, max_comment_count = :mc, updated_at = :ts"
            ),
            ExpressionAttributeValues={
                ":ml": updated[0],
                ":mv": updated[1],
                ":mc": updated[2],
                ":ts": now_kst_iso(),
            },
        )

    def merge_duplicate_deal(self, deal_id: str, incoming: DealRecord | Mapping[str, Any]) -> dict[str, Any] | None:
        """N:1 중복 후보를 기존 대표 딜에 부분 update_item으로 병합합니다 (briefed/embedding 보존)."""
        existing = self.get_deal(deal_id)
        if not existing:
            return None

        incoming_data = incoming.model_dump() if isinstance(incoming, DealRecord) else dict(incoming)
        updates = merge_deal_fields(existing, incoming_data, updated_at=now_kst_iso())
        set_updates = {k: v for k, v in updates.items() if v is not None}
        if not set_updates:
            return existing

        expr_names = {f"#f{idx}": key for idx, key in enumerate(set_updates)}
        expr_values = {f":v{idx}": val for idx, val in enumerate(set_updates.values())}
        set_clause = ", ".join(f"#f{idx} = :v{idx}" for idx in range(len(set_updates)))
        try:
            resp = self.deals_table.update_item(
                Key={"deal_id": deal_id},
                UpdateExpression=f"SET {set_clause}",
                ConditionExpression="attribute_exists(deal_id)",
                ExpressionAttributeNames=expr_names,
                ExpressionAttributeValues=expr_values,
                ReturnValues="ALL_NEW",
            )
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
                return None
            raise
        return _normalize_decimals(resp.get("Attributes"))

    def promote_pending_deal(
        self,
        deal: Mapping[str, Any],
        *,
        embedding: bytes | None = None,
        embedding_model: str | None = None,
        updated_at: str | None = None,
    ) -> dict[str, Any]:
        """PENDING 딜을 ACTIVE 상태로 승격하고 임베딩 바이너리·모델명을 함께 저장합니다."""
        item = dict(deal)
        item["status"] = "ACTIVE"
        item["updated_at"] = updated_at or now_kst_iso()
        if embedding:
            item["embedding"] = embedding
        if embedding_model:
            item["embedding_model"] = embedding_model
        cleaned = {k: v for k, v in item.items() if v is not None}
        self.deals_table.put_item(Item=cleaned)
        return cleaned

    def expire_deal(self, deal_id: str, *, updated_at: str | None = None) -> None:
        """단건 딜의 status를 EXPIRED로 전환합니다."""
        self.deals_table.update_item(
            Key={"deal_id": deal_id},
            UpdateExpression="SET #st = :expired, updated_at = :ts",
            ExpressionAttributeNames={"#st": "status"},
            ExpressionAttributeValues={":expired": "EXPIRED", ":ts": updated_at or now_kst_iso()},
        )

    def update_deal_embedding(
        self,
        deal_id: str,
        embedding: bytes,
        *,
        embedding_model: str | None = None,
    ) -> None:
        """기존 ACTIVE 딜에 임베딩 바이너리(및 모델명)를 단건 갱신합니다."""
        if not embedding:
            return
        if embedding_model:
            self.deals_table.update_item(
                Key={"deal_id": deal_id},
                UpdateExpression="SET embedding = :emb, embedding_model = :model",
                ExpressionAttributeValues={":emb": embedding, ":model": embedding_model},
            )
            return
        self.deals_table.update_item(
            Key={"deal_id": deal_id},
            UpdateExpression="SET embedding = :emb",
            ExpressionAttributeValues={":emb": embedding},
        )

    def delete_deal(self, deal_id: str) -> None:
        """병합 흡수된 PENDING 딜을 삭제합니다."""
        self.deals_table.delete_item(Key={"deal_id": deal_id})

    def update_post_deal_id(self, post_id: str, deal_id: str) -> None:
        """원본 게시글(posts)의 대표 deal_id를 재연결합니다 (미존재 post_id는 무시)."""
        try:
            self.posts_table.update_item(
                Key={"post_id": post_id},
                UpdateExpression="SET deal_id = :did",
                ConditionExpression="attribute_exists(post_id)",
                ExpressionAttributeValues={":did": deal_id},
            )
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
                return
            raise

    def get_pending_deals(self, limit: int | None = None) -> list[dict[str, Any]]:
        """StatusExpiresIndex(GSI)로 중복 통합 대기 중인 PENDING 딜을 오래된 순으로 조회합니다."""
        items = list(
            self._iter_items(
                self.deals_table.query,
                IndexName=STATUS_EXPIRES_INDEX,
                KeyConditionExpression=Key("status").eq("PENDING"),
            )
        )
        items.sort(key=lambda d: (str(d.get("created_at") or d.get("posted_at") or ""), str(d.get("deal_id") or "")))
        return items if limit is None else items[:limit]

    def get_active_deals(
        self,
        now_iso: str | None = None,
        keyword: str | None = None,
        only_unbriefed: bool = False,
        sort_by: str = "expires",
        limit: int | None = 50,
    ) -> list[dict[str, Any]]:
        """StatusExpiresIndex(GSI)로 현재 유효한(ACTIVE & expires_at > now) 순수 핫딜을 조회합니다."""
        cutoff = now_iso or now_kst_iso()
        items: list[dict[str, Any]] = []
        for item in self._iter_items(
            self.deals_table.query,
            IndexName=STATUS_EXPIRES_INDEX,
            KeyConditionExpression=Key("status").eq("ACTIVE") & Key("expires_at").gt(cutoff),
            ScanIndexForward=True,
        ):
            if only_unbriefed and item.get("briefed", False):
                continue
            if keyword and not matches_keyword(item, keyword):
                continue
            items.append(item)
            if sort_by == "expires" and limit is not None and len(items) >= limit:
                return items

        _sort_deals(items, sort_by)
        return items if limit is None else items[:limit]

    def expire_overdue_deals(self, now_iso: str | None = None) -> int:
        """StatusExpiresIndex에서 expires_at <= now 인 ACTIVE 항목을 EXPIRED로 전환합니다."""
        cutoff = now_iso or now_kst_iso()
        ts = now_kst_iso()
        expired_count = 0
        for item in self._iter_items(
            self.deals_table.query,
            IndexName=STATUS_EXPIRES_INDEX,
            KeyConditionExpression=Key("status").eq("ACTIVE") & Key("expires_at").lte(cutoff),
            ProjectionExpression="deal_id",
        ):
            self.deals_table.update_item(
                Key={"deal_id": item["deal_id"]},
                UpdateExpression="SET #st = :expired, updated_at = :ts",
                ExpressionAttributeNames={"#st": "status"},
                ExpressionAttributeValues={":expired": "EXPIRED", ":ts": ts},
            )
            expired_count += 1
        return expired_count

    def mark_deals_briefed(self, deal_ids: list[str]) -> None:
        for deal_id in deal_ids:
            self.deals_table.update_item(
                Key={"deal_id": deal_id},
                UpdateExpression="SET briefed = :true",
                ExpressionAttributeValues={":true": True},
            )

    def search_past_deals(self, keyword: str, limit: int = 20) -> list[dict[str, Any]]:
        """순수 deals 테이블에서 EXPIRED 포함 영구 이력을 키워드로 검색해 최신순으로 반환합니다."""
        kw = keyword.strip()
        if not kw:
            return []
        matched = [
            item
            for item in self._iter_items(self.deals_table.scan)
            if item.get("status") != "PENDING" and matches_keyword(item, kw)
        ]
        matched.sort(key=lambda d: d.get("posted_at", ""), reverse=True)
        return matched[:limit]

    # ── filter_rules (1차 필터 동적 차단 규칙) ──────────────────────

    def get_filter_rule(self, keyword: str, rule_type: str = "BLOCK_TITLE") -> dict[str, Any] | None:
        return self._get_item(self.filter_rules_table, {"rule_type": rule_type, "keyword": keyword.strip()})

    def list_filter_rules(self, rule_type: str = "BLOCK_TITLE", status: str | None = None) -> list[dict[str, Any]]:
        """rule_type별 차단 규칙을 조회합니다 (status 미지정 시 전체)."""
        return [
            item
            for item in self._iter_items(
                self.filter_rules_table.query,
                KeyConditionExpression=Key("rule_type").eq(rule_type),
            )
            if not status or item.get("status") == status
        ]

    def set_filter_rule_status(
        self,
        keyword: str,
        status: str,
        rule_type: str = "BLOCK_TITLE",
        reason: str = "",
    ) -> bool:
        """규칙 상태를 변경합니다 (ACTIVE 등록/활성화, DISABLED 비활성화)."""
        kw = keyword.strip()
        if not kw:
            return False
        existing = self.get_filter_rule(kw, rule_type=rule_type)
        now_iso = now_kst_iso()
        if not existing:
            if status != "ACTIVE":
                return False
            self.filter_rules_table.put_item(
                Item={
                    "rule_type": rule_type,
                    "keyword": kw,
                    "status": "ACTIVE",
                    "source": "MANUAL",
                    "reason": reason,
                    "hit_count": 0,
                    "created_at": now_iso,
                    "updated_at": now_iso,
                }
            )
            return True
        expr = "SET #st = :st, updated_at = :ts"
        values: dict[str, Any] = {":st": status, ":ts": now_iso}
        if reason:
            expr += ", reason = :rsn"
            values[":rsn"] = reason
        self.filter_rules_table.update_item(
            Key={"rule_type": rule_type, "keyword": kw},
            UpdateExpression=expr,
            ExpressionAttributeNames={"#st": "status"},
            ExpressionAttributeValues=values,
        )
        return True

    def increment_filter_rule_hit(self, keyword: str, rule_type: str = "BLOCK_TITLE") -> None:
        """1차 필터에서 실제로 차단된 누적 횟수를 1 증가시킵니다."""
        try:
            self.filter_rules_table.update_item(
                Key={"rule_type": rule_type, "keyword": keyword},
                UpdateExpression="ADD hit_count :one SET updated_at = :ts",
                ExpressionAttributeValues={":one": 1, ":ts": now_kst_iso()},
            )
        except Exception as exc:
            logger.debug("Failed to increment hit_count for rule '%s': %s", keyword, exc)

    def list_llm_rejected_posts(self, since_iso: str, limit: int = 300) -> list[dict[str, Any]]:
        """1차 필터를 통과해 Gemini 비용을 썼지만 최종적으로 is_deal=False였던 최근 글을 조회합니다."""
        items = [
            item
            for item in self._iter_items(self.posts_table.scan)
            if not item.get("is_deal", False)
            and not item.get("skip_reason")
            and str(item.get("posted_at") or "") >= since_iso
        ]
        items.sort(key=lambda p: p.get("posted_at", ""), reverse=True)
        return items[:limit]

    # ── crawl_sources (수집 소스 DB 관리) ────────────────────────────

    def ensure_default_crawl_sources(self) -> int:
        """초기 기본 수집 소스 2건을 seed합니다 (이미 수정된 소스는 덮어쓰지 않음)."""
        created = 0
        now_iso = now_kst_iso()
        for src in DEFAULT_CRAWL_SOURCES:
            if self._put_if_absent(self.crawl_sources_table, {**src, "updated_at": now_iso}, "source_id"):
                created += 1
        if created:
            logger.info("Seeded %d default crawl_sources record(s).", created)
        return created

    def list_crawl_sources(self, enabled_only: bool = True) -> list[dict[str, Any]]:
        sources = [
            item
            for item in self._iter_items(self.crawl_sources_table.scan)
            if not enabled_only or item.get("enabled", False)
        ]
        sources.sort(key=lambda s: str(s.get("source_id", "")))
        return sources

    def update_crawl_source_checkpoint(self, source_id: str, synced_through_at: str) -> bool:
        """구멍 없이 전수 수집 완료된 시각(synced_through_at)을 crawl_sources에 갱신합니다."""
        try:
            self.crawl_sources_table.update_item(
                Key={"source_id": source_id},
                UpdateExpression="SET synced_through_at = :st, updated_at = :ts",
                ConditionExpression="attribute_exists(source_id)",
                ExpressionAttributeValues={":st": synced_through_at, ":ts": now_kst_iso()},
            )
            return True
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
                logger.warning("Ignoring checkpoint update for unknown crawl source: %s", source_id)
                return False
            raise


def create_repository(
    settings: Settings | None = None,
    *,
    init_db: bool = True,
    seed_defaults: bool = False,
) -> HotdealRepository:
    """DynamoDB 연결·테이블 생성·초기 시드까지 일괄 처리하는 공용 부트스트랩 팩토리."""
    cfg = settings or get_settings()
    ddb = get_dynamodb_resource(cfg)
    if init_db:
        ensure_tables_exist(ddb, cfg)
    repo = HotdealRepository(dynamodb=ddb, settings=cfg)
    if seed_defaults:
        repo.ensure_default_crawl_sources()
    return repo
