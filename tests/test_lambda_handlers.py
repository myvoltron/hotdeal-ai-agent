"""AWS Lambda 핸들러 6종(Ingest / Worker / Briefing / Discord Webhook·Worker / Collector) 및 보안 단위 테스트."""

from __future__ import annotations

import base64
import io
import json
import logging
import subprocess
import sys
import time
from typing import Any

import httpx
import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from backend.db import HotdealRepository
from backend.handlers.collector import collector_handler
from backend.handlers.discord_webhook import discord_webhook_handler
from backend.handlers.lambdas import (
    briefing_handler,
    dedup_handler,
    discord_worker_handler,
    ingest_handler,
    worker_handler,
)
from backend.handlers.runtime import load_ssm_secrets, reset_runtime_cache
from backend.services.chat_agent import HELP_MESSAGE, HotdealChatService
from backend.services.dedup import DealDedupService
from backend.services.discord_client import DiscordClient
from backend.services.refiner import DealRefinerService
from shared.config import Settings, configure_logging, get_settings, now_kst_iso
from shared.schemas import (
    ChatDealSelection,
    DealRecord,
    IngestBatchRequest,
    PostRecord,
    RawPost,
    RefinedPostResult,
)
from tests.conftest import FakeDiscord, FakeGenAIClient


class _FakeS3:
    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}

    def put_object(self, *, Bucket: str, Key: str, Body: bytes, ContentType: str = "") -> None:
        self.objects[(Bucket, Key)] = Body

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
        return {"Body": io.BytesIO(self.objects[(Bucket, Key)])}


class _FakeSqs:
    def __init__(self) -> None:
        self.messages: list[dict[str, str]] = []

    def send_message(self, *, QueueUrl: str, MessageBody: str) -> dict[str, str]:
        self.messages.append({"QueueUrl": QueueUrl, "MessageBody": MessageBody})
        return {"MessageId": f"msg-{len(self.messages)}"}


def _http_event(
    method: str,
    path: str,
    *,
    headers: dict[str, str] | None = None,
    body: str | None = None,
    b64: bool = False,
) -> dict[str, Any]:
    event: dict[str, Any] = {"requestContext": {"http": {"method": method}}, "rawPath": path, "headers": headers or {}}
    if body is not None:
        event["body"] = base64.b64encode(body.encode("utf-8")).decode("ascii") if b64 else body
        event["isBase64Encoded"] = b64
    return event


def test_load_ssm_secrets_populates_missing_and_caches(monkeypatch: pytest.MonkeyPatch):
    reset_runtime_cache()
    monkeypatch.setenv("SSM_PARAM_PREFIX", "/hotdeal")
    monkeypatch.setenv("GOOGLE_API_KEY", "already-set")
    for key in ("DISCORD_WEBHOOK_URL", "INGEST_API_KEY"):
        monkeypatch.setenv(key, "")

    calls: list[list[str]] = []

    class _FakeSsm:
        def get_parameters(self, *, Names: list[str], WithDecryption: bool) -> dict[str, Any]:
            assert WithDecryption is True
            calls.append(sorted(Names))
            return {
                "Parameters": [
                    {"Name": "/hotdeal/discord-webhook-url", "Value": "https://discord.com/api/webhooks/1/tok"},
                    {"Name": "/hotdeal/ingest-api-key", "Value": "ingest-sec"},
                ],
                "InvalidParameters": [],
            }

    fake_ssm = _FakeSsm()
    load_ssm_secrets(ssm_client=fake_ssm)
    load_ssm_secrets(ssm_client=fake_ssm)  # warm cache -> 재호출 없음

    assert len(calls) == 1
    assert "/hotdeal/google-api-key" not in calls[0]
    cfg = get_settings()
    assert (cfg.google_api_key, cfg.discord_webhook_url, cfg.ingest_api_key) == (
        "already-set",
        "https://discord.com/api/webhooks/1/tok",
        "ingest-sec",
    )
    reset_runtime_cache()


def test_ingest_lambda_sources_routing_and_claim_check(repo: HotdealRepository, test_settings: Settings):
    s3, sqs = _FakeS3(), _FakeSqs()
    kw = dict(
        settings=test_settings,
        repo=repo,
        s3_client=s3,
        sqs_client=sqs,
        bucket_name="test-bucket",
        queue_url="https://sqs.ap-northeast-2.amazonaws.com/123/test-q",
    )

    assert ingest_handler(_http_event("GET", "/health"), **kw)["statusCode"] == 401
    assert ingest_handler(_http_event("GET", "/health", headers={"x-api-key": "test-key"}), **kw)["statusCode"] == 404
    assert ingest_handler(_http_event("GET", "/sources", headers={"x-api-key": "bad"}), **kw)["statusCode"] == 401
    assert (
        ingest_handler(_http_event("POST", "/foo/ingest", headers={"x-api-key": "test-key"}), **kw)["statusCode"] == 404
    )

    r_src = ingest_handler(_http_event("GET", "/sources", headers={"x-api-key": "test-key"}), **kw)
    assert r_src["statusCode"] == 200
    assert {s["source_id"] for s in json.loads(r_src["body"])} == {"dc_chicken", "naver_cafe"}

    payload = json.dumps(
        {
            "posts": [
                {
                    "source": "dc_chicken",
                    "source_post_id": "888",
                    "title": "BHC 5000원 할인",
                    "content": "배민 선착순 쿠폰",
                    "post_url": "https://example.com/888",
                    "posted_at": now_kst_iso(),
                }
            ]
        }
    )
    r_ok = ingest_handler(
        _http_event("POST", "/ingest", headers={"X-API-Key": "test-key"}, body=payload, b64=True),
        **kw,
    )
    assert r_ok["statusCode"] == 202
    assert json.loads(r_ok["body"]) == {"accepted": 1, "queued_ids": ["dc_chicken#888"]}
    envelope = json.loads(sqs.messages[0]["MessageBody"])
    assert (envelope["bucket"], envelope["key"]) in s3.objects

    r_bad = ingest_handler(
        _http_event("POST", "/ingest", headers={"x-api-key": "test-key"}, body='{"posts": [{"bad": true}]}'),
        **kw,
    )
    assert r_bad["statusCode"] == 422

    too_many = {
        "posts": [
            {
                "source": "dc_chicken",
                "source_post_id": str(i),
                "title": "치킨 할인",
                "post_url": f"https://example.com/{i}",
                "posted_at": now_kst_iso(),
            }
            for i in range(101)
        ]
    }
    r_too_many = ingest_handler(
        _http_event("POST", "/ingest", headers={"x-api-key": "test-key"}, body=json.dumps(too_many)),
        **kw,
    )
    assert r_too_many["statusCode"] == 422


def test_ingest_lambda_posts_status_metrics_and_checkpoint(repo: HotdealRepository, test_settings: Settings):
    now_iso = now_kst_iso()
    raw = RawPost(
        source="dc_chicken",
        source_post_id="501",
        title="BHC 5000원 할인",
        comments=["기존 댓글 유지 테스트"],
        post_url="https://example.com/501",
        posted_at=now_iso,
        like_count=3,
        view_count=50,
        comment_count=1,
    )
    repo.upsert_post(PostRecord.from_raw_post(raw, now_iso=now_iso, is_deal=True, deal_id="dc_chicken#501"))
    repo.save_deal(
        DealRecord(
            deal_id="dc_chicken#501",
            status="ACTIVE",
            brand_product="BHC 5000원 할인",
            max_like_count=3,
            max_view_count=50,
            max_comment_count=1,
            posted_at=now_iso,
            expires_at="2099-12-31T23:59:59+09:00",
            post_url="https://example.com/501",
            created_at=now_iso,
            updated_at=now_iso,
        )
    )

    headers = {"X-API-Key": "test-key"}
    kw = dict(settings=test_settings, repo=repo)

    # 1) POST /posts/status -> 기존 글만 반환, 없는 글은 생략
    r_status = ingest_handler(
        _http_event(
            "POST",
            "/posts/status",
            headers=headers,
            body=json.dumps({"post_ids": ["dc_chicken#501", "dc_chicken#999"]}),
        ),
        **kw,
    )
    assert r_status["statusCode"] == 200
    statuses = json.loads(r_status["body"])["statuses"]
    assert set(statuses) == {"dc_chicken#501"}
    assert statuses["dc_chicken#501"]["like_count"] == 3

    # 2) POST /posts/metrics -> posts + 연결된 deals 지표 0원 갱신 (기존 comments 보존)
    r_metrics = ingest_handler(
        _http_event(
            "POST",
            "/posts/metrics",
            headers=headers,
            body=json.dumps(
                {
                    "updates": [
                        {"post_id": "dc_chicken#501", "like_count": 25, "view_count": 400, "comment_count": 7},
                        {"post_id": "dc_chicken#missing", "like_count": 1, "view_count": 1, "comment_count": 0},
                    ]
                }
            ),
        ),
        **kw,
    )
    assert r_metrics["statusCode"] == 200
    assert json.loads(r_metrics["body"]) == {"updated": 1}
    assert repo.get_post("dc_chicken#501")["like_count"] == 25
    assert repo.get_post("dc_chicken#501")["comments"] == ["기존 댓글 유지 테스트"]
    assert repo.get_deal("dc_chicken#501")["max_like_count"] == 25

    # 3) POST /sources/checkpoint -> synced_through_at 갱신 후 GET /sources에 반영
    r_cp = ingest_handler(
        _http_event(
            "POST",
            "/sources/checkpoint",
            headers=headers,
            body=json.dumps({"source_id": "dc_chicken", "synced_through_at": "2026-11-30T15:00:00+09:00"}),
        ),
        **kw,
    )
    assert r_cp["statusCode"] == 200
    r_src = ingest_handler(_http_event("GET", "/sources", headers=headers), **kw)
    dc_src = next(s for s in json.loads(r_src["body"]) if s["source_id"] == "dc_chicken")
    assert dc_src["synced_through_at"] == "2026-11-30T15:00:00+09:00"

    # 4) 존재하지 않는 source_id로 체크포인트 갱신 시도 -> 404 (임의 행 생성 방지)
    r_cp_missing = ingest_handler(
        _http_event(
            "POST",
            "/sources/checkpoint",
            headers=headers,
            body=json.dumps({"source_id": "unknown_src", "synced_through_at": "2026-11-30T15:00:00+09:00"}),
        ),
        **kw,
    )
    assert r_cp_missing["statusCode"] == 404


def test_worker_lambda_processes_s3_batch_and_reports_item_failures(
    repo: HotdealRepository,
    discord: FakeDiscord,
    test_settings: Settings,
):
    s3 = _FakeS3()
    batch = IngestBatchRequest(
        posts=[
            RawPost(
                source="naver_cafe",
                source_post_id="701",
                title="메가커피 아메리카노 1,000원",
                content="토스페이 선착순 할인",
                post_url="https://example.com/701",
                posted_at=now_kst_iso(),
            )
        ]
    )
    s3.put_object(Bucket="bkt", Key="ingest/batch1.json", Body=batch.model_dump_json().encode("utf-8"))

    fake_ai = FakeGenAIClient(
        responses=[
            RefinedPostResult(
                is_deal=True,
                status="ACTIVE",
                brand_product="메가커피 아메리카노 1,000원",
                platform="토스페이",
                effective_price_krw=1000,
                expires_at="2099-12-31T23:59:59+09:00",
                summary_ko="토스페이 메가커피 아메리카노 1,000원",
            )
        ]
    )
    refiner = DealRefinerService(repo=repo, settings=test_settings, genai_client=fake_ai)
    event = {
        "Records": [
            {"messageId": "ok-1", "body": json.dumps({"bucket": "bkt", "key": "ingest/batch1.json"})},
            {"messageId": "bad-2", "body": json.dumps({"bucket": "bkt", "key": "ingest/missing.json"})},
        ]
    }
    res = worker_handler(event, settings=test_settings, repo=repo, refiner=refiner, s3_client=s3)

    assert res == {"batchItemFailures": [{"itemIdentifier": "bad-2"}]}
    assert repo.get_deal("naver_cafe#701")["status"] == "PENDING"
    assert discord.sent == []


def test_dedup_lambda_promotes_pending_to_active(repo: HotdealRepository, test_settings: Settings):
    now_iso = now_kst_iso()
    repo.save_deal(
        DealRecord(
            deal_id="naver_cafe#d1",
            status="PENDING",
            brand_product="이디야 아메리카노 50%",
            title="이디야 아아 반값",
            posted_at=now_iso,
            expires_at="2099-12-31T23:59:59+09:00",
            post_url="https://example.com/d1",
            created_at=now_iso,
            updated_at=now_iso,
        )
    )
    dedup = DealDedupService(repo=repo, settings=test_settings, genai_client=FakeGenAIClient())
    stats = dedup_handler({}, settings=test_settings, repo=repo, dedup_service=dedup)
    assert stats == {
        "pending_loaded": 1,
        "expired": 0,
        "promoted": 1,
        "merged_in_batch": 0,
        "merged_into_active": 0,
    }
    assert repo.get_deal("naver_cafe#d1")["status"] == "ACTIVE"


def _signed_discord_event(
    priv_key: Ed25519PrivateKey,
    payload: dict[str, Any],
    *,
    bad_sig: bool = False,
    ts_offset: int = 0,
) -> dict[str, Any]:
    body = json.dumps(payload, ensure_ascii=False)
    ts = str(int(time.time()) + ts_offset)
    sig = "00" * 64 if bad_sig else priv_key.sign((ts + body).encode("utf-8")).hex()
    return _http_event(
        "POST",
        "/discord/interactions",
        headers={"x-signature-ed25519": sig, "x-signature-timestamp": ts},
        body=body,
    )


def test_briefing_and_discord_lambdas(
    repo: HotdealRepository,
    discord: FakeDiscord,
    test_settings: Settings,
):
    repo.save_deal(
        DealRecord(
            deal_id="naver_cafe#b1",
            status="ACTIVE",
            brand_product="컴포즈 아메리카노 900원",
            effective_price_krw=900,
            posted_at=now_kst_iso(),
            expires_at="2099-12-31T23:59:59+09:00",
            post_url="https://example.com/b1",
            created_at=now_kst_iso(),
            updated_at=now_kst_iso(),
        )
    )

    cfg = test_settings.model_copy(update={"briefing_threshold": 2})
    assert briefing_handler({"mode": "threshold"}, settings=cfg, repo=repo, discord=discord) == {
        "expired": 0,
        "briefed_deals": 0,
        "sent": 0,
    }
    assert len(discord.sent) == 0

    repo.save_deal(
        DealRecord(
            deal_id="naver_cafe#b2",
            status="ACTIVE",
            brand_product="메가커피 아메리카노 1,000원",
            effective_price_krw=1000,
            posted_at=now_kst_iso(),
            expires_at="2099-12-31T23:59:59+09:00",
            post_url="https://example.com/b2",
            created_at=now_kst_iso(),
            updated_at=now_kst_iso(),
        )
    )
    assert briefing_handler({"mode": "threshold"}, settings=cfg, repo=repo, discord=discord) == {
        "expired": 0,
        "briefed_deals": 2,
        "sent": 1,
    }
    assert len(discord.sent) == 1

    # mode 미지정/scheduled 기본값은 0건일 때 skip
    assert briefing_handler({}, settings=test_settings, repo=repo, discord=discord) == {
        "expired": 0,
        "briefed_deals": 0,
        "sent": 0,
    }

    priv_key = Ed25519PrivateKey.generate()
    pub_hex = priv_key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw).hex()
    invoked: list[dict[str, Any]] = []

    class _FakeLambda:
        def invoke(self, **kwargs: Any) -> dict[str, int]:
            invoked.append(kwargs)
            return {"StatusCode": 202}

    fake_ai = FakeGenAIClient(
        responses=[
            ChatDealSelection(intro="현재 진행 중인 커피 할인입니다.", deal_ids=["naver_cafe#b1"]),
        ]
    )
    chat = HotdealChatService(repo=repo, settings=test_settings, genai_client=fake_ai)
    wh_kw = dict(
        settings=test_settings,
        public_key=pub_hex,
        allowed_guild_ids="guild-1",
        worker_function_name="discord-worker-fn",
        lambda_client=_FakeLambda(),
    )

    # 1) 잘못된 Ed25519 서명 및 만료된 타임스탬프(±5분 초과) -> 401
    assert (
        discord_webhook_handler(_signed_discord_event(priv_key, {"type": 1}, bad_sig=True), **wh_kw)["statusCode"]
        == 401
    )
    assert (
        discord_webhook_handler(_signed_discord_event(priv_key, {"type": 1}, ts_offset=-600), **wh_kw)["statusCode"]
        == 401
    )

    # 2) PING(type=1) -> allowed_guild_ids="" 여도 URL 검증용 PONG 응답
    r_ping = discord_webhook_handler(
        _signed_discord_event(priv_key, {"type": 1}),
        settings=test_settings,
        public_key=pub_hex,
        allowed_guild_ids="",
    )
    assert r_ping["statusCode"] == 200
    assert json.loads(r_ping["body"]) == {"type": 1}

    # 3) Fail-Closed: 허용 서버 미설정("") · 미허용 서버 · DM(guild_id 없음) 모두 차단
    for bad_guild_kw, bad_event in (
        ({**wh_kw, "allowed_guild_ids": ""}, {"type": 2, "guild_id": "guild-1", "data": {"name": "help"}}),
        (wh_kw, {"type": 2, "guild_id": "guild-other", "data": {"name": "help"}}),
        (wh_kw, {"type": 2, "data": {"name": "help"}}),
    ):
        r_denied = discord_webhook_handler(_signed_discord_event(priv_key, bad_event), **bad_guild_kw)
        assert r_denied["statusCode"] == 200
        assert json.loads(r_denied["body"])["data"]["flags"] == 64
        assert "접근 권한" in json.loads(r_denied["body"])["data"]["content"]

    # 4) 허용 서버 /help -> Worker 호출 없이 즉시 응답(type=4)
    r_help = discord_webhook_handler(
        _signed_discord_event(priv_key, {"type": 2, "guild_id": "guild-1", "data": {"name": "help"}}),
        **wh_kw,
    )
    assert json.loads(r_help["body"])["type"] == 4
    assert json.loads(r_help["body"])["data"]["content"] == HELP_MESSAGE
    assert len(invoked) == 0

    # 5) 500자 초과 /ask 질문 -> Ephemeral 거절
    r_long = discord_webhook_handler(
        _signed_discord_event(
            priv_key,
            {
                "type": 2,
                "guild_id": "guild-1",
                "application_id": "111222333",
                "token": "tok-long",
                "data": {"name": "ask", "options": [{"name": "question", "value": "가" * 501}]},
            },
        ),
        **wh_kw,
    )
    assert json.loads(r_long["body"])["data"]["flags"] == 64
    assert "500자 이하" in json.loads(r_long["body"])["data"]["content"]

    # 6) /brief, /ask -> DiscordWorkerFunction 비동기 invoke + 즉시 Deferred(type=5) -> Worker 실행 검증
    for cmd_payload in (
        {
            "type": 2,
            "guild_id": "guild-1",
            "application_id": "111222333",
            "token": "tok-brief",
            "data": {"name": "brief"},
        },
        {
            "type": 2,
            "guild_id": "guild-1",
            "application_id": "111222333",
            "token": "tok-ask",
            "data": {"name": "ask", "options": [{"name": "question", "value": "커피 할인 있어?"}]},
        },
    ):
        r_defer = discord_webhook_handler(_signed_discord_event(priv_key, cmd_payload), **wh_kw)
        assert r_defer["statusCode"] == 200
        assert json.loads(r_defer["body"]) == {"type": 5}

    assert len(invoked) == 2
    assert all(call["FunctionName"] == "discord-worker-fn" and call["InvocationType"] == "Event" for call in invoked)

    worker_kw = dict(settings=test_settings, repo=repo, discord=discord, chat_service=chat)
    for call in invoked:
        worker_ev = json.loads(call["Payload"].decode("utf-8"))
        res_worker = discord_worker_handler(worker_ev, **worker_kw)
        assert res_worker["ok"] is True

    assert any(tok == "tok-brief" and "브리핑 완료" in text for _, tok, text in discord.edited)
    assert any(
        tok == "tok-ask" and "컴포즈 아메리카노 900원" in text and "[원문](<https://example.com/b1>)" in text
        for _, tok, text in discord.edited
    )


def test_discord_client_masks_tokens_in_error_logs(
    test_settings: Settings,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
):
    secret_wh = "https://discord.com/api/webhooks/123456789/SUPER_SECRET_WEBHOOK_TOKEN"
    secret_interaction_tok = "SUPER_SECRET_INTERACTION_TOKEN"
    cfg = test_settings.model_copy(update={"discord_webhook_url": secret_wh})
    client = DiscordClient(cfg)

    def _boom_post(self: Any, url: str, **kwargs: Any) -> httpx.Response:
        req = httpx.Request("POST", url)
        return httpx.Response(500, request=req)

    def _boom_patch(self: Any, url: str, **kwargs: Any) -> httpx.Response:
        raise httpx.ConnectError("network failure", request=httpx.Request("PATCH", url))

    monkeypatch.setattr(httpx.Client, "post", _boom_post)
    monkeypatch.setattr(httpx.Client, "patch", _boom_patch)

    with caplog.at_level(logging.ERROR):
        assert client.send_message("테스트 브리핑") is False
        assert client.edit_interaction_response("111222333", secret_interaction_tok, "테스트 답변") is False

    assert secret_wh not in caplog.text
    assert "SUPER_SECRET_WEBHOOK_TOKEN" not in caplog.text
    assert secret_interaction_tok not in caplog.text
    assert "status=500" in caplog.text
    assert "error=ConnectError" in caplog.text


def test_collector_lambda_enqueues_batches_refreshes_metrics_and_advances_checkpoint(
    repo: HotdealRepository,
    test_settings: Settings,
):
    now_iso = now_kst_iso()
    existing_raw = RawPost(
        source="dc_chicken",
        source_post_id="100",
        title="기존 글",
        post_url="https://example.com/100",
        posted_at=now_iso,
        like_count=2,
        view_count=20,
        comment_count=0,
    )
    repo.upsert_post(PostRecord.from_raw_post(existing_raw, now_iso=now_iso, is_deal=False))

    class _FakeCollector:
        def __init__(self, source_id: str) -> None:
            self.source_id = source_id

        def scan_list(self, *, stop_before=None, max_pages: int = 20):
            items = [
                {
                    "source_post_id": "100",
                    "post_id": f"{self.source_id}#100",
                    "title": "기존 글",
                    "post_url": "https://example.com/100",
                    "posted_at": now_iso,
                    "like_count": 12,
                    "view_count": 100,
                    "comment_count": 3,
                }
            ]
            for i in range(1, 23):
                items.append(
                    {
                        "source_post_id": str(200 + i),
                        "post_id": f"{self.source_id}#{200 + i}",
                        "title": f"신규 딜 {i}",
                        "post_url": f"https://example.com/{200 + i}",
                        "posted_at": now_iso,
                        "like_count": 1,
                        "view_count": 10,
                        "comment_count": 0,
                    }
                )
            return items, True

        def collect_items(self, items):
            return [
                RawPost(
                    source=self.source_id,
                    source_post_id=it["source_post_id"],
                    title=it["title"],
                    post_url=it["post_url"],
                    posted_at=it["posted_at"],
                )
                for it in items
            ], True

    s3, sqs = _FakeS3(), _FakeSqs()
    common = dict(
        settings=test_settings,
        repo=repo,
        s3_client=s3,
        sqs_client=sqs,
        bucket_name="bkt",
        queue_url="https://sqs.ap-northeast-2.amazonaws.com/123/q",
        collector_factory=lambda src: _FakeCollector(src["source_id"]),
    )

    # 1) dry_run=True -> S3/SQS/DB 쓰기 없이 수집 건수만 반환
    r_dry = collector_handler({"source_filter": "dc", "dry_run": True}, **common)
    assert r_dry["collected"] == 22
    assert r_dry["enqueued_batches"] == 0
    assert r_dry["checkpoints_advanced"] == []
    assert len(sqs.messages) == 0

    # 2) 실제 실행 -> 22건을 20건 단위 S3+SQS 배치 2개(20, 2)로 적재, 기존 글 지표 갱신, 체크포인트 전진
    r_run = collector_handler({"source_filter": "dc"}, **common)
    assert r_run["sources"] == ["dc_chicken"]
    assert r_run["collected"] == 22
    assert r_run["enqueued_batches"] == 2
    assert r_run["metrics_refreshed"] == 1
    assert r_run["checkpoints_advanced"] == ["dc_chicken"]
    assert [json.loads(m["MessageBody"])["count"] for m in sqs.messages] == [20, 2]
    assert repo.get_post("dc_chicken#100")["like_count"] == 12
    dc_src = next(s for s in repo.list_crawl_sources() if s["source_id"] == "dc_chicken")
    assert dc_src.get("synced_through_at") is not None

    # 3) source_filter="none" -> 비활성화(아무 소스도 실행 안 함)
    r_none = collector_handler({"source_filter": "none"}, **common)
    assert r_none["sources"] == [] and r_none["collected"] == 0

    # 4) EventBridge Scheduler 이벤트(source="aws.scheduler") -> 무시하고 기본 필터(all) 적용
    eb_event = {
        "version": "0",
        "detail-type": "Scheduled Event",
        "source": "aws.scheduler",
        "detail": {},
    }
    r_eb = collector_handler(eb_event, **common)
    assert set(r_eb["sources"]) == {"dc_chicken", "naver_cafe"}
    assert r_eb["collected"] == 45  # dc_chicken 22건 + naver_cafe 23건 (Worker 미실행 상태)


def test_discord_webhook_avoids_heavy_imports():
    code = (
        "import sys, backend.handlers.discord_webhook as m; "
        "heavy = [p for p in ('google', 'pydantic', 'httpx', 'backend.db', 'backend.services') "
        "if any(k == p or k.startswith(p + '.') for k in sys.modules)]; "
        "assert not heavy, f'heavy imports loaded: {heavy}'; "
        "assert callable(m.discord_webhook_handler)"
    )
    proc = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
    assert proc.returncode == 0, proc.stderr


def test_configure_logging_silences_httpx_token_urls():
    configure_logging(logging.INFO)
    assert logging.getLogger("httpx").level == logging.WARNING
    assert logging.getLogger("httpcore").level == logging.WARNING
