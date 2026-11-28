"""AWS Lambda 핸들러 4종(Ingest / Worker / Briefing / Telegram Webhook) 및 SSM 로드 단위 테스트."""

from __future__ import annotations

import base64
import io
import json
from typing import Any

import pytest

from backend.db import HotdealRepository
from backend.handlers.lambdas import briefing_handler, ingest_handler, telegram_webhook_handler, worker_handler
from backend.handlers.runtime import load_ssm_secrets, reset_runtime_cache
from backend.services.chat_agent import HotdealChatService
from backend.services.refiner import DealRefinerService
from shared.config import Settings, get_settings, now_kst_iso
from shared.schemas import DealRecord, IngestBatchRequest, RawPost, RefinedPostResult
from tests.conftest import FakeGenAIClient, FakeTelegram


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
    for key in ("TELEGRAM_BOT_TOKEN", "INGEST_API_KEY", "TELEGRAM_WEBHOOK_SECRET"):
        monkeypatch.delenv(key, raising=False)

    calls: list[list[str]] = []

    class _FakeSsm:
        def get_parameters(self, *, Names: list[str], WithDecryption: bool) -> dict[str, Any]:
            assert WithDecryption is True
            calls.append(sorted(Names))
            return {
                "Parameters": [
                    {"Name": "/hotdeal/telegram-bot-token", "Value": "bot-tok"},
                    {"Name": "/hotdeal/ingest-api-key", "Value": "ingest-sec"},
                    {"Name": "/hotdeal/telegram-webhook-secret", "Value": "wh-sec"},
                ],
                "InvalidParameters": [],
            }

    fake_ssm = _FakeSsm()
    load_ssm_secrets(ssm_client=fake_ssm)
    load_ssm_secrets(ssm_client=fake_ssm)  # warm cache -> 재호출 없음

    assert len(calls) == 1
    assert "/hotdeal/google-api-key" not in calls[0]
    cfg = get_settings()
    assert (cfg.google_api_key, cfg.telegram_bot_token, cfg.ingest_api_key) == ("already-set", "bot-tok", "ingest-sec")
    reset_runtime_cache()


def test_ingest_lambda_health_sources_and_claim_check(repo: HotdealRepository, test_settings: Settings):
    s3, sqs = _FakeS3(), _FakeSqs()
    kw = dict(
        settings=test_settings,
        repo=repo,
        s3_client=s3,
        sqs_client=sqs,
        bucket_name="test-bucket",
        queue_url="https://sqs.ap-northeast-2.amazonaws.com/123/test-q",
    )

    assert ingest_handler(_http_event("GET", "/health"), **kw)["statusCode"] == 200
    assert ingest_handler(_http_event("GET", "/sources", headers={"x-api-key": "bad"}), **kw)["statusCode"] == 401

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


def test_worker_lambda_processes_s3_batch_and_reports_item_failures(
    repo: HotdealRepository,
    telegram: FakeTelegram,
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
                category="카페/음료",
                platform="토스페이",
                effective_price_krw=1000,
                expires_at="2099-12-31T23:59:59+09:00",
                summary_ko="토스페이 메가커피 아메리카노 1,000원",
            )
        ]
    )
    refiner = DealRefinerService(repo=repo, telegram=telegram, settings=test_settings, genai_client=fake_ai)
    event = {
        "Records": [
            {"messageId": "ok-1", "body": json.dumps({"bucket": "bkt", "key": "ingest/batch1.json"})},
            {"messageId": "bad-2", "body": json.dumps({"bucket": "bkt", "key": "ingest/missing.json"})},
        ]
    }
    res = worker_handler(event, settings=test_settings, repo=repo, refiner=refiner, s3_client=s3)

    assert res == {"batchItemFailures": [{"itemIdentifier": "bad-2"}]}
    assert repo.get_deal("naver_cafe#701") is not None


def test_briefing_and_telegram_webhook_lambdas(
    repo: HotdealRepository,
    telegram: FakeTelegram,
    test_settings: Settings,
):
    repo.save_deal(
        DealRecord(
            deal_id="naver_cafe#b1",
            status="ACTIVE",
            category="카페/음료",
            brand_product="컴포즈 아메리카노 900원",
            effective_price_krw=900,
            posted_at=now_kst_iso(),
            expires_at="2099-12-31T23:59:59+09:00",
            post_url="https://example.com/b1",
            created_at=now_kst_iso(),
            updated_at=now_kst_iso(),
        )
    )

    assert briefing_handler({}, settings=test_settings, repo=repo, telegram=telegram) == {
        "expired": 0,
        "briefed_deals": 1,
        "sent": 1,
    }

    fake_ai = FakeGenAIClient(text_reply="컴포즈 아메리카노 900원 진행 중입니다.")
    chat = HotdealChatService(repo=repo, settings=test_settings, genai_client=fake_ai)
    wh_kw = dict(settings=test_settings, repo=repo, telegram=telegram, chat_service=chat, webhook_secret="wh-secret")

    r_unauth = telegram_webhook_handler(
        {"headers": {"x-telegram-bot-api-secret-token": "wrong"}, "body": "{}"},
        **wh_kw,
    )
    assert r_unauth["statusCode"] == 401

    r_other = telegram_webhook_handler(
        {
            "headers": {"x-telegram-bot-api-secret-token": "wh-secret"},
            "body": json.dumps({"message": {"chat": {"id": 999}, "text": "커피 할인?"}}),
        },
        **wh_kw,
    )
    assert json.loads(r_other["body"])["ignored"] == "unauthorized_chat"
    assert len(fake_ai.calls) == 0

    for text in ("/start", "/brief", "커피 할인 있어?"):
        r_ok = telegram_webhook_handler(
            {
                "headers": {"x-telegram-bot-api-secret-token": "wh-secret"},
                "body": json.dumps({"message": {"chat": {"id": 100}, "text": text}}),
            },
            **wh_kw,
        )
        assert r_ok["statusCode"] == 200

    assert any("먹거리 핫딜 비서" in msg for _, msg in telegram.sent)
    assert any("브리핑 완료" in msg for _, msg in telegram.sent)
    assert any("컴포즈 아메리카노 900원" in msg for _, msg in telegram.sent)
