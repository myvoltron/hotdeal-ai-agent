"""LlmClient · NvidiaClient 오프라인 단위 테스트 (호환 다운그레이드 · 2변수 서킷브레이커 · Gemini 폴백)."""

from __future__ import annotations

import json
import logging
from typing import Any

import httpx
import pytest
from pydantic import BaseModel

from backend.services.llm_client import (
    HARD_FAILURE_COOLDOWN_SECONDS,
    TRANSIENT_FAILURE_COOLDOWN_SECONDS,
    LlmClient,
    NvidiaClient,
    reset_nvidia_runtime_state,
)
from shared.config import Settings
from shared.schemas import EncodedImage
from tests.conftest import FakeGenAIClient


class _SampleOut(BaseModel):
    ok: bool
    label: str


@pytest.fixture(autouse=True)
def _clean_nvidia_state():
    reset_nvidia_runtime_state()
    yield
    reset_nvidia_runtime_state()


def _nvidia_settings(test_settings: Settings, **overrides: Any) -> Settings:
    base = {
        "google_api_key": "gem-secret",
        "nvidia_api_key": "nvapi-secret-value-123",
        "nvidia_base_url": "https://integrate.api.nvidia.com/v1",
        "nvidia_model": "nvidia/nemotron-3.5-super-vl-120b-a12b",
    }
    base.update(overrides)
    return test_settings.model_copy(update=base)


def _ok_payload(out: _SampleOut) -> dict[str, Any]:
    return {
        "choices": [{"message": {"content": out.model_dump_json()}}],
        "usage": {"total_tokens": 42},
    }


def test_llm_client_primary_nvidia_with_images_skips_gemini(test_settings: Settings):
    seen_payloads: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_payloads.append(json.loads(request.content.decode("utf-8")))
        assert request.headers["Authorization"] == "Bearer nvapi-secret-value-123"
        return httpx.Response(200, json=_ok_payload(_SampleOut(ok=True, label="치킨")))

    cfg = _nvidia_settings(test_settings)
    fake_genai = FakeGenAIClient(responses=[_SampleOut(ok=False, label="gemini")])
    nvidia = NvidiaClient(settings=cfg, http_client=httpx.Client(transport=httpx.MockTransport(handler)), retry_delay=0)
    llm = LlmClient(settings=cfg, genai_client=fake_genai, nvidia_client=nvidia)

    res = llm.generate_structured(
        prompt="BHC 5000원 할인",
        images=[EncodedImage(mime_type="image/png", data_b64="AAAA", source_url="https://img/1.png")],
        system_instruction="extract",
        response_schema=_SampleOut,
        log_tag="test:primary",
    )

    assert res == _SampleOut(ok=True, label="치킨")
    assert len(seen_payloads) == 1
    assert len(fake_genai.calls) == 0
    user_content = seen_payloads[0]["messages"][1]["content"]
    assert user_content[0] == {"type": "text", "text": "BHC 5000원 할인"}
    assert user_content[1]["image_url"]["url"] == "data:image/png;base64,AAAA"


def test_nvidia_downgrade_caches_compatible_mode(test_settings: Settings):
    modes_seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        if "chat_template_kwargs" in body:
            modes_seen.append("json_schema+no_thinking")
            return httpx.Response(400, text="unsupported chat_template_kwargs")
        if body["response_format"]["type"] == "json_schema":
            modes_seen.append("json_schema")
            return httpx.Response(422, text="unsupported json_schema")
        modes_seen.append("json_object")
        return httpx.Response(200, json=_ok_payload(_SampleOut(ok=True, label="cached")))

    cfg = _nvidia_settings(test_settings)
    nvidia = NvidiaClient(settings=cfg, http_client=httpx.Client(transport=httpx.MockTransport(handler)), retry_delay=0)

    first = nvidia.generate_structured(
        prompt="q1",
        system_instruction="sys",
        response_schema=_SampleOut,
        log_tag="m1",
    )
    second = nvidia.generate_structured(
        prompt="q2",
        system_instruction="sys",
        response_schema=_SampleOut,
        log_tag="m2",
    )

    assert first.label == "cached"
    assert second.label == "cached"
    # 1회차: 3단계 다운그레이드(3회 요청), 2회차: 캐시된 json_object 바로 성공(1회 요청)
    assert modes_seen == ["json_schema+no_thinking", "json_schema", "json_object", "json_object"]


@pytest.mark.parametrize("status_code", [410, 404])
def test_hard_failure_opens_10min_circuit_and_falls_back_to_gemini(
    test_settings: Settings,
    status_code: int,
):
    now = 100.0
    nvidia_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal nvidia_calls
        nvidia_calls += 1
        return httpx.Response(status_code, text="model gone")

    cfg = _nvidia_settings(test_settings)
    fake_genai = FakeGenAIClient(
        responses=[
            _SampleOut(ok=True, label="gem1"),
            _SampleOut(ok=True, label="gem2"),
            _SampleOut(ok=True, label="gem3"),
        ]
    )
    nvidia = NvidiaClient(settings=cfg, http_client=httpx.Client(transport=httpx.MockTransport(handler)), retry_delay=0)
    llm = LlmClient(settings=cfg, genai_client=fake_genai, nvidia_client=nvidia, clock=lambda: now)

    r1 = llm.generate_structured(prompt="p1", system_instruction="s", response_schema=_SampleOut, log_tag="h1")
    now += 300.0  # 10분 미만 -> 서킷 열려 있어야 함
    r2 = llm.generate_structured(prompt="p2", system_instruction="s", response_schema=_SampleOut, log_tag="h2")
    assert (r1.label, r2.label) == ("gem1", "gem2")
    assert nvidia_calls == 1
    assert len(fake_genai.calls) == 2

    now += HARD_FAILURE_COOLDOWN_SECONDS  # 10분 경과 후 다시 NVIDIA 시도
    r3 = llm.generate_structured(prompt="p3", system_instruction="s", response_schema=_SampleOut, log_tag="h3")
    assert r3.label == "gem3"
    assert nvidia_calls == 2


def test_transient_failures_open_circuit_after_3_consecutive_and_reset_on_recovery(test_settings: Settings):
    now = 50.0
    mode = "timeout"
    nvidia_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal nvidia_calls
        nvidia_calls += 1
        if mode == "timeout":
            raise httpx.ReadTimeout("timed out", request=request)
        if mode == "bad_json":
            return httpx.Response(200, json={"choices": [{"message": {"content": "not-json"}}]})
        if mode == "server_err":
            return httpx.Response(500, text="internal error")
        return httpx.Response(200, json=_ok_payload(_SampleOut(ok=True, label="recovered")))

    cfg = _nvidia_settings(test_settings)
    fake_genai = FakeGenAIClient(
        responses=[
            _SampleOut(ok=True, label="g1"),
            _SampleOut(ok=True, label="g2"),
            _SampleOut(ok=True, label="g3"),
            _SampleOut(ok=True, label="g4"),
        ]
    )
    nvidia = NvidiaClient(settings=cfg, http_client=httpx.Client(transport=httpx.MockTransport(handler)), retry_delay=0)
    llm = LlmClient(settings=cfg, genai_client=fake_genai, nvidia_client=nvidia, clock=lambda: now)

    def call(tag: str) -> str:
        return llm.generate_structured(
            prompt=tag, system_instruction="s", response_schema=_SampleOut, log_tag=tag
        ).label

    # 1~3회차: 타임아웃 -> 잘못된 JSON -> 500 에러 (3회 연속 실패 -> 3분 쿨다운)
    mode = "timeout"
    assert call("t1") == "g1"
    mode = "bad_json"
    assert call("t2") == "g2"
    mode = "server_err"
    assert call("t3") == "g3"
    assert nvidia_calls == 3

    # 4회차: 쿨다운 중이므로 NVIDIA 호출 없이 Gemini 직행
    mode = "ok"
    now += 60.0
    assert call("t4") == "g4"
    assert nvidia_calls == 3

    # 3분 경과 후 NVIDIA 복구 성공 -> 연속 실패 카운터 초기화
    now += TRANSIENT_FAILURE_COOLDOWN_SECONDS
    recovered = llm.generate_structured(prompt="5", system_instruction="s", response_schema=_SampleOut, log_tag="t5")
    assert recovered.label == "recovered"
    assert nvidia_calls == 4


def test_429_and_503_retry_once_then_fallback_with_masked_key(
    test_settings: Settings,
    caplog: pytest.LogCaptureFixture,
):
    attempts = 0
    secret = "nvapi-top-secret-key-999"

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(429, text=f"rate limit for {secret}")

    cfg = _nvidia_settings(test_settings, nvidia_api_key=secret)
    fake_genai = FakeGenAIClient(responses=[_SampleOut(ok=True, label="gem-fallback")])
    nvidia = NvidiaClient(
        settings=cfg,
        http_client=httpx.Client(transport=httpx.MockTransport(handler)),
        retry_delay=0.0,
    )
    llm = LlmClient(settings=cfg, genai_client=fake_genai, nvidia_client=nvidia)

    with caplog.at_level(logging.WARNING):
        res = llm.generate_structured(prompt="p", system_instruction="s", response_schema=_SampleOut, log_tag="r1")

    assert res.label == "gem-fallback"
    assert attempts == 2  # 최초 1회 + 429 단일 재시도 1회
    assert len(fake_genai.calls) == 1
    assert any("***" in rec.message for rec in caplog.records)
    assert all(secret not in rec.message for rec in caplog.records)


@pytest.mark.parametrize(
    "overrides",
    [
        {"nvidia_api_key": ""},
        {"nvidia_model": "off"},
        {"nvidia_model": "OFF"},
    ],
)
def test_disabled_or_missing_key_routes_directly_to_gemini(
    test_settings: Settings,
    overrides: dict[str, str],
):
    called = False

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal called
        called = True
        return httpx.Response(500)

    cfg = _nvidia_settings(test_settings, **overrides)
    fake_genai = FakeGenAIClient(responses=[_SampleOut(ok=True, label="direct-gem")])
    nvidia = NvidiaClient(settings=cfg, http_client=httpx.Client(transport=httpx.MockTransport(handler)), retry_delay=0)
    llm = LlmClient(settings=cfg, genai_client=fake_genai, nvidia_client=nvidia)

    res = llm.generate_structured(
        prompt="p",
        system_instruction="s",
        response_schema=_SampleOut,
        log_tag="off",
        gemini_model="custom-gemini",
    )

    assert res.label == "direct-gem"
    assert called is False
    assert fake_genai.calls[0]["model"] == "custom-gemini"
