"""공용 pytest 픽스처 (moto DynamoDB 기반 실제 HotdealRepository + FakeTelegram/FakeGenAIClient)."""

from __future__ import annotations

from dataclasses import replace
from types import SimpleNamespace
from typing import Any

import pytest
from moto import mock_aws

from backend.db import HotdealRepository, create_repository
from shared.config import Settings, get_settings


class FakeTelegram:
    def __init__(self) -> None:
        self.sent: list[tuple[int, str]] = []

    def send_message(
        self,
        chat_id: int,
        text: str,
        disable_web_page_preview: bool = True,
        parse_mode: str | None = "HTML",
    ) -> bool:
        self.sent.append((chat_id, text))
        return True


class FakeGenAIClient:
    def __init__(self, responses: list[Any] | None = None, text_reply: str = "") -> None:
        self.calls: list[dict[str, Any]] = []
        self._responses = list(responses or [])
        self._text_reply = text_reply
        self.models = SimpleNamespace(generate_content=self._generate_content)

    def _generate_content(self, **kwargs: Any) -> Any:
        self.calls.append(kwargs)
        parsed = self._responses.pop(0) if self._responses else None
        return SimpleNamespace(parsed=parsed, text=self._text_reply)


@pytest.fixture
def test_settings() -> Settings:
    return replace(
        get_settings(),
        aws_region="ap-northeast-2",
        aws_access_key_id="testing",
        aws_secret_access_key="testing",
        dynamodb_endpoint=None,
        ingest_api_key="test-key",
        telegram_chat_id=100,
    )


@pytest.fixture
def repo(test_settings: Settings, monkeypatch: pytest.MonkeyPatch) -> HotdealRepository:
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_SECURITY_TOKEN", "testing")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "testing")
    with mock_aws():
        yield create_repository(test_settings, init_db=True, seed_defaults=True)


@pytest.fixture
def telegram() -> FakeTelegram:
    return FakeTelegram()
