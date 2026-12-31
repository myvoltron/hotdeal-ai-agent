"""공용 pytest 픽스처 (moto DynamoDB 기반 실제 HotdealRepository + FakeDiscord/FakeGenAIClient)."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest
from moto import mock_aws

from backend.db import HotdealRepository, create_repository
from shared.config import Settings, get_settings


class FakeDiscord:
    def __init__(self) -> None:
        self.sent: list[str] = []
        self.edited: list[tuple[str, str, str]] = []

    def send_message(
        self,
        text: str,
        *,
        webhook_url: str | None = None,
        suppress_embeds: bool = True,
    ) -> bool:
        _ = (webhook_url, suppress_embeds)
        self.sent.append(text)
        return True

    def edit_interaction_response(
        self,
        application_id: str,
        token: str,
        text: str,
        *,
        suppress_embeds: bool = True,
    ) -> bool:
        _ = suppress_embeds
        self.edited.append((application_id, token, text))
        return True


class FakeGenAIClient:
    def __init__(
        self,
        responses: list[Any] | None = None,
        text_reply: str = "",
        *,
        decision_responses: list[dict[str, float] | Exception] | None = None,
        embed_fn: Any | None = None,
        embed_responses: list[list[list[float]]] | None = None,
    ) -> None:
        self.calls: list[dict[str, Any]] = []
        self.decision_calls: list[dict[str, Any]] = []
        self.embed_calls: list[dict[str, Any]] = []
        self._responses = list(responses or [])
        self._decision_responses = list(decision_responses or [])
        self._text_reply = text_reply
        self._embed_fn = embed_fn
        self._embed_responses = list(embed_responses or [])
        self.models = SimpleNamespace(
            generate_content=self._generate_content,
            embed_content=self._embed_content,
        )
        self.decisions = SimpleNamespace(
            create=self._create_decision,
        )

    def _create_decision(self, **kwargs: Any) -> Any:
        self.decision_calls.append(kwargs)
        if self._decision_responses:
            entry = self._decision_responses.pop(0)
            if isinstance(entry, Exception):
                raise entry
            probs = entry
        else:
            probs = {
                "is_actionable_deal": 0.95,
                "is_target_category": 0.95,
                "is_personal_chatter_or_review": 0.05,
            }
        return SimpleNamespace(
            answers={k: SimpleNamespace(noul=v, confidence=0.95) for k, v in probs.items()}
        )

    def _generate_content(self, **kwargs: Any) -> Any:
        self.calls.append(kwargs)
        parsed = self._responses.pop(0) if self._responses else None
        return SimpleNamespace(parsed=parsed, text=self._text_reply)

    def _embed_content(self, **kwargs: Any) -> Any:
        self.embed_calls.append(kwargs)
        raw_contents = kwargs.get("contents")
        texts = raw_contents if isinstance(raw_contents, list) else [str(raw_contents)]
        if self._embed_fn is not None:
            vectors = [list(self._embed_fn(str(t))) for t in texts]
        elif self._embed_responses:
            vectors = self._embed_responses.pop(0)
        else:
            vectors = [[1.0, 0.0, 0.0, 0.0] for _ in texts]
        return SimpleNamespace(embeddings=[SimpleNamespace(values=v) for v in vectors])


@pytest.fixture
def test_settings() -> Settings:
    return get_settings().model_copy(
        update={
            "aws_region": "ap-northeast-2",
            "ingest_api_key": "test-key",
            "discord_webhook_url": "https://discord.com/api/webhooks/test/token",
            "allowed_discord_guild_ids": "guild-1",
        }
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
def discord() -> FakeDiscord:
    return FakeDiscord()
