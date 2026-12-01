"""공통 Gemini API 클라이언트 래퍼 (지연 초기화 · v1beta · SDK 내장 HttpRetryOptions)."""

from __future__ import annotations

import logging
from typing import Any, TypeVar

from google import genai
from google.genai import types

from shared.config import Settings, get_settings

logger = logging.getLogger(__name__)

T = TypeVar("T")


class GeminiClient:
    """refiner · filter_learner · chat_agent가 공용으로 사용하는 Gemini 호출 래퍼."""

    def __init__(self, settings: Settings | None = None, client: Any | None = None):
        self.settings = settings or get_settings()
        self._client = client

    def _get_client(self) -> Any:
        if self._client is None:
            if not self.settings.google_api_key:
                raise ValueError("GOOGLE_API_KEY 환경변수가 설정되지 않았습니다.")
            self._client = genai.Client(
                api_key=self.settings.google_api_key,
                http_options=types.HttpOptions(
                    api_version="v1beta",
                    retry_options=types.HttpRetryOptions(
                        attempts=4,
                        initial_delay=2.0,
                        exp_base=2.0,
                        http_status_codes=[429, 503],
                    ),
                ),
            )
        return self._client

    def generate_structured(
        self,
        *,
        contents: Any,
        system_instruction: str,
        response_schema: type[T],
        log_tag: str,
        model: str | None = None,
    ) -> T:
        """JSON Structured Output(thinking_budget=0)을 호출합니다."""
        _ = log_tag
        client = self._get_client()
        config = types.GenerateContentConfig(
            system_instruction=system_instruction,
            response_mime_type="application/json",
            response_schema=response_schema,
            temperature=0.0,
            thinking_config=types.ThinkingConfig(thinking_budget=0),
        )
        target_model = model or self.settings.gemini_model
        response = client.models.generate_content(model=target_model, contents=contents, config=config)
        if getattr(response, "parsed", None) is not None:
            return response.parsed
        return response_schema.model_validate_json(response.text)  # type: ignore[attr-defined]
