"""공통 Gemini API 클라이언트 래퍼 (지연 초기화 · Structured Output · 일시 오류 지수 백오프 재시도)."""

from __future__ import annotations

import logging
import time
from typing import Any, TypeVar

from google import genai
from google.genai import types

from shared.config import Settings, get_settings

logger = logging.getLogger(__name__)

T = TypeVar("T")
_RETRYABLE_TOKENS = ("429", "resource_exhausted", "rate limit", "503", "unavailable")


def _is_retryable_error(exc: Exception) -> bool:
    msg = str(exc).lower()
    return any(token in msg for token in _RETRYABLE_TOKENS)


class GeminiClient:
    """refiner · filter_learner · chat_agent가 공용으로 사용하는 Gemini 호출 래퍼."""

    def __init__(self, settings: Settings | None = None, client: Any | None = None):
        self.settings = settings or get_settings()
        self._client = client

    def _get_client(self) -> Any:
        if self._client is None:
            if not self.settings.google_api_key:
                raise ValueError("GOOGLE_API_KEY 환경변수가 설정되지 않았습니다.")
            self._client = genai.Client(api_key=self.settings.google_api_key)
        return self._client

    def generate_structured(
        self,
        *,
        contents: Any,
        system_instruction: str,
        response_schema: type[T],
        log_tag: str,
        model: str | None = None,
        max_retries: int = 3,
    ) -> T:
        """JSON Structured Output(thinking_budget=0)을 호출하며 429/503 일시 오류 시 지수 백오프 재시도합니다."""
        client = self._get_client()
        config = types.GenerateContentConfig(
            system_instruction=system_instruction,
            response_mime_type="application/json",
            response_schema=response_schema,
            temperature=0.0,
            thinking_config=types.ThinkingConfig(thinking_budget=0),
        )
        target_model = model or self.settings.gemini_model

        for attempt in range(max_retries + 1):
            try:
                response = client.models.generate_content(model=target_model, contents=contents, config=config)
                if getattr(response, "parsed", None) is not None:
                    return response.parsed
                return response_schema.model_validate_json(response.text)  # type: ignore[attr-defined]
            except Exception as exc:
                if attempt < max_retries and _is_retryable_error(exc):
                    backoff = 2.0 * (2**attempt)
                    logger.warning(
                        "Gemini transient error (%s, attempt %d/%d), retrying in %.1fs: %s",
                        log_tag,
                        attempt + 1,
                        max_retries,
                        backoff,
                        exc,
                    )
                    time.sleep(backoff)
                    continue
                raise
        raise RuntimeError(f"Unreachable retry state for {log_tag}")

    def generate_with_tools(
        self,
        *,
        contents: Any,
        system_instruction: str,
        tools: list[Any],
        model: str | None = None,
        temperature: float = 0.2,
    ) -> str:
        """Tool Calling 기반 대화형 응답을 생성합니다."""
        client = self._get_client()
        response = client.models.generate_content(
            model=model or self.settings.gemini_chat_model,
            contents=contents,
            config=types.GenerateContentConfig(
                system_instruction=system_instruction,
                tools=tools,
                temperature=temperature,
            ),
        )
        return (response.text or "").strip()
