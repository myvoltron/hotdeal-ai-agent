"""공통 Gemini API 클라이언트 래퍼 (지연 초기화 · v1beta · SDK 내장 HttpRetryOptions)."""

from __future__ import annotations

import base64
import logging
from collections.abc import Sequence
from typing import Any, TypeVar

from google import genai
from google.genai import types

from shared.config import Settings, get_settings
from shared.schemas import EncodedImage

logger = logging.getLogger(__name__)

T = TypeVar("T")


class GeminiClient:
    """refiner · chat_agent가 공용으로 사용하는 Gemini 폴백/호출 래퍼."""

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

    @staticmethod
    def _build_contents(prompt: str, images: Sequence[EncodedImage]) -> Any:
        if not images:
            return prompt
        contents: list[Any] = [prompt]
        for img in images[:3]:
            try:
                raw_bytes = base64.b64decode(img.data_b64)
                contents.append(types.Part.from_bytes(data=raw_bytes, mime_type=img.mime_type))
            except Exception as exc:
                logger.warning("Skipping invalid encoded image: %s", exc)
        return contents

    def generate_structured(
        self,
        *,
        prompt: str,
        system_instruction: str,
        response_schema: type[T],
        log_tag: str,
        images: Sequence[EncodedImage] = (),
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
        contents = self._build_contents(prompt, images)
        response = client.models.generate_content(model=target_model, contents=contents, config=config)
        if getattr(response, "parsed", None) is not None:
            return response.parsed
        return response_schema.model_validate_json(response.text)  # type: ignore[attr-defined]
