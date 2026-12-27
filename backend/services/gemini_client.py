"""공통 Gemini API 클라이언트 래퍼 (지연 초기화 · v1beta · SDK 내장 HttpRetryOptions)."""

from __future__ import annotations

import base64
import logging
from collections.abc import Sequence
from itertools import batched
from typing import Any, TypeVar

from google import genai
from google.genai import types

from shared.config import Settings, get_settings
from shared.schemas import EncodedImage

logger = logging.getLogger(__name__)

T = TypeVar("T")


def _build_thinking_config(model: str, thinking_level: str) -> types.ThinkingConfig:
    if model.strip().lower().startswith("gemini-2.5"):
        return types.ThinkingConfig(thinking_budget=0)
    return types.ThinkingConfig(thinking_level=thinking_level)  # type: ignore[arg-type]


class GeminiClient:
    """refiner · chat_agent가 공용으로 사용하는 Gemini 호출 래퍼."""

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
        images: Sequence[EncodedImage] = (),
        model: str | None = None,
        thinking_level: str = "minimal",
    ) -> T:
        """JSON Structured Output을 호출합니다 (2.5는 budget=0, 3.x+는 thinking_level 적용)."""
        client = self._get_client()
        target_model = model or self.settings.gemini_model
        config = types.GenerateContentConfig(
            system_instruction=system_instruction,
            response_mime_type="application/json",
            response_schema=response_schema,
            temperature=0.0,
            thinking_config=_build_thinking_config(target_model, thinking_level),
        )
        contents = self._build_contents(prompt, images)
        response = client.models.generate_content(model=target_model, contents=contents, config=config)
        if getattr(response, "parsed", None) is not None:
            return response.parsed
        return response_schema.model_validate_json(response.text)  # type: ignore[attr-defined]

    def embed_texts(
        self,
        texts: Sequence[str],
        *,
        model: str | None = None,
        output_dimensionality: int | None = None,
    ) -> list[list[float]]:
        """텍스트 목록을 배치(최대 100건)로 임베딩해 float 리스트 목록으로 반환합니다."""
        if not texts:
            return []
        client = self._get_client()
        target_model = model or self.settings.gemini_embedding_model
        dim = output_dimensionality or self.settings.gemini_embedding_dim
        use_task_type = "embedding-001" in target_model.lower()

        vectors: list[list[float]] = []
        for batch in batched(texts, 100):
            if use_task_type:
                contents = list(batch)
                config = types.EmbedContentConfig(task_type="SEMANTIC_SIMILARITY", output_dimensionality=dim)
            else:
                contents = [f"task: sentence similarity | query: {t}" for t in batch]
                config = types.EmbedContentConfig(output_dimensionality=dim)

            response = client.models.embed_content(model=target_model, contents=contents, config=config)
            for emb in getattr(response, "embeddings", None) or []:
                vectors.append(list(emb.values))

        if len(vectors) != len(texts):
            raise RuntimeError(f"Embedding count mismatch: expected {len(texts)}, got {len(vectors)}")
        return vectors
