"""통합 LLM 클라이언트 (NVIDIA Build 1순위 + Gemini 자동 폴백 + 2변수 인메모리 서킷브레이커)."""

from __future__ import annotations

import copy
import json
import logging
import re
import time
from collections.abc import Callable, Sequence
from typing import Any, TypeVar

import httpx
from pydantic import BaseModel

from backend.services.gemini_client import GeminiClient
from shared.config import Settings, get_settings
from shared.schemas import EncodedImage

logger = logging.getLogger(__name__)

T = TypeVar("T", bound=BaseModel)

DEFAULT_NVIDIA_TIMEOUT_SECONDS = 45.0
DEFAULT_NVIDIA_RETRY_DELAY_SECONDS = 1.5
HARD_FAILURE_STATUS_CODES = frozenset({404, 410})
RETRYABLE_STATUS_CODES = frozenset({429, 503})
HARD_FAILURE_COOLDOWN_SECONDS = 600.0
TRANSIENT_FAILURE_THRESHOLD = 3
TRANSIENT_FAILURE_COOLDOWN_SECONDS = 180.0

# 컨테이너 warm 재사용 동안 유지되는 호환 모드 캐시 & 2변수 서킷브레이커
_MODE_CACHE: dict[str, str] = {}
_cb_cooldown_until: float = 0.0
_cb_consecutive_failures: int = 0


def reset_nvidia_runtime_state() -> None:
    """단위 테스트 및 런타임 초기화용 NVIDIA 호환 모드/서킷브레이커 캐시 초기화."""
    global _cb_cooldown_until, _cb_consecutive_failures
    _MODE_CACHE.clear()
    _cb_cooldown_until = 0.0
    _cb_consecutive_failures = 0


def sanitize_snippet(text: str, api_key: str, limit: int = 300) -> str:
    """로그/예외 출력 전 공백 정리 및 API 키 마스킹."""
    cleaned = " ".join(str(text).split())[:limit]
    return cleaned.replace(api_key, "***") if api_key else cleaned


def normalize_strict_schema(schema: dict[str, Any]) -> dict[str, Any]:
    """Pydantic JSON Schema를 OpenAI strict `json_schema` 규격으로 정규화합니다."""

    def _visit(node: Any) -> Any:
        if isinstance(node, list):
            return [_visit(item) for item in node]
        if not isinstance(node, dict):
            return node
        if "$ref" in node:
            return {"$ref": node["$ref"]}

        out: dict[str, Any] = {key: _visit(val) for key, val in node.items()}
        if out.get("type") == "object" and isinstance(out.get("properties"), dict):
            out["additionalProperties"] = False
            out["required"] = list(out["properties"].keys())
        return out

    return _visit(copy.deepcopy(schema))


def _build_user_content(prompt: str, images: Sequence[EncodedImage]) -> str | list[dict[str, Any]]:
    if not images:
        return prompt
    return [
        {"type": "text", "text": prompt},
        *[
            {"type": "image_url", "image_url": {"url": f"data:{img.mime_type};base64,{img.data_b64}"}}
            for img in images[:3]
        ],
    ]


def _extract_message_text(data: dict[str, Any]) -> str:
    choices = data.get("choices") or []
    if not choices:
        return ""
    content = (choices[0].get("message") or {}).get("content")
    if isinstance(content, list):
        return "".join(
            str(part.get("text", ""))
            for part in content
            if isinstance(part, dict) and (part.get("type") == "text" or "text" in part)
        )
    return str(content or "")


def _extract_json_text(raw: str) -> str:
    text = re.sub(r"<think>.*?</think>", "", raw.strip(), flags=re.DOTALL).strip()
    fence = re.match(r"^```(?:json)?\s*\n?(.*?)\n?```\s*$", text, flags=re.DOTALL | re.IGNORECASE)
    if fence:
        text = fence.group(1).strip()
    if not text.startswith("{"):
        start = text.find("{")
        end = text.rfind("}")
        if 0 <= start < end:
            text = text[start : end + 1]
    return text


class NvidiaApiError(RuntimeError):
    """NVIDIA Build API 호출/응답 파싱 오류 (HTTP 상태 코드 포함)."""

    def __init__(self, message: str, *, status_code: int | None = None):
        super().__init__(message)
        self.status_code = status_code


class NvidiaClient:
    """NVIDIA Build OpenAI-호환 Chat Completions 클라이언트."""

    def __init__(
        self,
        settings: Settings | None = None,
        *,
        http_client: httpx.Client | None = None,
        retry_delay: float = DEFAULT_NVIDIA_RETRY_DELAY_SECONDS,
        sleep_fn: Callable[[float], None] = time.sleep,
    ):
        self.settings = settings or get_settings()
        self._http_client = http_client
        self._retry_delay = retry_delay
        self._sleep = sleep_fn

    def _get_http_client(self) -> httpx.Client:
        if self._http_client is None:
            self._http_client = httpx.Client(
                timeout=httpx.Timeout(DEFAULT_NVIDIA_TIMEOUT_SECONDS, connect=10.0),
            )
        return self._http_client

    @staticmethod
    def _candidate_modes(target_model: str, *, enable_thinking: bool) -> list[str]:
        modes = (
            ["json_schema+thinking", "json_object"]
            if enable_thinking
            else ["json_schema+no_thinking", "json_schema", "json_object"]
        )
        cache_key = f"{target_model}:thinking" if enable_thinking else target_model
        cached = _MODE_CACHE.get(cache_key)
        if cached in modes:
            return modes[modes.index(cached) :]
        return modes

    @staticmethod
    def _build_payload(
        *,
        model: str,
        mode: str,
        system_instruction: str,
        user_content: str | list[dict[str, Any]],
        schema_name: str,
        strict_schema: dict[str, Any],
    ) -> dict[str, Any]:
        sys_prompt = system_instruction
        if mode == "json_object":
            schema_json = json.dumps(strict_schema, ensure_ascii=False)
            sys_prompt = f"{system_instruction}\n\n반드시 아래 JSON Schema에 맞는 JSON 객체만 반환해:\n{schema_json}"
            response_format: dict[str, Any] = {"type": "json_object"}
        else:
            response_format = {
                "type": "json_schema",
                "json_schema": {"name": schema_name, "strict": True, "schema": strict_schema},
            }

        payload: dict[str, Any] = {
            "model": model,
            "messages": [
                {"role": "system", "content": sys_prompt},
                {"role": "user", "content": user_content},
            ],
            "temperature": 0.0,
            "max_tokens": 2048,
            "response_format": response_format,
        }
        if mode == "json_schema+no_thinking":
            payload["chat_template_kwargs"] = {"enable_thinking": False}
        return payload

    def _post_with_single_retry(
        self,
        url: str,
        headers: dict[str, str],
        payload: dict[str, Any],
        api_key: str,
    ) -> httpx.Response:
        client = self._get_http_client()
        for attempt in range(2):
            try:
                resp = client.post(url, headers=headers, json=payload)
            except httpx.HTTPError as exc:
                raise NvidiaApiError(
                    f"NVIDIA request failed ({type(exc).__name__}): {sanitize_snippet(str(exc), api_key)}"
                ) from exc

            if resp.status_code in RETRYABLE_STATUS_CODES and attempt == 0:
                if self._retry_delay > 0:
                    self._sleep(self._retry_delay)
                continue
            return resp
        raise AssertionError("Unreachable")  # pragma: no cover

    def generate_structured_with_meta(
        self,
        *,
        prompt: str,
        system_instruction: str,
        response_schema: type[T],
        images: Sequence[EncodedImage] = (),
        model: str | None = None,
        enable_thinking: bool = False,
    ) -> tuple[T, str, dict[str, Any], float]:
        """NVIDIA Chat Completions로 JSON Structured Output을 생성하고 (결과, 모드, usage, 소요시간)을 반환합니다."""
        api_key = self.settings.nvidia_api_key
        if not api_key:
            raise ValueError("NVIDIA_API_KEY 환경변수가 설정되지 않았습니다.")

        target_model = (model or self.settings.nvidia_model).strip()
        url = f"{self.settings.nvidia_base_url.rstrip('/')}/chat/completions"
        headers = {
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        }
        strict_schema = normalize_strict_schema(response_schema.model_json_schema())
        user_content = _build_user_content(prompt, images)
        modes = self._candidate_modes(target_model, enable_thinking=enable_thinking)
        cache_key = f"{target_model}:thinking" if enable_thinking else target_model

        t0 = time.perf_counter()
        resp: httpx.Response | None = None
        used_mode = modes[0]
        for idx, mode in enumerate(modes):
            used_mode = mode
            payload = self._build_payload(
                model=target_model,
                mode=mode,
                system_instruction=system_instruction,
                user_content=user_content,
                schema_name=response_schema.__name__,
                strict_schema=strict_schema,
            )
            resp = self._post_with_single_retry(url, headers, payload, api_key)
            if resp.status_code in (400, 422) and idx < len(modes) - 1:
                continue
            break

        assert resp is not None
        elapsed = time.perf_counter() - t0
        if resp.status_code >= 400:
            raise NvidiaApiError(
                f"HTTP {resp.status_code}: {sanitize_snippet(resp.text, api_key)}",
                status_code=resp.status_code,
            )

        _MODE_CACHE[cache_key] = used_mode
        data = resp.json()
        raw_text = _extract_message_text(data)
        try:
            parsed = response_schema.model_validate_json(_extract_json_text(raw_text))
        except Exception as exc:
            raise NvidiaApiError(
                f"JSON 스키마 파싱 실패 ({type(exc).__name__}): {sanitize_snippet(raw_text, api_key, 400)}"
            ) from exc

        return parsed, used_mode, dict(data.get("usage") or {}), elapsed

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
        _ = log_tag
        parsed, _, _, _ = self.generate_structured_with_meta(
            prompt=prompt,
            system_instruction=system_instruction,
            response_schema=response_schema,
            images=images,
            model=model,
        )
        return parsed


class LlmClient:
    """NVIDIA Build 1순위 호출 + 장애/미설정/서킷브레이커 시 Gemini 자동 폴백 래퍼."""

    def __init__(
        self,
        settings: Settings | None = None,
        *,
        gemini_client: GeminiClient | None = None,
        genai_client: Any | None = None,
        nvidia_client: NvidiaClient | None = None,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.settings = settings or get_settings()
        self.gemini = gemini_client or GeminiClient(settings=self.settings, client=genai_client)
        self.nvidia = nvidia_client or NvidiaClient(settings=self.settings)
        self._clock = clock

    @property
    def active_model_label(self) -> str:
        if self.settings.nvidia_enabled:
            return f"{self.settings.nvidia_model} (fallback={self.settings.gemini_model})"
        return self.settings.gemini_model

    def _record_nvidia_success(self) -> None:
        global _cb_cooldown_until, _cb_consecutive_failures
        _cb_consecutive_failures = 0
        _cb_cooldown_until = 0.0

    def _record_nvidia_failure(self, exc: Exception, *, log_tag: str) -> None:
        global _cb_cooldown_until, _cb_consecutive_failures
        now = self._clock()
        status_code = getattr(exc, "status_code", None)
        masked = sanitize_snippet(str(exc), self.settings.nvidia_api_key)

        if status_code in HARD_FAILURE_STATUS_CODES:
            _cb_cooldown_until = now + HARD_FAILURE_COOLDOWN_SECONDS
            _cb_consecutive_failures = 0
            logger.warning(
                "NVIDIA model '%s' returned HTTP %s on %s; opening circuit for %ds and falling back to Gemini: %s",
                self.settings.nvidia_model,
                status_code,
                log_tag,
                int(HARD_FAILURE_COOLDOWN_SECONDS),
                masked,
            )
            return

        _cb_consecutive_failures += 1
        if _cb_consecutive_failures >= TRANSIENT_FAILURE_THRESHOLD:
            _cb_cooldown_until = now + TRANSIENT_FAILURE_COOLDOWN_SECONDS
            _cb_consecutive_failures = 0
            logger.warning(
                "NVIDIA failed %d consecutive times on %s; opening circuit for %ds and falling back to Gemini: %s",
                TRANSIENT_FAILURE_THRESHOLD,
                log_tag,
                int(TRANSIENT_FAILURE_COOLDOWN_SECONDS),
                masked,
            )
            return

        logger.warning(
            "NVIDIA call failed (%d/%d) on %s; falling back to Gemini: %s",
            _cb_consecutive_failures,
            TRANSIENT_FAILURE_THRESHOLD,
            log_tag,
            masked,
        )

    def generate_structured(
        self,
        *,
        prompt: str,
        system_instruction: str,
        response_schema: type[T],
        log_tag: str,
        images: Sequence[EncodedImage] = (),
        gemini_model: str | None = None,
    ) -> T:
        if self.settings.nvidia_enabled:
            if self._clock() < _cb_cooldown_until:
                logger.info("NVIDIA circuit open; routing %s directly to Gemini.", log_tag)
            else:
                try:
                    result = self.nvidia.generate_structured(
                        prompt=prompt,
                        system_instruction=system_instruction,
                        response_schema=response_schema,
                        log_tag=log_tag,
                        images=images,
                    )
                    self._record_nvidia_success()
                    return result
                except Exception as exc:
                    self._record_nvidia_failure(exc, log_tag=log_tag)

        return self.gemini.generate_structured(
            prompt=prompt,
            system_instruction=system_instruction,
            response_schema=response_schema,
            log_tag=log_tag,
            images=images,
            model=gemini_model,
        )
