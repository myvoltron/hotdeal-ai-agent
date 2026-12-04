"""환경변수 기반 애플리케이션 설정(AWS 서버리스 · 로컬 Edge 수집기 공용) 및 시각/로깅 유틸."""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from typing import Any

from pydantic import field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

KST = timezone(timedelta(hours=9))


def now_kst() -> datetime:
    """현재 한국 시각(KST)을 반환합니다."""
    return datetime.now(KST)


def now_kst_iso() -> str:
    """현재 한국 시각을 ISO-8601 문자열로 반환합니다."""
    return now_kst().isoformat(timespec="seconds")


def parse_iso_kst(iso_str: str | None) -> datetime | None:
    """ISO-8601 문자열을 KST aware datetime으로 변환합니다."""
    if not iso_str:
        return None
    try:
        dt = datetime.fromisoformat(str(iso_str).replace("Z", "+00:00"))
        return dt.replace(tzinfo=KST) if dt.tzinfo is None else dt.astimezone(KST)
    except ValueError:
        return None


def configure_logging(level: int = logging.INFO) -> None:
    """Lambda · 수집기 · CLI 공용 로깅 포맷 및 레벨을 설정합니다."""
    logging.basicConfig(
        level=level,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    logging.getLogger().setLevel(level)
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)


DEFAULT_GEMINI_MODEL = "gemini-2.5-flash-lite"
DEFAULT_NVIDIA_BASE_URL = "https://integrate.api.nvidia.com/v1"
DEFAULT_NVIDIA_MODEL = "nvidia/nemotron-3.5-super-vl-120b-a12b"


class Settings(BaseSettings):
    """환경변수 및 `.env` 기반 애플리케이션 설정 싱글톤."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        frozen=True,
        str_strip_whitespace=True,
    )

    # AWS / DynamoDB
    aws_region: str = "ap-northeast-2"
    posts_table: str = "posts"
    deals_table: str = "deals"
    filter_rules_table: str = "filter_rules"
    crawl_sources_table: str = "crawl_sources"

    # Ingest API (로컬 Edge 수집기 <-> AWS API Gateway)
    ingest_api_url: str = ""
    ingest_api_key: str = ""

    # LLM (NVIDIA Build 1순위 + Gemini 폴백)
    google_api_key: str = ""
    gemini_model: str = DEFAULT_GEMINI_MODEL
    gemini_chat_model: str = ""
    nvidia_api_key: str = ""
    nvidia_base_url: str = DEFAULT_NVIDIA_BASE_URL
    nvidia_model: str = DEFAULT_NVIDIA_MODEL

    # Discord
    discord_webhook_url: str = ""
    discord_public_key: str = ""
    allowed_discord_guild_ids: str = ""

    # Briefing (임계치)
    briefing_threshold: int = 5

    @field_validator("briefing_threshold", mode="before")
    @classmethod
    def _empty_threshold_to_default(cls, value: Any) -> Any:
        if isinstance(value, str) and not value.strip():
            return 5
        return value

    @model_validator(mode="after")
    def _apply_model_defaults(self) -> Settings:
        if not self.gemini_model:
            object.__setattr__(self, "gemini_model", DEFAULT_GEMINI_MODEL)
        if not self.gemini_chat_model:
            object.__setattr__(self, "gemini_chat_model", self.gemini_model)
        if not self.nvidia_base_url:
            object.__setattr__(self, "nvidia_base_url", DEFAULT_NVIDIA_BASE_URL)
        if not self.nvidia_model:
            object.__setattr__(self, "nvidia_model", DEFAULT_NVIDIA_MODEL)
        return self

    @property
    def nvidia_enabled(self) -> bool:
        return bool(self.nvidia_api_key and self.nvidia_model.lower() != "off")


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """환경변수를 읽어 Settings 싱글톤을 반환합니다."""
    return Settings()
