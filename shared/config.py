"""환경변수 기반 애플리케이션 설정(AWS 서버리스 · 로컬 Edge 수집기 공용) 및 시각/로깅 유틸."""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from functools import lru_cache

from dotenv import load_dotenv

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


def _env_str(name: str, default: str = "") -> str:
    return os.getenv(name, default).strip()


def _parse_optional_int(value: str | None) -> int | None:
    if not value or not value.strip():
        return None
    try:
        return int(value.strip())
    except ValueError:
        return None


def _env_int(name: str, default: int) -> int:
    parsed = _parse_optional_int(os.getenv(name))
    return default if parsed is None else parsed


@dataclass(frozen=True)
class Settings:
    # AWS / DynamoDB
    aws_region: str
    posts_table: str
    deals_table: str
    filter_rules_table: str
    crawl_sources_table: str

    # Ingest API (로컬 Edge 수집기 <-> AWS API Gateway)
    ingest_api_url: str
    ingest_api_key: str

    # Gemini
    google_api_key: str
    gemini_model: str
    gemini_chat_model: str

    # Telegram
    telegram_bot_token: str
    telegram_chat_id: int | None

    # Briefing (임계치)
    briefing_threshold: int


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """환경변수를 읽어 Settings 싱글톤을 반환합니다."""
    load_dotenv()

    chat_id_raw = os.getenv("TELEGRAM_CHAT_ID") or os.getenv("TELEGRAM_ADMIN_CHAT_ID")
    gemini_model = _env_str("GEMINI_MODEL", "gemini-2.5-flash-lite")

    return Settings(
        aws_region=_env_str("AWS_REGION", "ap-northeast-2"),
        posts_table=_env_str("POSTS_TABLE", "posts"),
        deals_table=_env_str("DEALS_TABLE", "deals"),
        filter_rules_table=_env_str("FILTER_RULES_TABLE", "filter_rules"),
        crawl_sources_table=_env_str("CRAWL_SOURCES_TABLE", "crawl_sources"),
        ingest_api_url=_env_str("INGEST_API_URL"),
        ingest_api_key=_env_str("INGEST_API_KEY"),
        google_api_key=_env_str("GOOGLE_API_KEY"),
        gemini_model=gemini_model,
        gemini_chat_model=_env_str("GEMINI_CHAT_MODEL") or gemini_model,
        telegram_bot_token=_env_str("TELEGRAM_BOT_TOKEN"),
        telegram_chat_id=_parse_optional_int(chat_id_raw),
        briefing_threshold=_env_int("BRIEFING_THRESHOLD", 5),
    )
