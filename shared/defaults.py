"""수집기(Edge)와 백엔드(DB)가 공유하는 기본 시드 설정 (단일 진실 공급원)."""

from __future__ import annotations

from typing import Any

# crawl_sources 테이블 초기 시드 및 --dry-run 오프라인 폴백용 기본 수집 소스
DEFAULT_CRAWL_SOURCES: tuple[dict[str, Any], ...] = (
    {
        "source_id": "dc_chicken",
        "source_type": "dcinside",
        "name": "디시 치킨 갤러리",
        "enabled": True,
        "max_pages": 20,
        "refresh_hours": 6,
        "max_lookback_hours": 168,
        "max_details_per_run": 60,
        "max_comments": 10,
        "max_images": 3,
        "config": {
            "gallery_id": "chicken",
            "gallery_type": "major",
        },
    },
    {
        "source_id": "naver_cafe",
        "source_type": "naver_cafe",
        "name": "네이버 카페 정가거부",
        "enabled": True,
        "max_pages": 10,
        "refresh_hours": 6,
        "max_lookback_hours": 168,
        "max_details_per_run": 60,
        "max_comments": 10,
        "max_images": 3,
        "config": {
            "club_id": "30786704",
            "menu_ids": ["21", "75", "9", "31", "33", "20"],
            "per_page": 30,
        },
    },
)
