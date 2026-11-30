"""수집기(Edge)와 백엔드(DB/Prefilter)가 공유하는 기본 시드 설정 (단일 진실 공급원)."""

from __future__ import annotations

from typing import Any

# 1차 필터 기본 차단 규칙: (키워드, 사유)
DEFAULT_BLOCK_RULES: tuple[tuple[str, str], ...] = (
    ("OX 퀴즈", "앱테크 퀴즈 정답 글"),
    ("퀴즈 정답", "앱테크 퀴즈 정답 글"),
    ("클릭 적립", "네이버페이/앱테크 클릭 적립 글"),
    ("출석 체크 적립", "앱테크 출석 적립 글"),
    ("알뜰폰 요금제", "통신사/알뜰폰 비먹거리 글"),
    ("통신사 번호이동", "통신사/알뜰폰 비먹거리 글"),
)

DEFAULT_BLOCK_KEYWORDS: tuple[str, ...] = tuple(keyword for keyword, _ in DEFAULT_BLOCK_RULES)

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
