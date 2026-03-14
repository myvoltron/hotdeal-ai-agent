"""
crawler/base.py - 크롤러 추상화 레이어

모든 커뮤니티 크롤러의 베이스 클래스와 레지스트리를 정의합니다.
워터마크(Watermark) 스캔 방식으로 증분 크롤링을 수행합니다.
"""

import time
import random
import logging
from abc import ABC, abstractmethod

import requests
from bs4 import BeautifulSoup

logger = logging.getLogger(__name__)


# 공용 요청 헤더
DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "ko-KR,ko;q=0.9,en-US;q=0.8,en;q=0.7",
}

# 워터마크 스캔 시 최대 페이지 제한 (무한 루프 방지)
MAX_SCAN_PAGES = 50


class BaseCrawler(ABC):
    """
    모든 커뮤니티 크롤러의 추상 베이스 클래스.

    워터마크(Watermark) 스캔 방식:
    1. DB에서 마지막으로 저장된 게시글 ID(last_saved_id)를 가져옴
    2. 1페이지부터 목록을 파싱하며, post_id > last_saved_id인 글만 수집
    3. post_id <= last_saved_id인 글을 만나면 즉시 중단
    4. 해당 페이지 내에서 워터마크에 도달하지 못하면 다음 페이지로 계속

    새로운 커뮤니티를 지원하려면:
    1. source_type 클래스 변수 정의
    2. parse_list_page() 메서드 구현
    3. (선택) fetch_post_detail() 메서드 구현
    """

    source_type: str = ""  # 서브클래스에서 오버라이드

    def __init__(self):
        self.session = requests.Session()
        self.session.headers.update(DEFAULT_HEADERS)

    # ── 공통 유틸리티 ─────────────────────────────────────────────

    def request_page(self, url, extra_headers=None, max_retries=3):
        """
        페이지를 요청하고 BeautifulSoup 객체를 반환합니다.
        공통 재시도 로직을 포함합니다.
        """
        headers = {**self.session.headers, **(extra_headers or {})}
        for attempt in range(max_retries):
            try:
                response = self.session.get(url, headers=headers, timeout=10)
                response.raise_for_status()
                return BeautifulSoup(response.text, "lxml")
            except requests.RequestException as e:
                logger.warning(
                    f"요청 실패 (시도 {attempt + 1}/{max_retries}): {url} - {e}"
                )
                if attempt < max_retries - 1:
                    time.sleep(2 * (attempt + 1))
        logger.error(f"요청 최종 실패: {url}")
        return None

    @staticmethod
    def delay(min_sec=1.0, max_sec=3.0):
        """요청 간 랜덤 딜레이를 적용합니다 (차단 회피)."""
        time.sleep(random.uniform(min_sec, max_sec))

    # ── 워터마크 스캔 크롤링 (핵심 로직) ──────────────────────────

    def crawl(self, source_config: dict, last_saved_id: int = 0) -> list[dict]:
        """
        워터마크 스캔 방식으로 크롤링을 수행합니다.

        Args:
            source_config: DB의 crawl_sources.config JSON 설정.
            last_saved_id: DB에 마지막으로 저장된 게시글 ID.
                           0이면 전체 스캔 (max_pages 제한 적용).

        Returns:
            list[dict]: 새로 수집된 게시글 리스트 (최신순).
        """
        max_pages = source_config.get("max_pages", MAX_SCAN_PAGES)
        crawl_content = source_config.get("crawl_content", False)
        new_posts = []
        hit_watermark = False

        logger.info(
            f"🔍 워터마크 스캔 시작: [{self.source_type}] "
            f"last_saved_id={last_saved_id}"
        )

        for page in range(1, max_pages + 1):
            logger.info(f"📄 페이지 {page} 파싱 중...")

            # 서브클래스가 구현한 페이지 파싱
            page_posts = self.parse_list_page(page, source_config)

            if not page_posts:
                logger.info(f"  📭 페이지 {page}: 게시글 없음 → 스캔 종료")
                break

            for post in page_posts:
                current_id = int(post["post_no"])

                if current_id > last_saved_id:
                    # 새 글 → 수집
                    new_posts.append(post)
                else:
                    # 워터마크 도달 → 즉시 중단
                    logger.info(
                        f"  🏁 워터마크 도달: post_no={current_id} "
                        f"<= last_saved_id={last_saved_id} → 스캔 종료"
                    )
                    hit_watermark = True
                    break

            if hit_watermark:
                break

            # 다음 페이지로 넘어가기 전 딜레이
            logger.info(
                f"  📄 페이지 {page} 완료: {len(page_posts)}개 확인, "
                f"워터마크 미도달 → 다음 페이지"
            )
            self.delay(1.0, 3.0)

        # 초기 상태(last_saved_id=0)에서 전체 스캔한 경우 알림
        if last_saved_id == 0 and not hit_watermark:
            logger.info(
                f"  ℹ️  초기 스캔: {max_pages}페이지까지 수집 완료 "
                f"(last_saved_id=0)"
            )

        # (선택) 본문 상세 크롤링
        if crawl_content and new_posts:
            logger.info(f"📝 상세 페이지 크롤링 시작 ({len(new_posts)}개)")
            for i, post in enumerate(new_posts):
                detail = self.fetch_post_detail(post["post_no"], source_config)
                if detail:
                    post.update(detail)

                if (i + 1) % 10 == 0:
                    logger.info(f"  📊 상세 크롤링 진행: {i + 1}/{len(new_posts)}")

                self.delay(1.0, 3.0)

        logger.info(
            f"✅ 워터마크 스캔 완료: 새 게시글 {len(new_posts)}개 수집 "
            f"(워터마크 {'도달' if hit_watermark else '미도달'})"
        )
        return new_posts

    # ── 서브클래스 구현 필수 ──────────────────────────────────────

    @abstractmethod
    def parse_list_page(self, page: int, source_config: dict) -> list[dict]:
        """
        게시판 목록의 특정 페이지를 파싱하여 게시글 리스트를 반환합니다.

        반환되는 게시글은 **위에서 아래 순서**(최신 → 오래된 순)로 정렬되어야 합니다.
        이 순서가 워터마크 스캔의 정확성을 보장합니다.

        Args:
            page: 페이지 번호 (1부터 시작)
            source_config: 소스별 설정 딕셔너리

        Returns:
            list[dict]: 게시글 딕셔너리 리스트. 각 항목에 최소한:
                - post_no (int): 게시글 고유 번호 (숫자, 증가하는 값)
                - title (str): 제목
                - author (str): 작성자
                - created_at (str): 작성 시각
                - view_count (int): 조회수
        """
        pass

    def fetch_post_detail(self, post_no: int, source_config: dict) -> dict | None:
        """
        게시글 상세 페이지를 크롤링하여 추가 정보를 반환합니다.
        (선택적 구현 — 기본 구현은 None 반환)

        Args:
            post_no: 게시글 번호
            source_config: 소스별 설정

        Returns:
            dict: {'content': str, ...} 추가 상세 정보, 또는 None
        """
        return None


class CrawlerRegistry:
    """
    크롤러 클래스 레지스트리.
    source_type 문자열로 해당 크롤러 인스턴스를 조회할 수 있습니다.
    """

    _crawlers: dict[str, type[BaseCrawler]] = {}

    @classmethod
    def register(cls, crawler_class: type[BaseCrawler]):
        """크롤러 클래스를 레지스트리에 등록합니다."""
        if not crawler_class.source_type:
            raise ValueError(f"{crawler_class.__name__}에 source_type이 정의되지 않았습니다")
        cls._crawlers[crawler_class.source_type] = crawler_class
        logger.debug(f"크롤러 등록: {crawler_class.source_type} → {crawler_class.__name__}")
        return crawler_class

    @classmethod
    def get(cls, source_type: str) -> BaseCrawler:
        """source_type에 해당하는 크롤러 인스턴스를 반환합니다."""
        crawler_class = cls._crawlers.get(source_type)
        if not crawler_class:
            available = ", ".join(cls._crawlers.keys()) or "없음"
            raise ValueError(
                f"지원되지 않는 source_type: '{source_type}' "
                f"(사용 가능: {available})"
            )
        return crawler_class()

    @classmethod
    def get_available_types(cls) -> list[str]:
        """등록된 모든 source_type 목록을 반환합니다."""
        return list(cls._crawlers.keys())
