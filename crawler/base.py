"""
crawler/base.py - 크롤러 추상화 레이어

모든 커뮤니티 크롤러의 베이스 클래스와 레지스트리를 정의합니다.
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


class BaseCrawler(ABC):
    """
    모든 커뮤니티 크롤러의 추상 베이스 클래스.

    가장 최신 N개 페이지를 크롤링하여 DB에 저장합니다.
    중복되는 게시글은 DB에 저장하지 않습니다. 만약 중복되는 게시글이 threshold 개수 이상 발견되면, 스케줄링 주기를 늘려서 속도를 늦춥니다. 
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
                    f"Request failed (attempt {attempt + 1}/{max_retries}): {url} - {e}"
                )
                if attempt < max_retries - 1:
                    time.sleep(2 * (attempt + 1))
        logger.error(f"Request finally failed: {url}")
        return None

    @staticmethod
    def delay(min_sec=1.0, max_sec=3.0):
        """요청 간 랜덤 딜레이를 적용합니다 (차단 회피)."""
        time.sleep(random.uniform(min_sec, max_sec))

    # ── 핵심 로직 ──────────────────────────

    def crawl(self, source_config: dict, chunk: int = 3) -> list[dict]:
        """
        주어진 설정과 chunk(크롤링할 페이지 수)를 바탕으로 크롤링을 수행합니다.
        
        Args:
            source_config: 소스 설정 딕셔너리
            chunk: 크롤링할 대상 페이지 수 (기본 3)
            
        Returns:
            list[dict]: 추출된 게시글 목록 (post_no, title, author, url 등)
        """
        new_posts = []

        logger.info(
            f"Crawling started: [{self.source_type}] chunk={chunk}"
        )

        for page in range(1, chunk + 1):
            logger.info(f"Parsing page {page}...")

            # 서브클래스가 구현한 페이지 파싱
            page_posts = self.parse_list_page(page, source_config)

            if not page_posts:
                logger.info(f"  Page {page}: No posts found → Scan stopped")
                break

            for post in page_posts:
                new_posts.append(post)

            # 다음 페이지로 넘어가기 전 딜레이
            if page < chunk:
                logger.info(
                    f"  Page {page} done: {len(page_posts)} checked, "
                    f"waiting for next page..."
                )
                self.delay(1.0, 3.0)

        crawl_content = source_config.get("crawl_content", True)
        if new_posts and crawl_content:
            logger.info(f"Fetching post details ({len(new_posts)} items)")
            for i, post in enumerate(new_posts):
                detail = self.fetch_post_detail(post["post_no"], source_config)
                if detail:
                    post.update(detail)

                if (i + 1) % 10 == 0:
                    logger.info(f"Fetching details progress: {i + 1}/{len(new_posts)}")

                self.delay(1.0, 3.0)

        logger.info(f"Scan complete: {len(new_posts)} new posts collected")
        return new_posts

    # ── 서브클래스 구현 필수 ──────────────────────────────────────

    @abstractmethod
    def parse_list_page(self, page: int, source_config: dict) -> list[dict]:
        """
        게시판 목록의 특정 페이지를 파싱하여 게시글 리스트를 반환합니다.

        반환되는 게시글은 **위에서 아래 순서**(최신 → 오래된 순)로 정렬되어야 합니다.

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
            raise ValueError(
                f"{crawler_class.__name__}에 source_type이 정의되지 않았습니다"
            )
        cls._crawlers[crawler_class.source_type] = crawler_class
        logger.debug(
            f"Crawler registered: {crawler_class.source_type} → {crawler_class.__name__}"
        )
        return crawler_class

    @classmethod
    def get(cls, source_type: str) -> BaseCrawler:
        """source_type에 해당하는 크롤러 인스턴스를 반환합니다."""
        crawler_class = cls._crawlers.get(source_type)
        if not crawler_class:
            available = ", ".join(cls._crawlers.keys()) or "없음"
            raise ValueError(
                f"Unsupported source_type: '{source_type}' (available: {available})"
            )
        return crawler_class()

    @classmethod
    def get_available_types(cls) -> list[str]:
        """등록된 모든 source_type 목록을 반환합니다."""
        return list(cls._crawlers.keys())
