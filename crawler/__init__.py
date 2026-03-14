"""
crawler/__init__.py - 크롤러 패키지 초기화

크롤러 모듈을 임포트하여 CrawlerRegistry에 자동 등록합니다.
"""

from .base import BaseCrawler, CrawlerRegistry  # noqa: F401

# 크롤러 모듈 임포트 → @CrawlerRegistry.register 데코레이터로 자동 등록
from . import dcinside  # noqa: F401
