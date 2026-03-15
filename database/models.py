"""
models.py - SQLAlchemy ORM 모델 정의

database.py에서 분리된 데이터베이스 테이블 정의 모듈입니다.
"""

from sqlalchemy import (
    Column, Integer, BigInteger, String, Boolean, DateTime,
    ForeignKey, Index
)
from sqlalchemy.orm import declarative_base, relationship
from sqlalchemy.sql import func
from sqlalchemy.dialects.mysql import JSON, MEDIUMTEXT, TEXT

Base = declarative_base()

class CrawlSource(Base):
    __tablename__ = "crawl_sources"
    __table_args__ = (
        Index("unique_source", "source_type", "source_id", unique=True),
        {'mysql_engine': 'InnoDB', 'mysql_charset': 'utf8mb4', 'mysql_collate': 'utf8mb4_unicode_ci'}
    )
    
    id = Column(Integer, primary_key=True, autoincrement=True)
    source_type = Column(String(50), nullable=False)
    source_id = Column(String(100), nullable=False)
    name = Column(String(200))
    is_active = Column(Boolean, default=True)
    
    # 스케줄링 & 크롤링 정책
    cron_schedule = Column(String(100), default="*/10 * * * *")
    original_cron_schedule = Column(String(100), nullable=True) # 동적 변경 전 원래 cron 패턴
    chunk = Column(Integer, default=3) # 한 번에 크롤링할 페이지 수 (기본 3페이지)
    duplicate_threshold = Column(Integer, default=20) # 스케줄 늘림을 판단할 중복 게시글 한계선
    
    config = Column(JSON)
    last_crawled_at = Column(DateTime)
    created_at = Column(DateTime, server_default=func.now())
    updated_at = Column(DateTime, server_default=func.now(), onupdate=func.now())

class Post(Base):
    __tablename__ = "posts"
    __table_args__ = (
        Index("unique_post", "source_type", "source_id", "post_no", unique=True),
        Index("idx_source", "source_type", "source_id"),
        Index("idx_crawled", "crawled_at"),
        Index("idx_scored", "is_scored"),
        {'mysql_engine': 'InnoDB', 'mysql_charset': 'utf8mb4', 'mysql_collate': 'utf8mb4_unicode_ci'}
    )
    
    id = Column(Integer, primary_key=True, autoincrement=True)
    source_type = Column(String(50), nullable=False)
    source_id = Column(String(100), nullable=False)
    post_no = Column(String(50), nullable=False)
    title = Column(String(500))
    author = Column(String(100))
    content = Column(MEDIUMTEXT)
    created_at = Column(String(50))
    view_count = Column(Integer, default=0)
    comment_count = Column(Integer, default=0)
    recommend_count = Column(Integer, default=0)
    is_scored = Column(Boolean, default=False)
    level = Column(Integer, default=0)
    is_reported = Column(Boolean, default=False)
    crawled_at = Column(DateTime, server_default=func.now())

class UserKeyword(Base):
    __tablename__ = "user_keywords"
    __table_args__ = (
        Index("unique_keyword", "chat_id", "keyword", unique=True),
        Index("idx_chat", "chat_id"),
        {'mysql_engine': 'InnoDB', 'mysql_charset': 'utf8mb4', 'mysql_collate': 'utf8mb4_unicode_ci'}
    )

    id = Column(Integer, primary_key=True, autoincrement=True)
    chat_id = Column(BigInteger, nullable=False)
    keyword = Column(String(100), nullable=False)
    created_at = Column(DateTime, server_default=func.now())

class Report(Base):
    __tablename__ = "reports"
    __table_args__ = (
        {'mysql_engine': 'InnoDB', 'mysql_charset': 'utf8mb4', 'mysql_collate': 'utf8mb4_unicode_ci'}
    )

    id = Column(Integer, primary_key=True, autoincrement=True)
    report_content = Column(TEXT, nullable=False)
    deal_count = Column(Integer, default=0)
    status = Column(String(20), default="pending")  # pending, sent
    created_at = Column(DateTime, server_default=func.now())
