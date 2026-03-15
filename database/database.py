"""
database.py - SQLAlchemy ORM 데이터베이스 관리 모듈

핫딜 크롤러에서 사용하는 모든 DB 작업을 처리합니다.
"""

import json
import os
from datetime import datetime
from dotenv import load_dotenv

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.sql import func
from sqlalchemy.dialects.mysql import insert

from .models import Base, CrawlSource, Post, UserKeyword, Report

import urllib.parse
load_dotenv()

MYSQL_HOST = os.getenv("MYSQL_HOST", "localhost")
MYSQL_PORT = os.getenv("MYSQL_PORT", "3306")
MYSQL_USER = urllib.parse.quote_plus(os.getenv("MYSQL_USER", "root"))
MYSQL_PASSWORD = urllib.parse.quote_plus(os.getenv("MYSQL_PASSWORD", ""))
MYSQL_DATABASE = os.getenv("MYSQL_DATABASE", "hotdeal")

DATABASE_URL = f"mysql+pymysql://{MYSQL_USER}:{MYSQL_PASSWORD}@{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DATABASE}?charset=utf8mb4"
SERVER_URL = f"mysql+pymysql://{MYSQL_USER}:{MYSQL_PASSWORD}@{MYSQL_HOST}:{MYSQL_PORT}/?charset=utf8mb4"

engine = create_engine(DATABASE_URL, pool_recycle=3600, pool_pre_ping=True, echo=False)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)

# ── 초기화 기능 ──────────────────────────────────────────────────

def create_database_if_not_exists():
    from sqlalchemy import text
    temp_engine = create_engine(SERVER_URL, isolation_level="AUTOCOMMIT")
    with temp_engine.connect() as conn:
        conn.execute(text(
            f"CREATE DATABASE IF NOT EXISTS `{MYSQL_DATABASE}` "
            f"DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci"
        ))
    print(f"Database '{MYSQL_DATABASE}' checked/created successfully")

def create_tables():
    Base.metadata.create_all(bind=engine)
    print("Tables created successfully (SQLAlchemy)")

# ── 소스 관리 ──────────────────────────────────────────────────

def get_active_sources():
    with SessionLocal() as db:
        sources = db.query(CrawlSource).filter(CrawlSource.is_active == True).order_by(CrawlSource.id).all()
        result = []
        for s in sources:
            source_dict = s.__dict__.copy()
            source_dict.pop('_sa_instance_state', None)
            if isinstance(source_dict.get('config'), str):
                try:
                    source_dict['config'] = json.loads(source_dict['config'])
                except:
                    source_dict['config'] = {}
            elif source_dict.get('config') is None:
                source_dict['config'] = {}
            result.append(source_dict)
        return result

def add_source(source_type, source_id, name=None, cron_schedule="*/10 * * * *", config=None):
    with SessionLocal() as db:
        stmt = insert(CrawlSource).values(
            source_type=source_type,
            source_id=source_id,
            name=name,
            cron_schedule=cron_schedule,
            config=config or {}
        )
        stmt = stmt.on_duplicate_key_update(
            name=stmt.inserted.name,
            cron_schedule=stmt.inserted.cron_schedule,
            config=stmt.inserted.config
        )
        result = db.execute(stmt)
        db.commit()
        if result.rowcount > 0:
            print(f"  Added source: [{source_type}] {source_id} ({name or 'No name'})")
        else:
            print(f"  Source already exists/updated: [{source_type}] {source_id}")

def update_source_cron(source_id_str, new_cron, original_cron=None):
    """
    크롤링 주기 동적 변경: 중복 게시글이 많거나 적어질 때 호출합니다.
    (source_id_str은 crawl_sources.source_id)
    """
    with SessionLocal() as db:
        source = db.query(CrawlSource).filter_by(source_id=source_id_str).first()
        if source:
            source.cron_schedule = new_cron
            if original_cron is not None:
                source.original_cron_schedule = original_cron
            db.commit()

def update_source_last_crawled(source_type, source_id):
    with SessionLocal() as db:
        source = db.query(CrawlSource).filter_by(source_type=source_type, source_id=source_id).first()
        if source:
            source.last_crawled_at = func.now()
            db.commit()

# ── 게시글 저장 ──────────────────────────────────────────────────

def insert_posts_bulk(source_type, source_id, posts_data):
    """
    게시글을 DB에 upsert 하고, 중복(이미 DB에 똑같은 post_no가 있던) 게시글의 갯수를 반환합니다.
    """
    if not posts_data:
        return 0
    
    with SessionLocal() as db:
        # DB에 이미 존재하는 post_no 목록 파악하여 중복 게시글 개수를 셉니다.
        post_nos = [str(p.get("post_no", "")) for p in posts_data if p.get("post_no")]
        existing_posts = db.query(Post.post_no).filter(
            Post.source_type == source_type,
            Post.source_id == source_id,
            Post.post_no.in_(post_nos)
        ).all()
        existing_post_nos = {p.post_no for p in existing_posts}
        duplicates = len(existing_post_nos)

        values_to_insert = []
        for p in posts_data:
            pn = str(p.get("post_no", ""))
            values_to_insert.append({
                "source_type": source_type,
                "source_id": source_id,
                "post_no": pn,
                "title": p.get("title"),
                "author": p.get("author"),
                "content": p.get("content"),
                "created_at": p.get("created_at"),
                "view_count": p.get("view_count", 0),
                "comment_count": p.get("comment_count", 0),
                "recommend_count": p.get("recommend_count", 0),
            })
            
        stmt = insert(Post).values(values_to_insert)
        stmt = stmt.on_duplicate_key_update(
            title=stmt.inserted.title,
            author=stmt.inserted.author,
            content=stmt.inserted.content,
            view_count=stmt.inserted.view_count,
            comment_count=stmt.inserted.comment_count,
            recommend_count=stmt.inserted.recommend_count,
            crawled_at=func.now()
        )
        db.execute(stmt)
        db.commit()
        
        print(f"  Saved {len(posts_data)} posts (Upsert). Duplicates detected: {duplicates}")
        return duplicates


# ── 파이프라인 (ETL 채점) ──────────────────────────────────────────────

def get_unscored_posts(limit=10):
    with SessionLocal() as db:
        posts = db.query(Post).filter(Post.is_scored == False).order_by(Post.id.asc()).limit(limit).all()
        return [
            {
                "id": p.id, "source_type": p.source_type, "source_id": p.source_id,
                "post_no": p.post_no, "title": p.title, "content": p.content
            } for p in posts
        ]

def update_post_scores(scored_results):
    """
    scored_results: list of dict [{"post_id": int, "level": int}]
    """
    if not scored_results: return
    with SessionLocal() as db:
        for result in scored_results:
            post_id = result["post_id"]
            level = result["level"]
            db.query(Post).filter(Post.id == post_id).update({"is_scored": True, "level": level}, synchronize_session=False)
        db.commit()


# ── 키워드 관리 (텔레그램 알림) ─────────────────────────────────────

def add_keyword(chat_id, keyword):
    with SessionLocal() as db:
        stmt = insert(UserKeyword).values(chat_id=chat_id, keyword=keyword).prefix_with('IGNORE')
        result = db.execute(stmt)
        db.commit()
        return result.rowcount > 0

def remove_keyword(chat_id, keyword):
    with SessionLocal() as db:
        result = db.query(UserKeyword).filter_by(chat_id=chat_id, keyword=keyword).delete()
        db.commit()
        return result > 0

def get_keywords_by_chat(chat_id):
    with SessionLocal() as db:
        return [k.keyword for k in db.query(UserKeyword).filter_by(chat_id=chat_id).order_by(UserKeyword.keyword).all()]

def get_all_keywords_with_chat_ids():
    with SessionLocal() as db:
        keywords = db.query(UserKeyword).all()
        result = {}
        for k in keywords:
            if k.keyword not in result:
                result[k.keyword] = []
            result[k.keyword].append(k.chat_id)
        return result

# ── 리포트 & 핫딜 검색 ───────────────────────────────────────────

def get_unreported_hotdeals():
    with SessionLocal() as db:
        posts = db.query(Post).filter(Post.level >= 2, Post.is_reported == False).order_by(Post.crawled_at.asc()).all()
        return [
            {
                "id": p.id, "title": p.title, "content": p.content,
                "created_at": p.created_at, "level": p.level
            } for p in posts
        ]

def mark_posts_reported(post_ids):
    if not post_ids: return
    with SessionLocal() as db:
        db.query(Post).filter(Post.id.in_(post_ids)).update({"is_reported": True}, synchronize_session=False)
        db.commit()

def insert_pending_report(report_content, deal_count):
    with SessionLocal() as db:
        r = Report(report_content=report_content, deal_count=deal_count, status="pending")
        db.add(r)
        db.commit()
        db.refresh(r)
        return r.id

def get_pending_reports():
    with SessionLocal() as db:
        reports = db.query(Report).filter(Report.status == "pending").order_by(Report.id.asc()).all()
        return [
            {
                "id": r.id, "report_content": r.report_content, "deal_count": r.deal_count
            } for r in reports
        ]

def mark_report_sent(report_id):
    with SessionLocal() as db:
        db.query(Report).filter(Report.id == report_id).update({"status": "sent"}, synchronize_session=False)
        db.commit()

def search_deals(query, limit=10):
    with SessionLocal() as db:
        posts = db.query(Post).filter(
            Post.level >= 2,
            ((Post.title.like(f"%{query}%")) | (Post.content.like(f"%{query}%")))
        ).order_by(Post.crawled_at.desc()).limit(limit).all()
        return [
            {
                "id": p.id, "title": p.title, "created_at": p.created_at, "level": p.level
            } for p in posts
        ]
