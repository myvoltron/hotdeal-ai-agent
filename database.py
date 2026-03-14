"""
database.py - MySQL 데이터베이스 연결 및 테이블 관리 모듈

핫딜 크롤러에서 사용하는 모든 DB 작업을 처리합니다.
- crawl_sources 테이블: 크롤링 대상 소스 관리 (디시인사이드, 뽐뿌, 네이버 카페 등)
- posts 테이블: 크롤링된 게시글 저장
"""

import json
import os
import pymysql
from dotenv import load_dotenv

load_dotenv()


def get_connection():
    """MySQL 연결을 반환합니다."""
    return pymysql.connect(
        host=os.getenv("MYSQL_HOST", "localhost"),
        port=int(os.getenv("MYSQL_PORT", 3306)),
        user=os.getenv("MYSQL_USER", "root"),
        password=os.getenv("MYSQL_PASSWORD", ""),
        database=os.getenv("MYSQL_DATABASE", "hotdeal"),
        charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor,
        autocommit=True,
    )


def create_database_if_not_exists():
    """데이터베이스가 없으면 생성합니다."""
    conn = pymysql.connect(
        host=os.getenv("MYSQL_HOST", "localhost"),
        port=int(os.getenv("MYSQL_PORT", 3306)),
        user=os.getenv("MYSQL_USER", "root"),
        password=os.getenv("MYSQL_PASSWORD", ""),
        charset="utf8mb4",
        autocommit=True,
    )
    db_name = os.getenv("MYSQL_DATABASE", "hotdeal")
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                f"CREATE DATABASE IF NOT EXISTS `{db_name}` "
                f"DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci"
            )
            print(f"✅ 데이터베이스 '{db_name}' 확인/생성 완료")
    finally:
        conn.close()


def create_tables():
    """필요한 테이블을 생성합니다."""
    conn = get_connection()
    try:
        with conn.cursor() as cursor:
            # 크롤링 소스 관리 테이블
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS crawl_sources (
                    id INT AUTO_INCREMENT PRIMARY KEY,
                    source_type VARCHAR(50) NOT NULL COMMENT '커뮤니티 유형 (dcinside, ppomppu, naver_cafe 등)',
                    source_id VARCHAR(100) NOT NULL COMMENT '소스 식별자 (갤러리 ID, 게시판 ID 등)',
                    name VARCHAR(200) COMMENT '표시 이름',
                    is_active TINYINT(1) DEFAULT 1 COMMENT '크롤링 활성화 여부',
                    cron_schedule VARCHAR(100) DEFAULT '*/10 * * * *' COMMENT 'cron 표현식 (분 시 일 월 요일)',
                    config JSON COMMENT '소스별 설정 (pages, gallery_type 등)',
                    latest_id BIGINT DEFAULT 0 COMMENT '마지막으로 수집한 게시글 ID (워터마크)',
                    last_crawled_at DATETIME COMMENT '마지막 크롤링 시각',
                    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
                    updated_at DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
                    UNIQUE KEY unique_source (source_type, source_id)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """)

            # 게시글 테이블
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS posts (
                    id INT AUTO_INCREMENT PRIMARY KEY,
                    source_type VARCHAR(50) NOT NULL COMMENT '커뮤니티 유형',
                    source_id VARCHAR(100) NOT NULL COMMENT '소스 식별자',
                    post_no VARCHAR(50) NOT NULL COMMENT '게시글 번호',
                    title VARCHAR(500) COMMENT '제목',
                    author VARCHAR(100) COMMENT '작성자',
                    content MEDIUMTEXT COMMENT '본문 내용',
                    created_at VARCHAR(50) COMMENT '작성 시각',
                    view_count INT DEFAULT 0 COMMENT '조회수',
                    comment_count INT DEFAULT 0 COMMENT '댓글수',
                    recommend_count INT DEFAULT 0 COMMENT '추천수',
                    is_analyzed TINYINT(1) DEFAULT 0 COMMENT 'AI 분석 완료 여부',
                    crawled_at DATETIME DEFAULT CURRENT_TIMESTAMP COMMENT '크롤링 시각',
                    UNIQUE KEY unique_post (source_type, source_id, post_no),
                    INDEX idx_source (source_type, source_id),
                    INDEX idx_crawled (crawled_at),
                    INDEX idx_analyzed (is_analyzed)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """)

            # AI 정제 할인 정보 테이블
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS deals (
                    id INT AUTO_INCREMENT PRIMARY KEY,
                    raw_post_id INT NOT NULL COMMENT '원본 게시글 ID (posts.id FK)',
                    product_name VARCHAR(500) NOT NULL COMMENT '상품명',
                    original_price VARCHAR(100) COMMENT '원가 (Nullable)',
                    discount_price VARCHAR(100) COMMENT '할인가 (Nullable)',
                    discount_condition VARCHAR(500) COMMENT '할인 조건 (Nullable)',
                    summary TEXT COMMENT 'AI 요약',
                    is_reported TINYINT(1) DEFAULT 0 COMMENT '정기 리포트 발송 여부',
                    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
                    FOREIGN KEY (raw_post_id) REFERENCES posts(id) ON DELETE CASCADE,
                    INDEX idx_raw_post (raw_post_id),
                    INDEX idx_reported (is_reported)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """)

            # 사용자 키워드 테이블 (텔레그램 알림)
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS user_keywords (
                    id INT AUTO_INCREMENT PRIMARY KEY,
                    chat_id BIGINT NOT NULL COMMENT '텔레그램 채팅 ID',
                    keyword VARCHAR(100) NOT NULL COMMENT '알림 키워드',
                    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
                    UNIQUE KEY unique_keyword (chat_id, keyword),
                    INDEX idx_chat (chat_id)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """)

            # LLM 브리핑 리포트 테이블
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS reports (
                    id INT AUTO_INCREMENT PRIMARY KEY,
                    report_content TEXT NOT NULL COMMENT 'LLM 생성 마크다운 브리핑',
                    deal_count INT DEFAULT 0 COMMENT '포함된 딜 수',
                    created_at DATETIME DEFAULT CURRENT_TIMESTAMP
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """)

            print("✅ 테이블 생성 완료 (crawl_sources, posts, deals, user_keywords, reports)")
    finally:
        conn.close()


# ── 소스 관리 ──────────────────────────────────────────────────


def get_active_sources():
    """활성화된 크롤링 소스 목록을 반환합니다."""
    conn = get_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                "SELECT * FROM crawl_sources WHERE is_active = 1 ORDER BY id"
            )
            sources = cursor.fetchall()
            # config JSON 파싱
            for s in sources:
                if isinstance(s["config"], str):
                    s["config"] = json.loads(s["config"]) if s["config"] else {}
                elif s["config"] is None:
                    s["config"] = {}
            return sources
    finally:
        conn.close()


def get_all_sources():
    """모든 크롤링 소스 목록을 반환합니다 (비활성 포함)."""
    conn = get_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute("SELECT * FROM crawl_sources ORDER BY id")
            sources = cursor.fetchall()
            for s in sources:
                if isinstance(s["config"], str):
                    s["config"] = json.loads(s["config"]) if s["config"] else {}
                elif s["config"] is None:
                    s["config"] = {}
            return sources
    finally:
        conn.close()


def add_source(source_type, source_id, name=None, cron_schedule="*/10 * * * *", config=None):
    """
    크롤링 소스를 추가합니다. 이미 존재하면 무시합니다.

    Args:
        source_type: 커뮤니티 유형 (dcinside, ppomppu 등)
        source_id: 소스 식별자 (갤러리 ID 등)
        name: 표시 이름
        cron_schedule: cron 표현식 (기본: 10분마다)
        config: 소스별 설정 딕셔너리
    """
    conn = get_connection()
    config_json = json.dumps(config or {}, ensure_ascii=False)
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                """
                INSERT IGNORE INTO crawl_sources (source_type, source_id, name, cron_schedule, config)
                VALUES (%s, %s, %s, %s, %s)
                """,
                (source_type, source_id, name, cron_schedule, config_json),
            )
            if cursor.rowcount > 0:
                print(f"  ➕ 소스 추가: [{source_type}] {source_id} ({name or '이름 없음'})")
            else:
                print(f"  ℹ️  소스 이미 존재: [{source_type}] {source_id}")
    finally:
        conn.close()


def update_source_last_crawled(source_type, source_id):
    """소스의 마지막 크롤링 시각을 업데이트합니다."""
    conn = get_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                "UPDATE crawl_sources SET last_crawled_at = NOW() "
                "WHERE source_type = %s AND source_id = %s",
                (source_type, source_id),
            )
    finally:
        conn.close()


# ── 게시글 저장 ──────────────────────────────────────────────────


def insert_posts_bulk(source_type, source_id, posts_data):
    """
    게시글을 일괄 저장하고, crawl_sources.latest_id를 업데이트합니다.
    """
    if not posts_data:
        return

    conn = get_connection()
    try:
        with conn.cursor() as cursor:
            # 게시글 UPSERT
            for post in posts_data:
                cursor.execute(
                    """
                    INSERT INTO posts (source_type, source_id, post_no, title, author, content,
                                       created_at, view_count, comment_count, recommend_count)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON DUPLICATE KEY UPDATE
                        title = VALUES(title),
                        author = VALUES(author),
                        content = VALUES(content),
                        view_count = VALUES(view_count),
                        comment_count = VALUES(comment_count),
                        recommend_count = VALUES(recommend_count),
                        crawled_at = NOW()
                    """,
                    (
                        source_type,
                        source_id,
                        str(post.get("post_no", "")),
                        post.get("title"),
                        post.get("author"),
                        post.get("content"),
                        post.get("created_at"),
                        post.get("view_count", 0),
                        post.get("comment_count", 0),
                        post.get("recommend_count", 0),
                    ),
                )

            # 수집된 게시글 중 가장 큰 post_no로 latest_id 업데이트
            max_post_no = max(int(p["post_no"]) for p in posts_data)
            cursor.execute(
                """
                UPDATE crawl_sources
                SET latest_id = GREATEST(latest_id, %s)
                WHERE source_type = %s AND source_id = %s
                """,
                (max_post_no, source_type, source_id),
            )

        print(f"  💾 {len(posts_data)}개 게시글 저장 완료 (latest_id → {max_post_no})")
    finally:
        conn.close()


# ── 파이프라인 (ETL) ──────────────────────────────────────────────


def get_unanalyzed_posts(limit=50):
    """분석되지 않은 게시글을 가져옵니다."""
    conn = get_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                """
                SELECT id, source_type, source_id, post_no, title, content
                FROM posts
                WHERE is_analyzed = 0
                ORDER BY id ASC
                LIMIT %s
                """,
                (limit,),
            )
            return cursor.fetchall()
    finally:
        conn.close()


def mark_post_analyzed(post_id):
    """게시글을 분석 완료로 표시합니다."""
    conn = get_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                "UPDATE posts SET is_analyzed = 1 WHERE id = %s",
                (post_id,),
            )
    finally:
        conn.close()


def insert_deal(raw_post_id, product_name, original_price, discount_price, discount_condition, summary):
    """AI가 추출한 할인 정보를 deals 테이블에 저장합니다. 생성된 deal_id를 반환합니다."""
    conn = get_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO deals (raw_post_id, product_name, original_price,
                                   discount_price, discount_condition, summary)
                VALUES (%s, %s, %s, %s, %s, %s)
                """,
                (raw_post_id, product_name, original_price, discount_price,
                 discount_condition, summary),
            )
            return cursor.lastrowid
    finally:
        conn.close()


# ── 키워드 관리 (텔레그램 알림) ─────────────────────────────────────


def add_keyword(chat_id, keyword):
    """키워드를 등록합니다. 이미 존재하면 False 반환."""
    conn = get_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                "INSERT IGNORE INTO user_keywords (chat_id, keyword) VALUES (%s, %s)",
                (chat_id, keyword),
            )
            return cursor.rowcount > 0
    finally:
        conn.close()


def remove_keyword(chat_id, keyword):
    """키워드를 제거합니다. 제거 성공 여부를 반환."""
    conn = get_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                "DELETE FROM user_keywords WHERE chat_id = %s AND keyword = %s",
                (chat_id, keyword),
            )
            return cursor.rowcount > 0
    finally:
        conn.close()


def get_keywords_by_chat(chat_id):
    """특정 채팅의 키워드 목록을 반환합니다."""
    conn = get_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                "SELECT keyword FROM user_keywords WHERE chat_id = %s ORDER BY keyword",
                (chat_id,),
            )
            return [row["keyword"] for row in cursor.fetchall()]
    finally:
        conn.close()


def get_all_keywords_with_chat_ids():
    """모든 키워드와 해당 chat_id를 반환합니다. {keyword: [chat_id1, chat_id2, ...]} 형태."""
    conn = get_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute("SELECT chat_id, keyword FROM user_keywords")
            result = {}
            for row in cursor.fetchall():
                kw = row["keyword"]
                if kw not in result:
                    result[kw] = []
                result[kw].append(row["chat_id"])
            return result
    finally:
        conn.close()


# ── 리포트 & 딜 검색 ───────────────────────────────────────────


def get_unreported_deals():
    """아직 리포트되지 않은 딜을 가져옵니다."""
    conn = get_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                """
                SELECT id, product_name, original_price, discount_price,
                       discount_condition, summary, created_at
                FROM deals
                WHERE is_reported = 0
                ORDER BY created_at ASC
                """
            )
            return cursor.fetchall()
    finally:
        conn.close()


def mark_deals_reported(deal_ids):
    """딜들을 리포트 완료로 표시합니다."""
    if not deal_ids:
        return
    conn = get_connection()
    try:
        with conn.cursor() as cursor:
            placeholders = ",".join(["%s"] * len(deal_ids))
            cursor.execute(
                f"UPDATE deals SET is_reported = 1 WHERE id IN ({placeholders})",
                deal_ids,
            )
    finally:
        conn.close()


def insert_report(report_content, deal_count):
    """LLM 생성 브리핑 리포트를 저장합니다."""
    conn = get_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                "INSERT INTO reports (report_content, deal_count) VALUES (%s, %s)",
                (report_content, deal_count),
            )
            return cursor.lastrowid
    finally:
        conn.close()


def search_deals(query, limit=10):
    """딜을 키워드로 검색합니다 (상품명 + 요약에서 LIKE 검색)."""
    conn = get_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                """
                SELECT id, product_name, original_price, discount_price,
                       discount_condition, summary, created_at
                FROM deals
                WHERE product_name LIKE %s OR summary LIKE %s
                ORDER BY created_at DESC
                LIMIT %s
                """,
                (f"%{query}%", f"%{query}%", limit),
            )
            return cursor.fetchall()
    finally:
        conn.close()
