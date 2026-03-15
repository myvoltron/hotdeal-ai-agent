"""
main.py - 핫딜 크롤러 메인 실행 스크립트

Usage:
    # DB의 모든 활성 소스 크롤링 (1회)
    python main.py
"""

import logging
import signal
import sys

from database.database import (
    create_database_if_not_exists,
    create_tables,
    add_source,
    get_active_sources,
    insert_posts_bulk,
    update_source_last_crawled,
    update_source_cron,
)
from crawler import CrawlerRegistry

from apscheduler.schedulers.blocking import BlockingScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger

# 전역 스케줄러 인스턴스 (동적 스케줄링 용)
scheduler = None

# 새로 추가된 파이프라인
from pipeline.scoring import run_scoring_pipeline
from pipeline.report import generate_and_queue_report

logger = logging.getLogger(__name__)


def setup_logging(verbose=False):
    """로깅을 설정합니다."""
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


def init_db():
    """데이터베이스 및 테이블을 초기화합니다."""
    print("Initializing database...")
    create_database_if_not_exists()
    create_tables()

    # default source
    add_source(
        source_type="dcinside",
        source_id="chicken",
        name="치킨 갤러리",
        cron_schedule="*/10 * * * *",
        config={
            "gallery_id": "chicken",
            "gallery_type": "major",
            "pages": 5,
            "crawl_content": False,
        },
    )


def _slow_down_cron(cron_expr):
    """'*/10 * * * *' -> '*/20 * * * *' 형식으로 간단히 주기를 늦춤."""
    parts = cron_expr.strip().split()
    if parts[0].startswith("*/"):
        try:
            mins = int(parts[0][2:])
            new_mins = min(60, mins * 2)  # 2배로 늘리되 최대 60분 (사실 60이면 0이 됨)
            if new_mins >= 60:
                parts[0] = "0" # 정시
                parts[1] = "*/2" # 2시간 마다로 변경
            else:
                parts[0] = f"*/{new_mins}"
            return " ".join(parts)
        except:
            pass
    return "*/30 * * * *" # 기본적으로 30분으로 늦춤

def run_crawl_source(source):
    """가장 최근 N 페이지(chunk)에 닿을 때까지 크롤링함."""
    global scheduler
    
    source_type = source["source_type"]
    source_id = source["source_id"]
    config = source.get("config", {})
    chunk = source.get("chunk", 3)
    duplicate_threshold = source.get("duplicate_threshold", 20)
    original_cron = source.get("original_cron_schedule")
    current_cron = source.get("cron_schedule", "*/10 * * * *")

    # config에 source_id를 기본으로 포함 (크롤러에서 활용)
    if "gallery_id" not in config and source_type == "dcinside":
        config["gallery_id"] = source_id

    print(
        f"\n Crawl started: [{source_type}] {source_id} "
        f"({source.get('name', '')}) | chunk: {chunk} pages"
    )

    try:
        crawler = CrawlerRegistry.get(source_type)
        posts = crawler.crawl(config, chunk=chunk)

        if posts:
            duplicates = insert_posts_bulk(source_type, source_id, posts)
            update_source_last_crawled(source_type, source_id)
            print(f"Collected {len(posts)} new posts (Found {duplicates} duplicates)")
            
            # 동적 스케줄링 로직
            job_id = f"{source_type}_{source_id}"
            
            if duplicates >= duplicate_threshold:
                if not original_cron:
                    original_cron = current_cron
                
                new_cron = _slow_down_cron(current_cron)
                if current_cron != new_cron:
                    update_source_cron(source_id, new_cron, original_cron)
                    source["cron_schedule"] = new_cron
                    source["original_cron_schedule"] = original_cron
                    
                    if scheduler and scheduler.get_job(job_id):
                        scheduler.reschedule_job(job_id, trigger=CronTrigger(**_parse_cron(new_cron)))
                        print(f"Extending crawl interval due to many duplicates ({duplicates}): {current_cron} -> {new_cron}")
            else:
                if original_cron and current_cron != original_cron:
                    update_source_cron(source_id, original_cron, original_cron)
                    source["cron_schedule"] = original_cron
                    
                    if scheduler and scheduler.get_job(job_id):
                        scheduler.reschedule_job(job_id, trigger=CronTrigger(**_parse_cron(original_cron)))
                        print(f"Restoring crawl interval due to new posts (duplicates {duplicates}): -> {original_cron}")
        else:
            print(f"No new posts: [{source_type}] {source_id}")

        return len(posts)

    except ValueError as e:
        logger.error(f"Crawler error: {e}")
        return 0
    except Exception as e:
        logger.error(f"Crawling failed: [{source_type}] {source_id} - {e}")
        return 0


def run_crawl_all():
    """DB에 등록된 모든 활성 소스를 크롤링합니다."""
    sources = get_active_sources()

    if not sources:
        print("No active sources found.")
        return

    print(f"\nStarted crawling {len(sources)} active sources")
    print("=" * 60)

    total = 0
    for source in sources:
        total += run_crawl_source(source)

    print("\n" + "=" * 60)
    print(f"Crawl completed! Total {total} posts saved")


def _parse_cron(cron_expr):
    """cron 표현식을 APScheduler CronTrigger 파라미터로 파싱합니다."""
    parts = cron_expr.strip().split()
    if len(parts) != 5:
        raise ValueError(
            f"잘못된 cron 표현식: '{cron_expr}' (5개 필드 필요: 분 시 일 월 요일)"
        )
    return {
        "minute": parts[0],
        "hour": parts[1],
        "day": parts[2],
        "month": parts[3],
        "day_of_week": parts[4],
    }


def start_scheduler():
    global scheduler
    sources = get_active_sources()
    scheduler = BlockingScheduler()

    # 텔레그램 봇 시작 (별도 스레드)
    try:
        from bot.telegram_bot import start_bot_in_thread, process_report_queue

        start_bot_in_thread()
        print("Telegram bot started (Background thread)")
    except Exception as e:
        logger.warning(f"Failed to start Telegram bot (Check TELEGRAM_BOT_TOKEN): {e}")
        process_report_queue = None

    # 즉시 1회 실행 (크롤링 → 채점 파이프라인) production 레벨에선 주석처리 권장
    print("Running initial crawl...")
    run_crawl_all()
    print("\nRunning initial scoring pipeline...")
    run_scoring_pipeline()

    # 소스별 개별 cron 크롤링 작업 등록
    print("\nRegistering schedules...")
    for source in sources:
        cron_expr = source.get("cron_schedule", "*/10 * * * *")
        job_id = f"{source['source_type']}_{source['source_id']}"

        try:
            cron_params = _parse_cron(cron_expr)
            scheduler.add_job(
                run_crawl_source,
                trigger=CronTrigger(**cron_params),
                args=[source],
                id=job_id,
                name=f"[{source['source_type']}] {source.get('name', source['source_id'])}",
                replace_existing=True,
            )
            print(f"Registered crawl {job_id}: cron '{cron_expr}'")
        except Exception as e:
            logger.error(f"Failed to register schedule ({job_id}): {e}")

    # 1차 + 2차 채점 파이프라인 스케줄 등록 (5분 간격)
    scheduler.add_job(
        run_scoring_pipeline,
        trigger=IntervalTrigger(minutes=5),
        id="pipeline_scoring",
        name="hotdeal scoring pipeline (batch)",
        replace_existing=True,
    )

    # 2시간 정기 마크다운 리포트 스케줄 등록
    scheduler.add_job(
        generate_and_queue_report,
        trigger=IntervalTrigger(hours=2),
        id="report_generator",
        name="hotdeal markdown report generator",
        replace_existing=True,
    )
        
    # 텔레그램 큐 프로세서 (1분 간격)
    if process_report_queue:
        scheduler.add_job(
            process_report_queue,
            trigger=IntervalTrigger(minutes=1),
            id="telegram_queue_processor",
            name="telegram async queue processor",
            replace_existing=True,
        )

    # 종료 시그널 처리
    def signal_handler(signum, frame):
        print("\n\nShutting down scheduler...")
        scheduler.shutdown(wait=False)
        sys.exit(0)

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    print("\nScheduler started! (Crawling + Pipeline + Bot + Report)")
    print(" Press Ctrl+C to exit.\n")

    try:
        scheduler.start()
    except (KeyboardInterrupt, SystemExit):
        print("\nScheduler has been shut down.")


def main():
    setup_logging(False)

    init_db()

    start_scheduler()


if __name__ == "__main__":
    main()
