"""
main.py - 핫딜 크롤러 메인 실행 스크립트

Usage:
    # DB의 모든 활성 소스 크롤링 (1회)
    python main.py

    # 스케줄링 모드 (DB의 cron_schedule에 따라 소스별 독립 스케줄링)
    python main.py --schedule

    # 소스 추가 (디시인사이드 치킨 갤러리, 10분마다)
    python main.py --add-source dcinside chicken --name "치킨 갤러리" --cron "*/10 * * * *"

    # 소스 추가 (디시인사이드 마이너 갤러리, 30분마다)
    python main.py --add-source dcinside somegallery --name "마이너 갤러리" \\
                   --cron "*/30 * * * *" --config '{"gallery_type":"minor","pages":3}'

    # 등록된 소스 목록 조회
    python main.py --list-sources

    # 특정 소스만 1회 크롤링
    python main.py --run-source dcinside chicken
"""

import argparse
import json
import logging
import signal
import sys

from database import (
    create_database_if_not_exists,
    create_tables,
    add_source,
    get_active_sources,
    get_all_sources,
    insert_posts_bulk,
    update_source_last_crawled,
)
from crawler import CrawlerRegistry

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
    print("🔧 데이터베이스 초기화 중...")
    create_database_if_not_exists()
    create_tables()

    # 기본 소스 등록 (디시인사이드 치킨 갤러리)
    add_source(
        source_type="dcinside",
        source_id="chicken",
        name="치킨 갤러리",
        cron_schedule="*/10 * * * *",
        config={"gallery_id": "chicken", "gallery_type": "major", "pages": 5, "crawl_content": False},
    )


def run_crawl_source(source):
    """단일 소스를 워터마크 스캔 방식으로 크롤링합니다."""
    source_type = source["source_type"]
    source_id = source["source_id"]
    config = source.get("config", {})

    # config에 source_id를 기본으로 포함 (크롤러에서 활용)
    if "gallery_id" not in config and source_type == "dcinside":
        config["gallery_id"] = source_id

    # crawl_sources.latest_id를 워터마크로 사용
    last_saved_id = int(source.get("latest_id", 0) or 0)

    print(
        f"\n🚀 크롤링 시작: [{source_type}] {source_id} "
        f"({source.get('name', '')}) | 워터마크: {last_saved_id}"
    )

    try:
        crawler = CrawlerRegistry.get(source_type)
        posts = crawler.crawl(config, last_saved_id=last_saved_id)

        if posts:
            insert_posts_bulk(source_type, source_id, posts)
            update_source_last_crawled(source_type, source_id)
            print(f"  🆕 새 게시글 {len(posts)}개 저장 완료")
        else:
            print(f"  ✅ 새 게시글 없음: [{source_type}] {source_id}")

        return len(posts)

    except ValueError as e:
        logger.error(f"❌ 크롤러 오류: {e}")
        return 0
    except Exception as e:
        logger.error(f"❌ 크롤링 실패: [{source_type}] {source_id} - {e}")
        return 0


def run_crawl_all():
    """DB에 등록된 모든 활성 소스를 크롤링합니다."""
    sources = get_active_sources()

    if not sources:
        print("⚠️  활성화된 소스가 없습니다.")
        print("   다음 명령으로 소스를 추가하세요:")
        print('   python main.py --add-source dcinside chicken --name "치킨 갤러리"')
        return

    print(f"\n📋 활성 소스 {len(sources)}개 크롤링 시작")
    print("=" * 60)

    total = 0
    for source in sources:
        total += run_crawl_source(source)

    print("\n" + "=" * 60)
    print(f"✅ 크롤링 완료! 총 {total}개 게시글 저장")


def _parse_cron(cron_expr):
    """cron 표현식을 APScheduler CronTrigger 파라미터로 파싱합니다."""
    parts = cron_expr.strip().split()
    if len(parts) != 5:
        raise ValueError(f"잘못된 cron 표현식: '{cron_expr}' (5개 필드 필요: 분 시 일 월 요일)")
    return {
        "minute": parts[0],
        "hour": parts[1],
        "day": parts[2],
        "month": parts[3],
        "day_of_week": parts[4],
    }


def start_scheduler():
    """크롤링 + 파이프라인 + 텔레그램 봇 + 2시간 리포트를 통합 실행합니다."""
    from apscheduler.schedulers.blocking import BlockingScheduler
    from apscheduler.triggers.cron import CronTrigger
    from apscheduler.triggers.interval import IntervalTrigger
    from pipeline import run_pipeline

    sources = get_active_sources()
    if not sources:
        print("⚠️  활성화된 소스가 없습니다. 소스를 먼저 추가하세요.")
        return

    scheduler = BlockingScheduler()

    # 텔레그램 봇 시작 (별도 스레드)
    try:
        from bot.telegram_bot import start_bot_in_thread, send_periodic_report
        start_bot_in_thread()
        print("🤖 텔레그램 봇 시작됨 (백그라운드 스레드)")
    except Exception as e:
        logger.warning(f"⚠️ 텔레그램 봇 시작 실패 (TELEGRAM_BOT_TOKEN 확인): {e}")
        send_periodic_report = None

    # 즉시 1회 실행 (크롤링 → 파이프라인)
    print("⏰ 초기 크롤링 실행 중...")
    run_crawl_all()
    print("\n🧠 초기 파이프라인 실행 중...")
    run_pipeline()

    # 소스별 개별 cron 크롤링 작업 등록
    print(f"\n📋 스케줄 등록 중...")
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
            print(f"  ✅ 크롤링 {job_id}: cron '{cron_expr}'")
        except Exception as e:
            logger.error(f"  ❌ 스케줄 등록 실패 ({job_id}): {e}")

    # 파이프라인 스케줄 등록 (5분 간격)
    scheduler.add_job(
        run_pipeline,
        trigger=IntervalTrigger(minutes=5),
        id="pipeline_etl",
        name="핫딜 ETL 파이프라인",
        replace_existing=True,
    )
    print("  ✅ 파이프라인: 5분 간격")

    # 2시간 정기 리포트 스케줄 등록
    if send_periodic_report:
        scheduler.add_job(
            send_periodic_report,
            trigger=IntervalTrigger(hours=2),
            id="periodic_report",
            name="2시간 핫딜 브리핑",
            replace_existing=True,
        )
        print("  ✅ 리포트: 2시간 간격")

    # 종료 시그널 처리
    def signal_handler(signum, frame):
        print("\n\n🛑 스케줄러 종료 중...")
        scheduler.shutdown(wait=False)
        sys.exit(0)

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    print(f"\n⏰ 스케줄러 시작! (크롤링 + 파이프라인 + 봇 + 리포트)")
    print("   종료하려면 Ctrl+C를 누르세요.\n")

    try:
        scheduler.start()
    except (KeyboardInterrupt, SystemExit):
        print("\n🛑 스케줄러가 종료되었습니다.")


def main():
    parser = argparse.ArgumentParser(
        description="핫딜 멀티 커뮤니티 크롤러",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
예시:
  python main.py                                     # 모든 활성 소스 1회 크롤링
  python main.py --schedule                          # 소스별 cron 스케줄링
  python main.py --list-sources                      # 등록된 소스 목록
  python main.py --add-source dcinside chicken       # 디시 치킨갤 추가
  python main.py --add-source dcinside programming \\
      --name "프로그래밍" --cron "*/30 * * * *"       # 프로그래밍갤 30분 간격
  python main.py --run-source dcinside chicken       # 특정 소스 1회 크롤링

cron 표현식 예시:
  "*/5 * * * *"    = 5분마다
  "*/10 * * * *"   = 10분마다 (기본)
  "0 * * * *"      = 매 정시
  "0 */2 * * *"    = 2시간마다
  "0 9,18 * * *"   = 매일 오전 9시, 오후 6시
        """,
    )

    # 크롤링 실행
    parser.add_argument(
        "--once", action="store_true",
        help="1회만 크롤링하고 종료 (기본: 스케줄링 모드)",
    )
    parser.add_argument(
        "--run-source", nargs=2, metavar=("TYPE", "ID"),
        help="특정 소스 1회 크롤링 (예: --run-source dcinside chicken)",
    )

    # 소스 관리
    parser.add_argument(
        "--add-source", nargs=2, metavar=("TYPE", "ID"),
        help="크롤링 소스 추가 (예: --add-source dcinside chicken)",
    )
    parser.add_argument(
        "--name", type=str, default=None,
        help="소스 표시 이름",
    )
    parser.add_argument(
        "--cron", type=str, default="*/10 * * * *",
        help="cron 스케줄 표현식 (기본: '*/10 * * * *')",
    )
    parser.add_argument(
        "--config", type=str, default=None,
        help="소스별 JSON 설정 (예: '{\"pages\":3,\"gallery_type\":\"minor\"}')",
    )
    parser.add_argument(
        "--list-sources", action="store_true",
        help="등록된 소스 목록 조회",
    )

    # 기타
    parser.add_argument(
        "--verbose", "-v", action="store_true",
        help="상세 로그 출력",
    )

    args = parser.parse_args()
    setup_logging(args.verbose)

    # DB 초기화
    init_db()

    # 소스 목록 조회
    if args.list_sources:
        sources = get_all_sources()
        if sources:
            print(f"\n📋 등록된 소스 ({len(sources)}개):")
            print("-" * 90)
            print(f"{'유형':<12} {'ID':<16} {'이름':<16} {'활성':<5} {'cron':<18} {'마지막 크롤링'}")
            print("-" * 90)
            for s in sources:
                active = "✅" if s["is_active"] else "❌"
                last = str(s["last_crawled_at"]) if s["last_crawled_at"] else "없음"
                name = s["name"] or "-"
                print(f"{s['source_type']:<12} {s['source_id']:<16} {name:<16} {active:<5} {s['cron_schedule']:<18} {last}")
        else:
            print("등록된 소스가 없습니다.")
        return

    # 소스 추가
    if args.add_source:
        source_type, source_id = args.add_source
        config = json.loads(args.config) if args.config else {}

        # dcinside 타입이면 config에 gallery_id 자동 설정
        if source_type == "dcinside" and "gallery_id" not in config:
            config["gallery_id"] = source_id

        add_source(
            source_type=source_type,
            source_id=source_id,
            name=args.name,
            cron_schedule=args.cron,
            config=config,
        )
        return

    # 특정 소스 1회 크롤링
    if args.run_source:
        source_type, source_id = args.run_source
        sources = get_active_sources()
        source = next(
            (s for s in sources if s["source_type"] == source_type and s["source_id"] == source_id),
            None,
        )
        if source:
            run_crawl_source(source)
        else:
            print(f"⚠️  소스를 찾을 수 없습니다: [{source_type}] {source_id}")
        return

    # 1회 크롤링 모드
    if args.once:
        run_crawl_all()
        return

    # 기본: 스케줄링 모드 (소스별 cron에 따라 반복 크롤링)
    start_scheduler()


if __name__ == "__main__":
    main()
