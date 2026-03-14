"""
pipeline.py - 2-Tier ETL 파이프라인

크롤링된 Raw Data에서 할인/핫딜 정보만 추출하여 deals 테이블에 저장합니다.

Tier 1: 키워드 기반 사전 필터링 (비용 절약)
Tier 2: LLM(Gemini 1.5 Flash) + LangChain 구조화 추출

Usage:
    # 1회 실행
    python pipeline.py

    # 스케줄링 (5분마다)
    python pipeline.py --schedule --interval 5

    # 배치 크기 조절
    python pipeline.py --batch-size 100
"""

import argparse
import logging
import os
import signal
import sys
import time

from dotenv import load_dotenv
from pydantic import BaseModel, Field

from database import (
    create_database_if_not_exists,
    create_tables,
    get_unanalyzed_posts,
    mark_post_analyzed,
    insert_deal,
)

try:
    from bot.telegram import notify_keyword_match
except ImportError:
    notify_keyword_match = None

load_dotenv()
logger = logging.getLogger(__name__)


# ── 1차 필터링 키워드 ────────────────────────────────────────────

DEAL_KEYWORDS = ["할인", "쿠폰", "원", "특가", "선착순", "%"]


# ── Pydantic 스키마 (LLM 구조화 출력) ────────────────────────────


class DealExtraction(BaseModel):
    """LLM이 게시글에서 추출할 할인 정보 스키마"""

    is_deal: bool = Field(
        description="이 글이 진정한 할인/핫딜 정보인지 여부"
    )
    product_name: str = Field(
        description="할인 대상 상품명"
    )
    summary: str = Field(
        description="할인 정보 요약 (1~2문장)"
    )
    original_price: str | None = Field(
        default=None,
        description="원가 (본문에 명시된 경우만, 없으면 null)"
    )
    discount_price: str | None = Field(
        default=None,
        description="할인가 (본문에 명시된 경우만, 없으면 null)"
    )
    condition_text: str | None = Field(
        default=None,
        description="할인 조건 (쿠폰 코드, 기간, 수량 제한 등, 없으면 null)"
    )


# ── LLM 체인 생성 ────────────────────────────────────────────────

SYSTEM_PROMPT = """너는 게시글에서 할인 정보를 추출하는 에이전트야.
본문에 명시되지 않은 가격이나 조건 정보는 절대 네 배경지식으로 지어내지 마(No Hallucination).
모르는 정보는 '미기재'라고 적어둬.
가격 정보가 없더라도, 글의 문맥상 진정한 핫딜/할인 정보라면 is_deal을 True로 설정해."""

_chain = None


def _get_chain():
    """LangChain + Gemini 체인을 lazily 초기화합니다."""
    global _chain
    if _chain is not None:
        return _chain

    from langchain_google_genai import ChatGoogleGenerativeAI
    from langchain_core.prompts import ChatPromptTemplate

    api_key = os.getenv("GOOGLE_API_KEY")
    if not api_key:
        raise ValueError("GOOGLE_API_KEY 환경 변수가 설정되지 않았습니다. .env 파일을 확인하세요.")

    llm = ChatGoogleGenerativeAI(
        model="gemini-3-flash-preview",
        google_api_key=api_key,
        temperature=0,
    )

    structured_llm = llm.with_structured_output(DealExtraction)

    prompt = ChatPromptTemplate.from_messages([
        ("system", SYSTEM_PROMPT),
        ("human", "다음 게시글을 분석해서 할인 정보를 추출해줘.\n\n제목: {title}\n\n본문:\n{content}"),
    ])

    _chain = prompt | structured_llm
    return _chain


# ── 1차 필터링 ───────────────────────────────────────────────────


def passes_keyword_filter(title: str, content: str) -> bool:
    """
    제목이나 본문에 할인 관련 키워드가 포함되어 있는지 확인합니다.
    하나라도 포함되면 True (2차 분석 대상).
    """
    text = (title or "") + " " + (content or "")
    return any(keyword in text for keyword in DEAL_KEYWORDS)


# ── 파이프라인 실행 ────────────────────────────────────────────────


def run_pipeline(batch_size=50):
    """
    ETL 파이프라인을 1회 실행합니다.

    1. is_analyzed=False인 게시글 배치를 가져옴
    2. 키워드 필터링 (비용 절약)
    3. LLM 구조화 추출
    4. deals 테이블 저장 + is_analyzed 업데이트
    """
    posts = get_unanalyzed_posts(limit=batch_size)

    if not posts:
        logger.info("📭 분석 대상 게시글이 없습니다.")
        return 0

    logger.info(f"📊 파이프라인 시작: {len(posts)}개 게시글 분석 예정")

    deals_found = 0
    skipped_by_filter = 0
    llm_analyzed = 0

    for i, post in enumerate(posts):
        post_id = post["id"]
        title = post["title"] or ""
        content = post["content"] or ""

        # ── Tier 1: 키워드 필터링 ──
        if not passes_keyword_filter(title, content):
            mark_post_analyzed(post_id)
            skipped_by_filter += 1
            logger.debug(f"  ⏭️  #{post_id} 키워드 미매칭 → SKIP")
            continue

        # ── Tier 2: LLM 구조화 추출 ──
        try:
            chain = _get_chain()
            result: DealExtraction = chain.invoke({
                "title": title,
                "content": content if content else "(본문 없음)",
            })
            llm_analyzed += 1

            if result.is_deal:
                deal_id = insert_deal(
                    raw_post_id=post_id,
                    product_name=result.product_name,
                    original_price=result.original_price,
                    discount_price=result.discount_price,
                    discount_condition=result.condition_text,
                    summary=result.summary,
                )
                deals_found += 1
                logger.info(
                    f"  🏷️  #{post_id} 딜 발견! [{result.product_name}] "
                    f"{result.discount_price or '가격 미기재'}"
                )

                # 키워드 알림 전송
                if notify_keyword_match:
                    try:
                        notify_keyword_match({
                            "deal_id": deal_id,
                            "product_name": result.product_name,
                            "original_price": result.original_price,
                            "discount_price": result.discount_price,
                            "summary": result.summary,
                        })
                    except Exception as e:
                        logger.warning(f"  ⚠️  키워드 알림 오류: {e}")
            else:
                logger.debug(f"  ❌ #{post_id} 딜 아님 → SKIP")

        except Exception as e:
            logger.error(f"  ⚠️  #{post_id} LLM 분석 오류: {e}")

        # 분석 완료 표시 (성공/실패 무관)
        mark_post_analyzed(post_id)

        # 진행률 (10개마다)
        if (i + 1) % 10 == 0:
            logger.info(f"  📊 진행: {i + 1}/{len(posts)}")

    logger.info(
        f"✅ 파이프라인 완료: "
        f"총 {len(posts)}개 처리 | "
        f"키워드 필터 {skipped_by_filter}개 SKIP | "
        f"LLM 분석 {llm_analyzed}개 | "
        f"딜 발견 {deals_found}개"
    )
    return deals_found


# ── 스케줄링 ─────────────────────────────────────────────────────


def start_pipeline_scheduler(interval_minutes=5, batch_size=50):
    """파이프라인을 주기적으로 실행합니다."""
    from apscheduler.schedulers.blocking import BlockingScheduler
    from apscheduler.triggers.interval import IntervalTrigger

    scheduler = BlockingScheduler()

    # 즉시 1회 실행
    run_pipeline(batch_size)

    scheduler.add_job(
        run_pipeline,
        trigger=IntervalTrigger(minutes=interval_minutes),
        kwargs={"batch_size": batch_size},
        id="pipeline_job",
        name="핫딜 ETL 파이프라인",
        replace_existing=True,
    )

    def signal_handler(signum, frame):
        print("\n\n🛑 파이프라인 스케줄러 종료 중...")
        scheduler.shutdown(wait=False)
        sys.exit(0)

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    print(f"\n⏰ 파이프라인 스케줄러 시작: {interval_minutes}분 간격")
    print("   종료하려면 Ctrl+C를 누르세요.\n")

    try:
        scheduler.start()
    except (KeyboardInterrupt, SystemExit):
        print("\n🛑 파이프라인 스케줄러가 종료되었습니다.")


# ── CLI ─────────────────────────────────────────────────────────


def main():
    parser = argparse.ArgumentParser(
        description="핫딜 ETL 파이프라인 - Raw Data → 할인 정보 추출",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
예시:
  python pipeline.py                          # 1회 분석 실행
  python pipeline.py --schedule               # 5분 간격 반복
  python pipeline.py --schedule --interval 3  # 3분 간격 반복
  python pipeline.py --batch-size 100         # 배치 크기 100
        """,
    )
    parser.add_argument(
        "--schedule", action="store_true",
        help="스케줄링 모드 (주기적 반복 분석)",
    )
    parser.add_argument(
        "--interval", type=int, default=5,
        help="분석 간격 (분, 기본: 5분)",
    )
    parser.add_argument(
        "--batch-size", type=int, default=50,
        help="1회 분석 배치 크기 (기본: 50)",
    )
    parser.add_argument(
        "--verbose", "-v", action="store_true",
        help="상세 로그 출력",
    )

    args = parser.parse_args()

    level = logging.DEBUG if args.verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    # DB 초기화
    create_database_if_not_exists()
    create_tables()

    if args.schedule:
        start_pipeline_scheduler(
            interval_minutes=args.interval,
            batch_size=args.batch_size,
        )
    else:
        run_pipeline(batch_size=args.batch_size)


if __name__ == "__main__":
    main()
