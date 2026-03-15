"""
report.py - AI 스케줄링 보고서 생성 모듈

1. DB에서 Level >= 2이고 아직 보고서에 포함되지 않은(is_reported=False) 게시글을 가져옵니다.
2. 가져온 핫딜 내용들을 모아 LLM에 주입해 깔끔한 마크다운 리포트를 작성합니다.
3. 작성된 리포트를 DB `reports` 테이블에 `status='pending'` 큐 형태로 저장합니다.
4. 처리된 게시글들은 `is_reported=True` 로 표시하여 중복 보고를 방지합니다.
"""

import logging
import os
from dotenv import load_dotenv

from langchain_google_genai import ChatGoogleGenerativeAI
from langchain_core.prompts import ChatPromptTemplate

from database.database import get_unreported_hotdeals, mark_posts_reported, insert_pending_report

load_dotenv()
logger = logging.getLogger(__name__)

_llm_chain = None

def _get_report_chain():
    """LangChain + Gemini 2.5 Flash를 이용한 리포트 생성 체인 lazily 초기화"""
    global _llm_chain
    if _llm_chain is not None:
        return _llm_chain

    llm = ChatGoogleGenerativeAI(
        model="gemini-2.5-flash",
        google_api_key=os.getenv("GOOGLE_API_KEY"),
        temperature=0.3,
    )

    prompt = ChatPromptTemplate.from_messages([
        ("system",
         "너는 핫딜 정보를 요약해주는 친절하고 전문적인 쇼핑 비서야. "
         "아래 제공된 '최신 핫딜 목록(Level 2 이상의 유용한 정보들)'을 바탕으로 "
         "텔레그램 채널이나 채팅에서 보기 좋은 '마크다운(Markdown) 리포트'를 작성해줘. "
         "\n\n규칙:"
         "\n1. 인사말로 시작하고 각 딜을 가독성 좋게 불릿포인트나 번호 매기기로 요약해."
         "\n2. 마지막에는 제공받은 딜들 중에서 '오늘의 베스트 픽'을 1~2개 꼽아줘."
         "\n3. 이모지를 적절히 사용하여 눈에 잘 띄게 만들어."),
        ("human", "최신 핫딜 목록:\n{deals_text}")
    ])

    _llm_chain = prompt | llm
    return _llm_chain

def generate_and_queue_report():
    """
    미보고 핫딜을 모아 리포트를 생성하고 pending 상태로 큐에 삽입합니다.
    (스케줄러에서 2시간 주기 등으로 호출됨)
    """
    logger.info("Starting report generation agent")
    
    posts = get_unreported_hotdeals()
    if not posts:
        logger.info("  No new hotdeals (Level >= 2) for reporting.")
        return
        
    logger.info(f"  Generating report based on {len(posts)} new hotdeals...")
    
    deals_text_lines = []
    for p in posts:
        title = p.get('title', '')
        # 본문 내용은 너무 길면 잘라서 컨텍스트 윈도우 초과 방지
        content_preview = (p.get('content') or '').replace('\n', ' ')[:100]
        level = p.get('level', 2)
        deals_text_lines.append(f"- [Level {level}] {title} (내용: {content_preview}...)")
        
    deals_text = "\n".join(deals_text_lines)
    
    try:
        chain = _get_report_chain()
        result = chain.invoke({"deals_text": deals_text})
        report_content = result.content
        
        # 큐에 저장 (status = 'pending')
        insert_pending_report(report_content, deal_count=len(posts))
        
        # 게시글 상태 업데이트
        post_ids = [p['id'] for p in posts]
        mark_posts_reported(post_ids)
        
        logger.info(f"  Report generation complete and queued! (deals included: {len(posts)})")
    except Exception as e:
        logger.error(f"  Report generation or queuing failed: {e}")
        
    logger.info("Report generation agent complete")

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    generate_and_queue_report()
