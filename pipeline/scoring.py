"""
pipeline_scoring.py - 핫딜 데이터 1차 필터링 및 2차 LLM 배치 채점 모듈

1. DB에서 분석되지 않은(is_scored=False) 게시글을 최대 10개 가져옵니다.
2. 정규식을 통해 "할인, 특가, 원, %, 쿠폰, 선착순" 패턴이 없으면 LLM 비용 절약을 위해 즉시 level=0으로 처리합니다.
3. 1차 필터를 통과한 게시글들을 모아 한 번의 프롬프트로 Gemini에 전달하여 0~3 레벨로 평가를 받습니다.
4. 얻어진 레벨을 DB에 업데이트합니다(is_scored=True).
"""

import logging
import os
import re
from typing import List
from dotenv import load_dotenv

from pydantic import BaseModel, Field
from langchain_google_genai import ChatGoogleGenerativeAI
from langchain_core.prompts import ChatPromptTemplate

from database.database import get_unscored_posts, update_post_scores

load_dotenv()
logger = logging.getLogger(__name__)

# ── 1차 정규식 필터링 ────────────────────────────────────────────────

FILTER_PATTERN = re.compile(r"(할인|특가|원|%|쿠폰|선착순)")

def passes_regex_filter(title: str, content: str) -> bool:
    """제목이나 본문에 필수 키워드가 하나라도 있는지 검사합니다."""
    text_to_check = f"{title} {content}".replace("\n", " ")
    return bool(FILTER_PATTERN.search(text_to_check))


# ── 2차 LLM 배치 추출 및 채점 ────────────────────────────────────────

class PostScore(BaseModel):
    post_id: int = Field(description="게시글의 원래 식별자(ID) 값")
    level: int = Field(description="게시글의 할인 정보 유용성 레벨 (0~3). 0: 일상글/질문글, 1: 약한 혜택, 2: 유용한 할인, 3: 역대급 핫딜")

class BatchScoringResult(BaseModel):
    scores: List[PostScore] = Field(description="각 게시글에 대한 채점 결과 리스트")

_llm_chain = None

def _get_chain():
    """LangChain + Gemini 2.5 Flash 체인을 lazily 초기화합니다."""
    global _llm_chain
    if _llm_chain is not None:
        return _llm_chain

    llm = ChatGoogleGenerativeAI(
        model="gemini-2.5-flash",
        google_api_key=os.getenv("GOOGLE_API_KEY"),
        temperature=0.0,
    )

    prompt = ChatPromptTemplate.from_messages([
        ("system", 
         "너는 핫딜 커뮤니티의 게시글들을 읽고, 진짜 유용한 할인 정보인지 판별하는 채점관이야. "
         "주어진 여러 개의 게시글 정보들을 꼼꼼히 읽고, 각 게시글의 할인 정보 유용성을 0~3 레벨로 평가해. "
         "\n\n평가 기준:"
         "\n0: 일상글, 질문글, 잡담, 정보가 부족한 글, 이미 종료된 딜"
         "\n1: 약한 혜택 (상시가거나 메리트가 적은 할인)"
         "\n2: 유용한 할인 (일반적으로 살만한 가치가 있는 핫딜)"
         "\n3: 역대급 핫딜 (매우 저렴하거나 구하기 힘든 조건의 특가)"),
        ("human", "다음 게시글들을 채점해줘:\n\n{posts_text}")
    ])

    structured_llm = llm.with_structured_output(BatchScoringResult)
    _llm_chain = prompt | structured_llm
    return _llm_chain


# ── 파이프라인 메인 로직 ─────────────────────────────────────────────

def run_scoring_pipeline():
    """배치 채점 파이프라인을 실행합니다."""
    logger.info("Starting hotdeal batch scoring pipeline")

    posts = get_unscored_posts(limit=10)
    if not posts:
        logger.info("  No new posts waiting for scoring.")
        return

    logger.info(f"  Fetched {len(posts)} new posts from DB")

    to_llm_posts = []
    final_scores = []

    # 1. 1차 정규식 필터링 적용
    for post in posts:
        if passes_regex_filter(post["title"], post["content"]):
            to_llm_posts.append(post)
        else:
            logger.debug(f"  #{post['id']} Failed Regex filter (level=0)")
            final_scores.append({"post_id": post["id"], "level": 0})

    # 2. 2차 LLM 배치 채점
    if to_llm_posts:
        logger.info(f"  Requesting LLM batch scoring for {len(to_llm_posts)} posts...")
        
        posts_text_lines = []
        for post in to_llm_posts:
            p_title = post["title"] or ""
            p_content = post["content"] or ""
            p_content = p_content.replace('\n', ' ')[:500]  # 비용/토큰 최적화를 위해 일부만
            posts_text_lines.append(f"[ID: {post['id']}] 제목: {p_title} | 본문: {p_content}")
            
        posts_text = "\n\n".join(posts_text_lines)
        
        try:
            chain = _get_chain()
            result: BatchScoringResult = chain.invoke({"posts_text": posts_text})
            
            # 반환된 scores들을 최종 점수에 반영
            for score in result.scores:
                logger.info(f"  #{score.post_id} LLM scoring complete: Level {score.level}")
                final_scores.append({"post_id": score.post_id, "level": score.level})
                
        except Exception as e:
            logger.error(f"  Error during LLM batch scoring: {e}")
            # 에러가 난 경우에도 일단 LLM에 보냈던 글들을 재처리 방지를 위해 level 0 처리
            for post in to_llm_posts:
                final_scores.append({"post_id": post["id"], "level": 0})

    # 3. DB 업데이트 일괄 적용
    if final_scores:
        update_post_scores(final_scores)
        logger.info(f"  DB scores updated for {len(final_scores)} posts")
        
    logger.info("Hotdeal batch scoring pipeline complete")

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    run_scoring_pipeline()
