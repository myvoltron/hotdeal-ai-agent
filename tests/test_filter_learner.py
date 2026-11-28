"""filter_rules 반자동 학습 루프 + 안전장치 + 캐시 연동 통합 테스트 (실제 DynamoDB via moto)."""

from __future__ import annotations

import pytest

from backend.db import HotdealRepository
from backend.services.filter_learner import FilterRuleLearner, _resolve_rule_key
from backend.services.prefilter import PrefilterService
from shared.config import now_kst_iso
from shared.schemas import (
    DealRecord,
    FilterRuleSuggestionBatch,
    FilterRuleSuggestionItem,
    PostRecord,
    RawPost,
)
from tests.conftest import FakeGenAIClient


def test_semi_auto_learning_loop_safety_guards_and_approval_flow(repo: HotdealRepository):
    now_iso = now_kst_iso()

    # 1차 필터를 통과해 LLM이 비먹거리(is_deal=False, skip_reason=None)로 탈락시킨 최근 글 적재
    for idx, title in enumerate(
        (
            "삼성증권 주식 거래 이벤트 오늘까지",
            "삼성증권 계좌개설 리워드",
            "따릉이 보상쿠폰 등록하세요",
            "따릉이 정기권 할인",
        ),
        start=1,
    ):
        raw = RawPost(
            source="naver_cafe",
            source_post_id=f"rej-{idx}",
            title=title,
            post_url=f"https://cafe.naver.com/f-e/cafes/30786704/articles/{idx}",
            posted_at=now_iso,
        )
        repo.upsert_post(PostRecord.from_raw_post(raw, now_iso=now_iso, is_deal=False))

    # 실제 먹거리 딜 적재 (오탐 방지 안전장치 검증용)
    for idx, name in enumerate(("메가커피 아메리카노 1000원", "배스킨라빈스 토스페이 쿼터 9900원"), start=1):
        repo.save_deal(
            DealRecord(
                deal_id=f"naver_cafe#real-{idx}",
                status="ACTIVE",
                category="카페/음료",
                brand_product=name,
                title=name,
                posted_at=now_iso,
                expires_at="2099-12-31T23:59:59+09:00",
                post_url=f"https://example.com/real-{idx}",
                created_at=now_iso,
                updated_at=now_iso,
            )
        )

    # 이미 REJECTED로 거절된 규칙은 다시 PENDING으로 덮어쓰지 않아야 함
    repo.upsert_filter_rule("따릉이", status="REJECTED", source="MANUAL")

    fake_ai = FakeGenAIClient(
        responses=[
            FilterRuleSuggestionBatch(
                suggestions=[
                    # 안전한 신규 제안 -> PENDING 저장되어야 함
                    FilterRuleSuggestionItem(
                        keyword="삼성증권",
                        reason="금융/증권 비먹거리 반복",
                        matched_count=2,
                        sample_titles=["삼성증권 주식 거래 이벤트 오늘까지"],
                    ),
                    # 포괄 단어 -> 안전장치로 자동 폐기
                    FilterRuleSuggestionItem(
                        keyword="이벤트",
                        reason="포괄 단어 테스트",
                        matched_count=5,
                        sample_titles=[],
                    ),
                    # 실제 먹거리 딜과 충돌하는 키워드 -> 안전장치로 자동 폐기
                    FilterRuleSuggestionItem(
                        keyword="토스페이",
                        reason="실제 먹거리 딜과 충돌 테스트",
                        matched_count=3,
                        sample_titles=[],
                    ),
                    # 이미 REJECTED인 키워드 -> 재제안 무시
                    FilterRuleSuggestionItem(
                        keyword="따릉이",
                        reason="비먹거리",
                        matched_count=2,
                        sample_titles=["따릉이 보상쿠폰 등록하세요"],
                    ),
                ]
            )
        ]
    )

    learner = FilterRuleLearner(repo=repo, genai_client=fake_ai)
    result = learner.run_suggestion_cycle(days=7)

    assert result["analyzed_posts"] == 4
    assert result["saved_pending"] == ["삼성증권"]
    assert {d["keyword"] for d in result["discarded_unsafe"]} == {"이벤트", "토스페이"}
    assert repo.get_filter_rule("따릉이")["status"] == "REJECTED"
    assert repo.get_filter_rule("삼성증권")["status"] == "PENDING"

    # 승인 전(PENDING 상태)에는 1차 필터가 차단하지 않음 (제목에 '이벤트' 포함 -> 3순위 통과)
    prefilter = PrefilterService(repo=repo, cache_ttl_seconds=300)
    post = RawPost(
        source="naver_cafe",
        source_post_id="999",
        title="삼성증권 주식 거래 이벤트",
        image_urls=["https://img.example/stock.jpg"],
        post_url="https://cafe.naver.com/f-e/cafes/30786704/articles/999",
        posted_at=now_iso,
    )
    passed_before, _ = prefilter.evaluate(post)
    assert passed_before is True

    # 관리자 승인(PENDING -> ACTIVE) 후 캐시 갱신 -> 이미지가 있어도 2순위에서 즉시 차단 & hit_count 증가!
    assert repo.set_filter_rule_status("삼성증권", "ACTIVE") is True
    prefilter.invalidate_cache()
    passed_after, reason_after = prefilter.evaluate(post)
    assert passed_after is False
    assert reason_after == "blocked_rule:삼성증권"
    assert repo.get_filter_rule("삼성증권")["hit_count"] == 1


def test_block_author_db_isolation_and_hit_count(repo: HotdealRepository):
    now_iso = now_kst_iso()

    # CLI 키 정규화 검증
    assert _resolve_rule_key("ㅇㅇ-223.39", "BLOCK_AUTHOR", "dc_chicken") == "dc_chicken#ㅇㅇ-223.39"
    assert _resolve_rule_key("naver_cafe#mk_123", "BLOCK_AUTHOR", None) == "naver_cafe#mk_123"
    with pytest.raises(ValueError):
        _resolve_rule_key("ㅇㅇ-223.39", "BLOCK_AUTHOR", None)

    # dc_chicken의 특정 작성자만 차단 등록
    assert repo.set_filter_rule_status(
        "dc_chicken#spammer1",
        "ACTIVE",
        rule_type="BLOCK_AUTHOR",
        reason="치킨갤 뻘글 도배",
    )
    prefilter = PrefilterService(repo=repo, cache_ttl_seconds=300)

    dc_post = RawPost(
        source="dc_chicken",
        source_post_id="101",
        title="BHC 5000원 할인",
        author="어그로닉",
        author_id="spammer1",
        post_url="https://gall.dcinside.com/board/view/?id=chicken&no=101",
        posted_at=now_iso,
    )
    cafe_post = RawPost(
        source="naver_cafe",
        source_post_id="202",
        title="BHC 5000원 할인",
        author="어그로닉",
        author_id="spammer1",
        post_url="https://cafe.naver.com/f-e/cafes/30786704/articles/202",
        posted_at=now_iso,
    )

    passed_dc, reason_dc = prefilter.evaluate(dc_post)
    passed_cafe, reason_cafe = prefilter.evaluate(cafe_post)
    assert passed_dc is False
    assert reason_dc == "blocked_author:dc_chicken#spammer1"
    assert passed_cafe is True
    assert reason_cafe is None

    rule = repo.get_filter_rule("dc_chicken#spammer1", rule_type="BLOCK_AUTHOR")
    assert rule["hit_count"] == 1
    assert rule["reason"] == "치킨갤 뻘글 도배"
