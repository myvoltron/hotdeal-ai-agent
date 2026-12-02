"""filter_rules 동적 차단 규칙 CRUD · 1차 필터 연동 · 탈락 글 조회 통합 테스트 (실제 DynamoDB via moto)."""

from __future__ import annotations

from datetime import timedelta

import pytest

from backend.db import HotdealRepository
from backend.services.prefilter import PrefilterService
from scripts.filter_rules import _resolve_rule_key
from shared.config import now_kst, now_kst_iso
from shared.schemas import PostRecord, RawPost


def test_filter_rules_add_disable_prefilter_and_rejected_query(repo: HotdealRepository):
    now = now_kst()
    now_iso = now.isoformat(timespec="seconds")

    # 1차 필터를 통과해 LLM이 비먹거리(is_deal=False, skip_reason=None)로 탈락시킨 글 + 스킵/당첨 글 적재
    for idx, (title, is_deal, skip_reason) in enumerate(
        (
            ("삼성증권 주식 거래 이벤트 오늘까지", False, None),
            ("삼성증권 계좌개설 리워드", False, None),
            ("종료된 치킨 딜", False, "closed_prefix"),
            ("BHC 뿌링클 15000원", True, None),
        ),
        start=1,
    ):
        raw = RawPost(
            source="naver_cafe",
            source_post_id=f"post-{idx}",
            title=title,
            post_url=f"https://cafe.naver.com/f-e/cafes/30786704/articles/{idx}",
            posted_at=now_iso,
        )
        repo.upsert_post(PostRecord.from_raw_post(raw, now_iso=now_iso, is_deal=is_deal, skip_reason=skip_reason))

    rejected = repo.list_llm_rejected_posts(since_iso=(now - timedelta(days=1)).isoformat(timespec="seconds"))
    assert [p["title"] for p in rejected] == ["삼성증권 주식 거래 이벤트 오늘까지", "삼성증권 계좌개설 리워드"]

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

    # 규칙 등록(ACTIVE) 후 캐시 갱신 -> 이미지가 있어도 2순위에서 즉시 차단 & hit_count 증가
    assert repo.set_filter_rule_status("삼성증권", "ACTIVE", reason="금융 비먹거리") is True
    prefilter.invalidate_cache()
    passed_after, reason_after = prefilter.evaluate(post)
    assert passed_after is False
    assert reason_after == "blocked_rule:삼성증권"
    assert repo.get_filter_rule("삼성증권")["hit_count"] == 1

    # 규칙 비활성화(DISABLED) 후 캐시 갱신 -> 다시 1차 필터 통과
    assert repo.set_filter_rule_status("삼성증권", "DISABLED") is True
    assert repo.get_filter_rule("삼성증권")["status"] == "DISABLED"
    prefilter.invalidate_cache()
    passed_disabled, _ = prefilter.evaluate(post)
    assert passed_disabled is True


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
