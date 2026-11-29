"""posts + deals 2-테이블 정제 파이프라인, N:1 중복 병합, 1:1 추출, 브리핑·Q&A 통합 테스트 (실제 DynamoDB via moto)."""

from __future__ import annotations

import base64
from dataclasses import replace
from datetime import datetime

import pytest
from fastapi.testclient import TestClient
from google.genai import types

from backend.api_server import create_app
from backend.db import HotdealRepository
from backend.db.client import get_dynamodb_resource
from backend.services.briefing import run_briefing, run_threshold_briefing
from backend.services.chat_agent import HotdealChatService
from backend.services.refiner import DealRefinerService
from shared.config import KST, Settings, now_kst_iso
from shared.schemas import (
    DbDedupMatch,
    DbDedupResult,
    DealRecord,
    EncodedImage,
    InBatchDedupResult,
    InBatchMergeGroup,
    RawPost,
    RefinedPostResult,
)
from tests.conftest import FakeGenAIClient, FakeTelegram


def test_3stage_batch_in_batch_dedup_and_db_dedup(repo: HotdealRepository, telegram: FakeTelegram):
    now_iso = now_kst_iso()
    fake_ai = FakeGenAIClient(
        responses=[
            # Batch 1 Stage 1: post1 추출 (배라 9900원)
            RefinedPostResult(
                is_deal=True,
                status="ACTIVE",
                brand_product="배스킨라빈스 쿼터 50% 할인",
                deal_type="확정할인",
                platform="토스페이",
                effective_price_krw=9900,
                conditions=["계정당 3회"],
                expires_at="2099-12-31T23:59:59+09:00",
                summary_ko="토스페이 QR 결제 시 배라 쿼터 9,900원",
            ),
            # Batch 1 Stage 1: post2 추출 (같은 배라 9900원, 추가 팁/링크 포함)
            RefinedPostResult(
                is_deal=True,
                status="ACTIVE",
                brand_product="배라 쿼터 9,900원",
                platform="토스페이",
                effective_price_krw=9900,
                conditions=["미참여 매장 많음 주의"],
                action_url="https://toss.im/event/br",
                expires_at="2099-12-31T23:59:59+09:00",
                summary_ko="배라 쿼터 9,900원 추가 팁",
            ),
            # Batch 1 Stage 2: 배치 내부 통합 -> index 1을 index 0에 병합!
            InBatchDedupResult(groups=[InBatchMergeGroup(keep_index=0, merge_indices=[1])]),
            # (Batch 1 Stage 3: DB에 기존 ACTIVE가 0건이므로 LLM 호출 생략!)
            # Batch 2 Stage 1: post3 추출 (세 번째 배라 중복 글)
            RefinedPostResult(
                is_deal=True,
                status="ACTIVE",
                brand_product="배스킨라빈스 토스 만원할인",
                platform="토스페이",
                effective_price_krw=9900,
                conditions=["아무맛이나 선택 가능"],
                expires_at="2099-12-31T23:59:59+09:00",
                summary_ko="배라 토스 만원할인",
            ),
            # (Batch 2 Stage 2: 후보 1건이므로 스킵!)
            # Batch 2 Stage 3: 기존 DB ACTIVE 딜(naver_cafe#225032)과 매칭!
            DbDedupResult(matches=[DbDedupMatch(candidate_index=0, existing_deal_id="naver_cafe#225032")]),
        ]
    )
    service = DealRefinerService(repo=repo, telegram=telegram, genai_client=fake_ai)

    chatter = RawPost(
        source="dc_chicken",
        source_post_id="1",
        title="오늘 점심 뭐먹지",
        content="추천좀",
        post_url="https://example.com/1",
        posted_at=now_iso,
    )
    post1 = RawPost(
        source="naver_cafe",
        source_post_id="225032",
        title="배라 쿼터 9,900원 토스QR결제",
        content="토스페이 QR 결제시 만원 할인",
        images=[EncodedImage(mime_type="image/jpeg", data_b64=base64.b64encode(b"fake").decode())],
        post_url="https://cafe.naver.com/f-e/cafes/30786704/articles/225032",
        posted_at=now_iso,
        like_count=10,
    )
    post2 = RawPost(
        source="naver_cafe",
        source_post_id="225069",
        title="[배스킨라빈스] 토스페이 쿼터 50% 할인 9900원",
        content="미참여 매장 확인하세요",
        action_urls=["https://toss.im/event/br"],
        post_url="https://cafe.naver.com/f-e/cafes/30786704/articles/225069",
        posted_at=now_iso,
        like_count=50,
    )

    # Batch 1 실행: 잡담 1건 스킵 + 배라 2건 Stage 2에서 1건으로 통합 저장
    res1 = service.process_batch([chatter, post1, post2])
    assert res1["skipped"] == 1
    assert res1["created"] == 1
    assert res1["merged"] == 1
    assert len(repo.get_active_deals()) == 1
    # Stage 1 프롬프트에 기존 ACTIVE 목록이 섞이지 않았는지 확인
    assert "[현재 ACTIVE 딜 목록" not in str(fake_ai.calls[0]["contents"][0])

    deal = repo.get_deal("naver_cafe#225032")
    assert deal["mention_count"] == 2
    assert deal["max_like_count"] == 50
    assert deal["action_url"] == "https://toss.im/event/br"
    assert "미참여 매장 많음 주의" in deal["conditions"]
    assert repo.get_post("naver_cafe#225032")["deal_id"] == "naver_cafe#225032"
    assert repo.get_post("naver_cafe#225069")["deal_id"] == "naver_cafe#225032"

    # Batch 2 실행: 기존 글(post1)은 0원 지표 갱신 + 신규 중복 글(post3)은 Stage 3에서 기존 DB 딜에 병합!
    post1_updated = post1.model_copy(update={"like_count": 65})
    post3 = RawPost(
        source="dc_chicken",
        source_post_id="777",
        title="배라 토스페이 9900원 꿀팁",
        content="아무맛이나 가능하대요",
        post_url="https://gall.dcinside.com/board/view/?id=chicken&no=777",
        posted_at=now_iso,
        like_count=20,
    )
    res2 = service.process_batch([post1_updated, post3])
    assert res2["metrics_updated"] == 1
    assert res2["created"] == 0
    assert res2["merged"] == 1
    assert len(repo.get_active_deals()) == 1

    merged_deal = repo.get_deal("naver_cafe#225032")
    assert merged_deal["mention_count"] == 3
    assert merged_deal["max_like_count"] == 65
    assert "아무맛이나 선택 가능" in merged_deal["conditions"]
    assert repo.get_post("dc_chicken#777")["deal_id"] == "naver_cafe#225032"


def test_stage2_and_stage3_respect_chunk_size_cap(repo: HotdealRepository, telegram: FakeTelegram):
    now_iso = now_kst_iso()

    # dedup_chunk_size=2 로 설정해 4개 후보가 2개씩 2청크로 분할 호출되는지 검증
    fake_ai = FakeGenAIClient(
        responses=[
            *[
                RefinedPostResult(
                    is_deal=True,
                    status="ACTIVE",
                    brand_product=f"브랜드{i} 할인",
                    effective_price_krw=1000 * i,
                    expires_at="2099-12-31T23:59:59+09:00",
                    summary_ko=f"요약 {i}",
                )
                for i in range(1, 5)
            ],
            InBatchDedupResult(groups=[]),
            InBatchDedupResult(groups=[]),
        ]
    )
    service = DealRefinerService(repo=repo, telegram=telegram, genai_client=fake_ai, dedup_chunk_size=2)
    posts = [
        RawPost(
            source="naver_cafe",
            source_post_id=str(i),
            title=f"브랜드{i} 1000원 할인",
            content="할인 정보",
            post_url=f"https://example.com/{i}",
            posted_at=now_iso,
        )
        for i in range(1, 5)
    ]
    res = service.process_batch(posts)
    assert res["created"] == 4
    # Stage 1(4회) + Stage 2(4건 / 청크2 = 2회) + Stage 3(DB 비어서 0회) = 총 6회 호출
    assert len(fake_ai.calls) == 6


def test_1_to_1_roundup_and_not_deal_filtering(repo: HotdealRepository, telegram: FakeTelegram):
    now_iso = now_kst_iso()
    fake_ai = FakeGenAIClient(
        responses=[
            RefinedPostResult(
                is_deal=True,
                status="ACTIVE",
                brand_product="주말 외식 할인 모음 (BHC·7번가피자)",
                platform="요기요",
                expires_at="2099-12-31T23:59:59+09:00",
                summary_ko="요기요 BHC 14,450원, 7번가피자 네이버페이 50% 적립",
            ),
            RefinedPostResult(is_deal=False),
        ]
    )
    service = DealRefinerService(repo=repo, telegram=telegram, genai_client=fake_ai)
    roundup = RawPost(
        source="naver_cafe",
        source_post_id="225075",
        title="식사메뉴 금토일 할인 행사 리스트 정리",
        content="요기요 BHC 체감가 14450원 / 7번가피자 네페 50% 적립",
        post_url="https://cafe.naver.com/f-e/cafes/30786704/articles/225075",
        posted_at=now_iso,
        like_count=78,
    )
    viral_post = RawPost(
        source="dc_chicken",
        source_post_id="999",
        title="신상 치킨 할인 홍보글 10000원",
        content="댓글: 바이럴 광고네요 신고합니다",
        post_url="https://gall.dcinside.com/board/view/?id=chicken&no=999",
        posted_at=now_iso,
    )
    res = service.process_batch([roundup, viral_post])
    assert res["created"] == 1
    assert res["not_deal"] == 1
    assert res["deal_ids"] == ["naver_cafe#225075"]
    assert len(repo.get_active_deals()) == 1
    assert repo.get_post("naver_cafe#225075")["deal_id"] == "naver_cafe#225075"
    assert repo.get_post("dc_chicken#999")["is_deal"] is False


def test_track2_briefing_sorts_by_popularity_and_expires_overdue(repo: HotdealRepository, telegram: FakeTelegram):
    repo.save_deal(
        DealRecord(
            deal_id="dc_chicken#old",
            status="ACTIVE",
            brand_product="교촌 어제 할인",
            posted_at="2020-01-01T10:00:00+09:00",
            expires_at="2020-01-01T22:00:00+09:00",
            post_url="https://example.com/old",
            created_at="2020-01-01T10:05:00+09:00",
            updated_at="2020-01-01T10:05:00+09:00",
        )
    )
    repo.save_deal(
        DealRecord(
            deal_id="naver_cafe#low",
            status="ACTIVE",
            brand_product="일반 카페 할인",
            max_like_count=2,
            mention_count=1,
            posted_at="2026-11-27T12:00:00+09:00",
            expires_at="2099-12-30T23:59:59+09:00",
            post_url="https://example.com/low",
            created_at="2026-11-27T12:05:00+09:00",
            updated_at="2026-11-27T12:05:00+09:00",
        )
    )
    repo.save_deal(
        DealRecord(
            deal_id="naver_cafe#hot",
            status="ACTIVE",
            brand_product="배라 쿼터 9,900원",
            effective_price_krw=9900,
            max_like_count=45,
            mention_count=3,
            action_url="https://toss.im/event/br",
            posted_at="2026-11-27T12:00:00+09:00",
            expires_at="2099-12-31T23:59:59+09:00",
            post_url="https://example.com/hot",
            created_at="2026-11-27T12:05:00+09:00",
            updated_at="2026-11-27T12:05:00+09:00",
        )
    )

    res1 = run_briefing(repo, telegram)
    assert res1 == {"expired": 1, "briefed_deals": 2, "sent": 1}
    assert repo.get_deal("dc_chicken#old")["status"] == "EXPIRED"
    msg = telegram.sent[0][1]
    assert msg.startswith("<b>") and "총 2건</b>" in msg
    assert msg.index("배라 쿼터 9,900원") < msg.index("일반 카페 할인")
    assert '<a href="https://toss.im/event/br">바로가기</a>' in msg
    assert '<a href="https://example.com/hot">원문</a>' in msg
    assert "👍" not in msg and "📂" not in msg and "🍽" not in msg

    res2 = run_briefing(repo, telegram)
    assert res2 == {"expired": 0, "briefed_deals": 0, "sent": 0}


def test_briefing_sends_all_deals_across_multiple_pages(repo: HotdealRepository, telegram: FakeTelegram):
    for i in range(1, 19):
        repo.save_deal(
            DealRecord(
                deal_id=f"naver_cafe#p{i}",
                status="ACTIVE",
                brand_product=f"페이지 딜 {i}",
                posted_at="2026-11-28T10:00:00+09:00",
                expires_at="2099-12-31T23:59:59+09:00",
                post_url=f"https://example.com/p{i}",
                created_at="2026-11-28T10:00:00+09:00",
                updated_at="2026-11-28T10:00:00+09:00",
            )
        )

    res = run_briefing(repo, telegram)
    assert res == {"expired": 0, "briefed_deals": 18, "sent": 1}
    assert len(telegram.sent) == 2
    assert "총 18건 (1/2)" in telegram.sent[0][1]
    assert "총 18건 (2/2)" in telegram.sent[1][1]
    assert repo.get_active_deals(only_unbriefed=True) == []


def test_track3_chat_commands_and_tool_calling(
    repo: HotdealRepository,
    telegram: FakeTelegram,
    test_settings: Settings,
):
    repo.save_deal(
        DealRecord(
            deal_id="naver_cafe#br1",
            status="ACTIVE",
            brand_product="배스킨라빈스 쿼터 9,900원",
            platform="토스페이",
            effective_price_krw=9900,
            posted_at="2026-11-28T10:00:00+09:00",
            expires_at="2099-12-31T23:59:59+09:00",
            post_url="https://example.com/br1",
            created_at="2026-11-28T10:00:00+09:00",
            updated_at="2026-11-28T10:00:00+09:00",
        )
    )
    fake_ai = FakeGenAIClient(text_reply="현재 메가커피 1천원 딜이 있습니다.")
    chat = HotdealChatService(repo=repo, settings=test_settings, genai_client=fake_ai)

    assert "먹거리 핫딜 비서" in chat.handle_start()

    brief_reply = chat.handle_brief(100, telegram)
    assert "신규브리핑 1건" in brief_reply
    assert len(telegram.sent) == 1

    ans = chat.handle_question("배라 할인 있어?")
    assert "메가커피" in ans
    assert len(fake_ai.calls) == 1

    # Python 3.14 + google-genai 자동 Tool Calling 스키마 호환성 및 동의어/폴백 조회 회귀 검증
    tools = fake_ai.calls[0]["config"].tools
    tool_map = {}
    for fn in tools:
        decl = types.FunctionDeclaration.from_callable_with_api_option(callable=fn, api_option="GEMINI_API")
        tool_map[decl.name] = fn
    assert set(tool_map) == {"get_active_deals", "search_past_deals"}
    assert "배스킨라빈스" in tool_map["get_active_deals"]()
    assert "배스킨라빈스" in tool_map["search_past_deals"](keyword="배스킨라빈스")


def test_threshold_briefing(
    repo: HotdealRepository,
    telegram: FakeTelegram,
    test_settings: Settings,
):
    cfg = replace(test_settings, briefing_threshold=3)

    for i in range(1, 3):
        repo.save_deal(
            DealRecord(
                deal_id=f"naver_cafe#{i}",
                status="ACTIVE",
                brand_product=f"커피 딜 {i}",
                posted_at="2026-11-28T10:00:00+09:00",
                expires_at="2099-12-31T23:59:59+09:00",
                post_url=f"https://example.com/{i}",
                created_at="2026-11-28T10:00:00+09:00",
                updated_at="2026-11-28T10:00:00+09:00",
            )
        )

    assert run_threshold_briefing(repo, telegram, settings=cfg, now=datetime(2026, 11, 28, 14, 0, tzinfo=KST)) is None
    assert len(telegram.sent) == 0

    repo.save_deal(
        DealRecord(
            deal_id="naver_cafe#3",
            status="ACTIVE",
            brand_product="커피 딜 3",
            posted_at="2026-11-28T10:00:00+09:00",
            expires_at="2099-12-31T23:59:59+09:00",
            post_url="https://example.com/3",
            created_at="2026-11-28T10:00:00+09:00",
            updated_at="2026-11-28T10:00:00+09:00",
        )
    )

    res = run_threshold_briefing(repo, telegram, settings=cfg, now=datetime(2026, 11, 28, 1, 0, tzinfo=KST))
    assert res == {"expired": 0, "briefed_deals": 3, "sent": 1}
    assert len(telegram.sent) == 1

    res_slot = run_briefing(repo, telegram, settings=cfg, now=datetime(2026, 11, 28, 17, 0, tzinfo=KST))
    assert res_slot == {"expired": 0, "briefed_deals": 0, "sent": 0}


def test_ingest_and_sources_api(repo: HotdealRepository, telegram: FakeTelegram, test_settings: Settings):
    fake_ai = FakeGenAIClient()
    refiner = DealRefinerService(repo=repo, telegram=telegram, settings=test_settings, genai_client=fake_ai)
    app = create_app(settings=test_settings, repo=repo, refiner=refiner, init_db=False)

    with TestClient(app) as client:
        assert client.get("/sources", headers={"X-API-Key": "wrong"}).status_code == 401
        r_src = client.get("/sources", headers={"X-API-Key": "test-key"})
        assert r_src.status_code == 200
        assert {s["source_id"] for s in r_src.json()} == {"dc_chicken", "naver_cafe"}

        assert client.post("/ingest", json={"posts": []}, headers={"X-API-Key": "wrong"}).status_code == 401
        payload = {
            "posts": [
                {
                    "source": "dc_chicken",
                    "source_post_id": "555",
                    "title": "단순 잡담글입니다",
                    "content": "아무 내용 없음",
                    "post_url": "https://example.com/555",
                    "posted_at": "2026-11-27T12:00:00+09:00",
                }
            ]
        }
        r_ok = client.post("/ingest", json=payload, headers={"X-API-Key": "test-key"})
        assert r_ok.status_code == 202
        assert r_ok.json() == {"accepted": 1, "queued_ids": ["dc_chicken#555"]}


def test_get_dynamodb_resource_uses_default_chain_on_aws_and_explicit_keys_locally(
    test_settings: Settings,
    monkeypatch: pytest.MonkeyPatch,
):
    captured: list[dict[str, object]] = []

    def fake_resource(service: str, **kwargs: object) -> dict[str, object]:
        captured.append({"service": service, **kwargs})
        return {"ok": True}

    monkeypatch.setattr("backend.db.client.boto3.resource", fake_resource)

    aws_cfg = replace(
        test_settings,
        dynamodb_endpoint=None,
        aws_access_key_id="ASIA_TEMP_KEY",
        aws_secret_access_key="TEMP_SECRET",
    )
    get_dynamodb_resource(aws_cfg)
    assert captured[-1] == {"service": "dynamodb", "region_name": "ap-northeast-2"}

    local_cfg = replace(
        test_settings,
        dynamodb_endpoint="http://localhost:8000",
        aws_access_key_id="local",
        aws_secret_access_key="local",
    )
    get_dynamodb_resource(local_cfg)
    assert captured[-1]["endpoint_url"] == "http://localhost:8000"
    assert captured[-1]["aws_access_key_id"] == "local"
    assert captured[-1]["aws_secret_access_key"] == "local"
