"""3계층 파이프라인(Worker 추출 -> Dedup 통합·임베딩 -> Briefing 발송) 및 Q&A 통합 테스트."""

from __future__ import annotations

import base64
from datetime import datetime, timedelta

import pytest
from boto3.dynamodb.types import Binary

from backend.db import HotdealRepository
from backend.db.client import get_dynamodb_resource
from backend.domain import cosine_similarity, merge_deal_fields, pack_embedding, unpack_embedding
from backend.services.briefing import run_briefing, run_threshold_briefing
from backend.services.chat_agent import HotdealChatService
from backend.services.decision_gate import DecisionGateService
from backend.services.dedup import DealDedupService
from backend.services.formatting import format_deal_for_dedup
from backend.services.gemini_client import GeminiClient, _build_thinking_config
from backend.services.refiner import DealRefinerService
from shared.config import DEFAULT_GEMINI_EMBEDDING_MODEL, KST, Settings, now_kst, now_kst_iso
from shared.schemas import (
    ChatDealSelection,
    DbDedupMatch,
    DbDedupResult,
    DealRecord,
    EncodedImage,
    InBatchDedupResult,
    InBatchMergeGroup,
    RawPost,
    RefinedPostResult,
)
from tests.conftest import FakeDiscord, FakeGenAIClient


def _unit_vec(idx: int, dim: int = 8) -> list[float]:
    vec = [0.0] * dim
    vec[idx % dim] = 1.0
    return vec


def test_3layer_extract_pending_dedup_and_active_merge(repo: HotdealRepository, discord: FakeDiscord):
    now_iso = now_kst_iso()
    fake_ai = FakeGenAIClient(
        responses=[
            # Batch 1 추출: post1 (배라 9900원)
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
            # Batch 1 추출: post2 (같은 배라 9900원, 추가 팁/링크 포함)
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
            # Dedup Run 1: 청크 내부 통합 -> index 1을 index 0에 병합 후 ACTIVE 승격!
            InBatchDedupResult(groups=[InBatchMergeGroup(keep_index=0, merge_indices=[1])]),
            # Batch 2 추출: post3 (세 번째 배라 중복 글)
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
            # Dedup Run 2: 기존 DB ACTIVE 딜(naver_cafe#225032)과 매칭!
            DbDedupResult(matches=[DbDedupMatch(candidate_index=0, existing_deal_id="naver_cafe#225032")]),
        ]
    )
    refiner = DealRefinerService(repo=repo, genai_client=fake_ai)
    dedup = DealDedupService(repo=repo, genai_client=fake_ai)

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

    # 1) Worker 추출: 잡담 1건 스킵 + 배라 2건 PENDING 저장 (브리핑·중복제거 아직 안 함)
    res1 = refiner.process_batch([chatter, post1, post2])
    assert res1["skipped"] == 1
    assert res1["created"] == 2
    assert res1["pending"] == 2
    assert res1["expired"] == 0
    assert len(repo.get_pending_deals()) == 2
    assert len(repo.get_active_deals()) == 0
    assert len(discord.sent) == 0
    assert "[현재 ACTIVE 딜 목록" not in str(fake_ai.calls[0]["contents"][0])

    # 2) Dedup 실행 1: PENDING 2건 -> 1건 통합 승격, 흡수된 PENDING 삭제, posts.deal_id 재연결
    dedup1 = dedup.run()
    assert dedup1 == {
        "pending_loaded": 2,
        "expired": 0,
        "promoted": 1,
        "merged_in_batch": 1,
        "merged_into_active": 0,
    }
    assert repo.get_pending_deals() == []
    assert repo.get_deal("naver_cafe#225069") is None
    assert len(repo.get_active_deals()) == 1

    deal = repo.get_deal("naver_cafe#225032")
    assert deal["status"] == "ACTIVE"
    assert deal["mention_count"] == 2
    assert deal["max_like_count"] == 50
    assert deal["action_url"] == "https://toss.im/event/br"
    assert "미참여 매장 많음 주의" in deal["conditions"]
    assert isinstance(deal["embedding"], Binary)
    assert len(unpack_embedding(deal["embedding"])) == 4
    assert repo.get_post("naver_cafe#225032")["deal_id"] == "naver_cafe#225032"
    assert repo.get_post("naver_cafe#225069")["deal_id"] == "naver_cafe#225032"

    # 3) Batch 2 Worker: 기존 글(post1)은 0원 지표 갱신 + 신규 글(post3)은 PENDING 저장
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
    res2 = refiner.process_batch([post1_updated, post3])
    assert res2["metrics_updated"] == 1
    assert res2["pending"] == 1
    assert repo.get_deal("dc_chicken#777")["status"] == "PENDING"

    # 4) Dedup 실행 2: PENDING(post3) -> 기존 ACTIVE(naver_cafe#225032)에 병합 + PENDING 삭제 + post 재연결
    dedup2 = dedup.run()
    assert dedup2["merged_into_active"] == 1
    assert dedup2["promoted"] == 0
    assert repo.get_deal("dc_chicken#777") is None
    assert repo.get_pending_deals() == []
    assert len(repo.get_active_deals()) == 1

    merged_deal = repo.get_deal("naver_cafe#225032")
    assert merged_deal["mention_count"] == 3
    assert merged_deal["max_like_count"] == 65
    assert "아무맛이나 선택 가능" in merged_deal["conditions"]
    assert isinstance(merged_deal["embedding"], Binary)
    assert repo.get_post("dc_chicken#777")["deal_id"] == "naver_cafe#225032"


def test_dedup_chunk_sequential_in_memory_promotion(repo: HotdealRepository):
    now = now_kst()
    now_iso = now.isoformat(timespec="seconds")

    # chunk_size=2: [청크1: d1(교촌), d2(BHC)] / [청크2: d3(BBQ), d4(교촌-동일행사)]
    for idx, (did, bp, offset_sec) in enumerate(
        [
            ("dc_chicken#1", "교촌 허니콤보 반값", 1),
            ("dc_chicken#2", "BHC 뿌링클 할인", 2),
            ("dc_chicken#3", "BBQ 황올 할인", 3),
            ("dc_chicken#4", "교촌 허니콤보 50% 쿠폰", 4),
        ],
        start=1,
    ):
        ts = (now + timedelta(seconds=offset_sec)).isoformat(timespec="seconds")
        repo.save_deal(
            DealRecord(
                deal_id=did,
                status="PENDING",
                brand_product=bp,
                title=bp,
                source_post_ids=[did],
                posted_at=ts,
                expires_at="2099-12-31T23:59:59+09:00",
                post_url=f"https://example.com/{idx}",
                created_at=ts,
                updated_at=ts,
            )
        )

    def _embed(text: str) -> list[float]:
        if "교촌" in text:
            return _unit_vec(0)
        if "BHC" in text:
            return _unit_vec(1)
        return _unit_vec(2)

    fake_ai = FakeGenAIClient(
        responses=[
            # 청크 1 내부 통합 -> 중복 없음 (둘 다 메모리 ACTIVE 풀로 승격됨)
            InBatchDedupResult(groups=[]),
            # 청크 2 내부 통합 -> 중복 없음
            InBatchDedupResult(groups=[]),
            # 청크 2 DB 대조 -> 방금 청크 1이 승격한 dc_chicken#1과 dc_chicken#4를 매칭!
            DbDedupResult(matches=[DbDedupMatch(candidate_index=1, existing_deal_id="dc_chicken#1")]),
        ],
        embed_fn=_embed,
    )
    dedup = DealDedupService(repo=repo, genai_client=fake_ai, chunk_size=2)
    stats = dedup.run(now=now + timedelta(seconds=10))

    assert stats == {
        "pending_loaded": 4,
        "expired": 0,
        "promoted": 3,
        "merged_in_batch": 0,
        "merged_into_active": 1,
    }
    assert repo.get_pending_deals() == []
    assert repo.get_deal("dc_chicken#4") is None
    assert repo.get_deal("dc_chicken#1")["mention_count"] == 2
    assert len(repo.get_active_deals(now_iso=now_iso, limit=None)) == 3
    # 청크 2 DB 대조 프롬프트에 청크 1에서 승격된 dc_chicken#1이 포함되어야 함
    assert "dc_chicken#1" in fake_ai.calls[2]["contents"]


def test_dedup_respects_per_item_topk_and_6h_recent_window_and_skips_unrelated(repo: HotdealRepository):
    now = datetime(2026, 12, 28, 12, 0, tzinfo=KST)
    old_ts = (now - timedelta(days=3)).isoformat(timespec="seconds")
    recent_ts = (now - timedelta(hours=2)).isoformat(timespec="seconds")

    # 1) 60건의 오래된 ACTIVE 딜 적재 (rank 55에 신한 스벅 1+1, rank 56에 투썸 1+1)
    for deal_id, bp, vec in (
        ("naver_cafe#226019", "스타벅스 아메리카노 1+1", _unit_vec(1)),
        ("naver_cafe#226020", "투썸플레이스 케이크 50%", _unit_vec(2)),
    ):
        repo.promote_pending_deal(
            DealRecord(
                deal_id=deal_id,
                status="PENDING",
                brand_product=bp,
                title=bp,
                posted_at=old_ts,
                expires_at="2099-12-31T23:59:59+09:00",
                post_url=f"https://example.com/{deal_id}",
                created_at=old_ts,
                updated_at=old_ts,
            ).model_dump(),
            embedding=pack_embedding(vec),
            embedding_model=DEFAULT_GEMINI_EMBEDDING_MODEL,
            updated_at=old_ts,
        )

    for i in range(1, 59):
        ts = (now - timedelta(days=2) + timedelta(minutes=i)).isoformat(timespec="seconds")
        repo.promote_pending_deal(
            DealRecord(
                deal_id=f"dc_chicken#old{i}",
                status="PENDING",
                brand_product=f"오래된딜{i}",
                title=f"오래된딜{i}",
                posted_at=ts,
                expires_at="2099-12-31T23:59:59+09:00",
                post_url=f"https://example.com/old{i}",
                created_at=ts,
                updated_at=ts,
            ).model_dump(),
            embedding=pack_embedding(_unit_vec(0)),
            embedding_model=DEFAULT_GEMINI_EMBEDDING_MODEL,
            updated_at=ts,
        )

    # 2) 최근 6시간 이내 암호문 제목 ACTIVE 딜 (벡터 직교지만 최근 윈도우로 반드시 포함돼야 함)
    repo.promote_pending_deal(
        DealRecord(
            deal_id="dc_chicken#recent_cryptic",
            status="PENDING",
            brand_product="해피포인트 수향미밥 24개 2천원",
            title="해피포인트앱 2천원에 수향미밥 24개준다",
            posted_at=recent_ts,
            expires_at="2099-12-31T23:59:59+09:00",
            post_url="https://example.com/recent",
            created_at=recent_ts,
            updated_at=recent_ts,
        ).model_dump(),
        embedding=pack_embedding(_unit_vec(3)),
        embedding_model=DEFAULT_GEMINI_EMBEDDING_MODEL,
        updated_at=recent_ts,
    )

    # PENDING 2건: 서로 다른 장기 브랜드 (건별 Top-K로 둘 다 보장돼야 함)
    for pid, bp in (
        ("dc_chicken#p_sbux", "스벅 아아 1+1"),
        ("dc_chicken#p_twosome", "투썸 케이크 반값"),
    ):
        repo.save_deal(
            DealRecord(
                deal_id=pid,
                status="PENDING",
                brand_product=bp,
                title=bp,
                posted_at=now.isoformat(timespec="seconds"),
                expires_at="2099-12-31T23:59:59+09:00",
                post_url=f"https://example.com/{pid}",
                created_at=now.isoformat(timespec="seconds"),
                updated_at=now.isoformat(timespec="seconds"),
            )
        )

    def _embed(text: str) -> list[float]:
        if "스벅" in text or "스타벅스" in text:
            return _unit_vec(1)
        if "투썸" in text:
            return _unit_vec(2)
        if "완전신규" in text:
            return _unit_vec(7)
        return _unit_vec(0)

    fake_ai = FakeGenAIClient(
        responses=[
            InBatchDedupResult(groups=[]),
            DbDedupResult(
                matches=[
                    DbDedupMatch(candidate_index=0, existing_deal_id="naver_cafe#226019"),
                    DbDedupMatch(candidate_index=1, existing_deal_id="naver_cafe#226020"),
                ]
            ),
        ],
        embed_fn=_embed,
    )
    dedup = DealDedupService(repo=repo, genai_client=fake_ai, per_item_top_k=1)
    stats = dedup.run(now=now)
    assert stats["merged_into_active"] == 2
    assert stats["promoted"] == 0

    db_prompt = fake_ai.calls[1]["contents"]
    assert "naver_cafe#226019" in db_prompt
    assert "naver_cafe#226020" in db_prompt
    # 최근 6시간 윈도우로 직교 벡터의 최근 딜도 함께 전달됨
    assert "dc_chicken#recent_cryptic" in db_prompt

    # 3) 최근 6시간 ACTIVE가 없고 모든 ACTIVE와 벡터가 직교인 신규 브랜드 -> DB 대조 LLM 호출 스킵!
    later = now + timedelta(hours=10)
    repo.save_deal(
        DealRecord(
            deal_id="dc_chicken#p_brand_new",
            status="PENDING",
            brand_product="완전신규도넛 50% 할인",
            title="완전신규도넛 반값",
            posted_at=later.isoformat(timespec="seconds"),
            expires_at="2099-12-31T23:59:59+09:00",
            post_url="https://example.com/new",
            created_at=later.isoformat(timespec="seconds"),
            updated_at=later.isoformat(timespec="seconds"),
        )
    )
    calls_before = len(fake_ai.calls)
    stats_skip = dedup.run(now=later)
    assert stats_skip["promoted"] == 1
    assert len(fake_ai.calls) == calls_before  # LLM 호출 0회 (즉시 ACTIVE 승격)


def test_dedup_lazy_backfills_legacy_active_embeddings_and_preserves_on_merge(repo: HotdealRepository):
    now = now_kst()
    now_iso = now.isoformat(timespec="seconds")

    # embedding 없는 레거시 ACTIVE 딜 저장
    repo.save_deal(
        DealRecord(
            deal_id="naver_cafe#legacy1",
            status="ACTIVE",
            brand_product="버거킹 와퍼 50% 할인",
            title="버거킹 와퍼 반값",
            source_post_ids=["naver_cafe#legacy1"],
            posted_at=now_iso,
            expires_at="2099-12-31T23:59:59+09:00",
            post_url="https://example.com/legacy1",
            created_at=now_iso,
            updated_at=now_iso,
        )
    )
    assert repo.get_deal("naver_cafe#legacy1").get("embedding") is None

    # 신규 PENDING 딜 추가
    repo.save_deal(
        DealRecord(
            deal_id="dc_chicken#bk2",
            status="PENDING",
            brand_product="버거킹 와퍼 반값 쿠폰",
            title="버거킹 와퍼 50%",
            source_post_ids=["dc_chicken#bk2"],
            posted_at=now_iso,
            expires_at="2099-12-31T23:59:59+09:00",
            post_url="https://example.com/bk2",
            created_at=now_iso,
            updated_at=now_iso,
        )
    )

    fake_ai = FakeGenAIClient(
        responses=[DbDedupResult(matches=[DbDedupMatch(candidate_index=0, existing_deal_id="naver_cafe#legacy1")])],
        embed_fn=lambda _: [0.3, 0.4, 0.5, 0.6],
    )
    dedup = DealDedupService(repo=repo, genai_client=fake_ai)
    stats = dedup.run(now=now)

    assert stats["merged_into_active"] == 1
    legacy = repo.get_deal("naver_cafe#legacy1")
    assert legacy["mention_count"] == 2
    assert isinstance(legacy["embedding"], Binary)
    restored = unpack_embedding(legacy["embedding"])
    assert len(restored) == 4
    assert cosine_similarity(restored, [0.3, 0.4, 0.5, 0.6]) == pytest.approx(1.0, rel=1e-3)


def test_expired_pending_and_search_past_excludes_pending(repo: HotdealRepository):
    now = now_kst()
    now_iso = now.isoformat(timespec="seconds")

    # 1) 멀티모달 추출에서 이미 만료된 딜 -> PENDING 대신 즉시 EXPIRED 저장
    fake_ai = FakeGenAIClient(
        responses=[
            RefinedPostResult(
                is_deal=True,
                status="EXPIRED",
                brand_product="마감된 치킨 쿠폰",
                expires_at="2020-01-01T10:00:00+09:00",
                summary_ko="이미 종료된 딜",
            )
        ]
    )
    refiner = DealRefinerService(repo=repo, genai_client=fake_ai)
    res = refiner.process_batch(
        [
            RawPost(
                source="dc_chicken",
                source_post_id="exp1",
                title="치킨 할인 종료됨",
                content="끝남",
                post_url="https://example.com/exp1",
                posted_at=now_iso,
            )
        ]
    )
    assert res["created"] == 1
    assert res["expired"] == 1
    assert res["pending"] == 0
    assert repo.get_deal("dc_chicken#exp1")["status"] == "EXPIRED"

    # 2) 아직 유효한 PENDING 딜은 search_past_deals에서 제외돼야 함
    repo.save_deal(
        DealRecord(
            deal_id="dc_chicken#pend_valid",
            status="PENDING",
            brand_product="네네치킨 특가",
            title="네네치킨 할인",
            posted_at=now_iso,
            expires_at="2099-12-31T23:59:59+09:00",
            post_url="https://example.com/pend_valid",
            created_at=now_iso,
            updated_at=now_iso,
        )
    )
    assert repo.search_past_deals("네네치킨") == []

    # 3) 기한이 지난 PENDING 딜은 Dedup 실행 시 ACTIVE 승격 없이 EXPIRED 전환
    repo.save_deal(
        DealRecord(
            deal_id="dc_chicken#pend_old",
            status="PENDING",
            brand_product="지난 쿠폰",
            title="지난 쿠폰",
            posted_at="2020-01-01T09:00:00+09:00",
            expires_at="2020-01-01T21:00:00+09:00",
            post_url="https://example.com/pend_old",
            created_at="2020-01-01T09:00:00+09:00",
            updated_at="2020-01-01T09:00:00+09:00",
        )
    )
    dedup = DealDedupService(repo=repo, genai_client=FakeGenAIClient())
    stats = dedup.run(now=now)
    assert stats["expired"] == 1
    assert stats["promoted"] == 1
    assert repo.get_deal("dc_chicken#pend_old")["status"] == "EXPIRED"
    assert repo.get_deal("dc_chicken#pend_valid")["status"] == "ACTIVE"
    assert len(repo.search_past_deals("네네치킨")) == 1


def test_deterministic_url_dedup_in_pending_and_against_active(repo: HotdealRepository):
    now_iso = now_kst_iso()
    fake_ai = FakeGenAIClient(
        responses=[
            # Batch 1: 동일 action_url(UTM/끝 슬래시 차이) 2건 추출 -> Dedup URL 1차 병합으로 LLM 0회!
            RefinedPostResult(
                is_deal=True,
                status="ACTIVE",
                brand_product="키링 배민 5,000원 쿠폰",
                platform="배달의민족",
                action_url="https://agentic.shopport.ai/keyring/gift/FHnaMmJmSe?utm_source=dc",
                expires_at="2099-12-31T23:59:59+09:00",
                summary_ko="배민 5천원권 링크",
            ),
            RefinedPostResult(
                is_deal=True,
                status="ACTIVE",
                brand_product="배민 5천원 공짜",
                platform="키링 앱",
                action_url="https://www.agentic.shopport.ai/keyring/gift/FHnaMmJmSe/",
                expires_at="2099-12-31T23:59:59+09:00",
                summary_ko="배민 5천원 공짜 쿠폰",
            ),
            # Batch 2: 같은 링크로 또 유입 -> Dedup URL 1차 매칭으로 LLM 0회!
            RefinedPostResult(
                is_deal=True,
                status="ACTIVE",
                brand_product="키링 5천원",
                platform="배민",
                action_url="https://agentic.shopport.ai/keyring/gift/FHnaMmJmSe?utm_medium=share",
                expires_at="2099-12-31T23:59:59+09:00",
                summary_ko="배민 키링 5천원",
            ),
        ]
    )
    refiner = DealRefinerService(repo=repo, genai_client=fake_ai)
    dedup = DealDedupService(repo=repo, genai_client=fake_ai)

    p1 = RawPost(
        source="dc_chicken",
        source_post_id="1001",
        title="키링 배민 5000원",
        post_url="https://gall.dcinside.com/1001",
        posted_at=now_iso,
        like_count=5,
    )
    p2 = RawPost(
        source="dc_chicken",
        source_post_id="1002",
        title="키링 5천원 꿀팁",
        post_url="https://gall.dcinside.com/1002",
        posted_at=now_iso,
        like_count=20,
    )
    refiner.process_batch([p1, p2])
    d1 = dedup.run()
    assert d1["promoted"] == 1
    assert d1["merged_in_batch"] == 1
    assert repo.get_deal("dc_chicken#1001") is None
    assert repo.get_post("dc_chicken#1001")["deal_id"] == "dc_chicken#1002"
    # 멀티모달 추출 2회만 호출 (Dedup LLM 호출 0회)
    assert len(fake_ai.calls) == 2

    p3 = RawPost(
        source="naver_cafe",
        source_post_id="2001",
        title="배민 5천원 키링",
        post_url="https://cafe.naver.com/2001",
        posted_at=now_iso,
    )
    refiner.process_batch([p3])
    d2 = dedup.run()
    assert d2["promoted"] == 0
    assert d2["merged_into_active"] == 1
    assert len(fake_ai.calls) == 3  # 멀티모달 추출 1회만 추가, Dedup LLM 호출 0회
    assert repo.get_deal("dc_chicken#1002")["mention_count"] == 3
    assert repo.get_post("naver_cafe#2001")["deal_id"] == "dc_chicken#1002"


def test_1_to_1_roundup_and_not_deal_filtering(repo: HotdealRepository):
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
    service = DealRefinerService(repo=repo, genai_client=fake_ai)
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
    assert res["pending"] == 1
    assert res["not_deal"] == 1
    assert res["deal_ids"] == ["naver_cafe#225075"]
    assert repo.get_deal("naver_cafe#225075")["status"] == "PENDING"
    assert repo.get_post("naver_cafe#225075")["deal_id"] == "naver_cafe#225075"
    assert repo.get_post("dc_chicken#999")["is_deal"] is False


def test_track2_briefing_sorts_by_popularity_and_expires_overdue(repo: HotdealRepository, discord: FakeDiscord):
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

    res1 = run_briefing(repo, discord)
    assert res1 == {"expired": 1, "briefed_deals": 2, "sent": 1}
    assert repo.get_deal("dc_chicken#old")["status"] == "EXPIRED"
    msg = discord.sent[0]
    assert msg.startswith("**") and "총 2건**" in msg
    assert msg.index("배라 쿼터 9,900원") < msg.index("일반 카페 할인")
    assert "[바로가기](<https://toss.im/event/br>)" in msg
    assert "[원문](<https://example.com/hot>)" in msg
    assert "👍" not in msg and "📂" not in msg and "🍽" not in msg

    res2 = run_briefing(repo, discord)
    assert res2 == {"expired": 0, "briefed_deals": 0, "sent": 0}


def test_briefing_sends_all_deals_across_multiple_pages(repo: HotdealRepository, discord: FakeDiscord):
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

    res = run_briefing(repo, discord)
    assert res == {"expired": 0, "briefed_deals": 18, "sent": 1}
    assert len(discord.sent) == 2
    assert "총 18건 (1/2)" in discord.sent[0]
    assert "총 18건 (2/2)" in discord.sent[1]
    assert repo.get_active_deals(only_unbriefed=True) == []


def test_track3_chat_commands_and_id_selection_rendering(
    repo: HotdealRepository,
    discord: FakeDiscord,
    test_settings: Settings,
):
    repo.save_deal(
        DealRecord(
            deal_id="naver_cafe#br1",
            status="ACTIVE",
            brand_product="배스킨라빈스 쿼터 9,900원",
            platform="토스페이",
            effective_price_krw=9900,
            action_url="https://toss.im/event/br1",
            posted_at="2026-11-28T10:00:00+09:00",
            expires_at="2099-12-31T23:59:59+09:00",
            post_url="https://example.com/br1",
            created_at="2026-11-28T10:00:00+09:00",
            updated_at="2026-11-28T10:00:00+09:00",
        )
    )
    repo.save_deal(
        DealRecord(
            deal_id="dc_chicken#past1",
            status="EXPIRED",
            brand_product="BHC 뿌링클 13,500원",
            platform="요기요",
            effective_price_krw=13500,
            posted_at="2026-11-20T10:00:00+09:00",
            expires_at="2026-11-20T22:00:00+09:00",
            post_url="https://example.com/past1",
            created_at="2026-11-20T10:00:00+09:00",
            updated_at="2026-11-20T10:00:00+09:00",
        )
    )
    fake_ai = FakeGenAIClient(
        responses=[
            ChatDealSelection(
                intro="현재 진행 중인 배스킨라빈스 할인입니다.",
                deal_ids=["naver_cafe#br1", "ghost#999"],
            ),
            ChatDealSelection(past_search_keyword="뿌링클"),
            ChatDealSelection(
                intro="최근 뿌링클 최저가는 요기요 13,500원이었습니다.",
                deal_ids=["dc_chicken#past1"],
            ),
        ]
    )
    chat = HotdealChatService(repo=repo, settings=test_settings, genai_client=fake_ai)

    assert "먹거리 핫딜 비서" in chat.handle_help()

    brief_reply = chat.handle_brief(discord)
    assert "신규브리핑 1건" in brief_reply
    assert len(discord.sent) == 1

    ans_active = chat.handle_question("배라 할인 있어?")
    assert "**현재 진행 중인 배스킨라빈스 할인입니다.**" in ans_active
    assert "[바로가기](<https://toss.im/event/br1>)" in ans_active
    assert "[원문](<https://example.com/br1>)" in ans_active
    assert "ghost#999" not in ans_active
    assert len(fake_ai.calls) == 1

    ans_past = chat.handle_question("최근에 뿌링클 얼마까지 떨어졌었어?")
    assert "13,500원" in ans_past
    assert "(종료)" in ans_past
    assert "[원문](<https://example.com/past1>)" in ans_past
    assert len(fake_ai.calls) == 3


def test_threshold_briefing(
    repo: HotdealRepository,
    discord: FakeDiscord,
    test_settings: Settings,
):
    cfg = test_settings.model_copy(update={"briefing_threshold": 3})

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

    assert run_threshold_briefing(repo, discord, settings=cfg, now=datetime(2026, 11, 28, 14, 0, tzinfo=KST)) is None
    assert len(discord.sent) == 0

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

    res = run_threshold_briefing(repo, discord, settings=cfg, now=datetime(2026, 11, 28, 1, 0, tzinfo=KST))
    assert res == {"expired": 0, "briefed_deals": 3, "sent": 1}
    assert len(discord.sent) == 1

    res_slot = run_briefing(repo, discord, settings=cfg, now=datetime(2026, 11, 28, 17, 0, tzinfo=KST))
    assert res_slot == {"expired": 0, "briefed_deals": 0, "sent": 0}


def test_get_dynamodb_resource_uses_aws_default_credential_chain(
    test_settings: Settings,
    monkeypatch: pytest.MonkeyPatch,
):
    captured: list[dict[str, object]] = []

    def fake_resource(service: str, **kwargs: object) -> dict[str, object]:
        captured.append({"service": service, **kwargs})
        return {"ok": True}

    monkeypatch.setattr("backend.db.client.boto3.resource", fake_resource)

    get_dynamodb_resource(test_settings)
    assert captured == [{"service": "dynamodb", "region_name": "ap-northeast-2"}]


def test_gemini_client_forces_v1beta_api_version(test_settings: Settings):
    cfg = test_settings.model_copy(update={"google_api_key": "dummy-key"})
    client = GeminiClient(settings=cfg)._get_client()
    assert hasattr(client, "decisions")
    http_opts = client._api_client._http_options
    assert http_opts.api_version == "v1beta"
    assert http_opts.retry_options.attempts == 4
    assert http_opts.retry_options.http_status_codes == [429, 503]

    cfg3 = _build_thinking_config("gemini-3.5-flash-lite", "low")
    assert cfg3.thinking_level is not None and cfg3.thinking_level.value == "LOW"
    cfg25 = _build_thinking_config("gemini-2.5-flash-lite", "low")
    assert cfg25.thinking_budget == 0


def test_gemini_client_evaluate_decisions_multimodal_and_parsing(test_settings: Settings):
    fake_ai = FakeGenAIClient(
        decision_responses=[
            {"is_actionable_deal": 0.91, "is_target_category": 0.82},
            {"is_actionable_deal": 0.77},  # 누락 키 검증
        ]
    )
    gem = GeminiClient(settings=test_settings, client=fake_ai)
    images = [
        EncodedImage(mime_type="image/jpeg", data_b64=base64.b64encode(b"img1").decode()),
        EncodedImage(mime_type="image/png", data_b64=base64.b64encode(b"img2").decode()),
        EncodedImage(mime_type="image/jpeg", data_b64=""),  # 빈 데이터 제외
        EncodedImage(mime_type="image/jpeg", data_b64=base64.b64encode(b"img3").decode()),
        EncodedImage(mime_type="image/jpeg", data_b64=base64.b64encode(b"img4").decode()),  # 상위 3장 제한
    ]
    questions = {
        "is_actionable_deal": {"type": "noul", "instructions": "딜인가?"},
        "is_target_category": {"type": "noul", "instructions": "대상인가?"},
    }
    probs = gem.evaluate_decisions(prompt="배라 쿼터 할인", questions=questions, images=images)
    assert probs == {"is_actionable_deal": 0.91, "is_target_category": 0.82}

    call = fake_ai.decision_calls[0]
    assert call["model"] == "gemini-decision-2"
    assert call["questions"] == questions
    assert call["input"][0] == {"type": "text", "text": "배라 쿼터 할인"}
    # images[:3] 슬라이스 후 빈 data_b64 1건이 제외되어 이미지 2장 전달
    assert len(call["input"]) == 3
    assert call["input"][1]["mime_type"] == "image/jpeg"
    assert call["input"][2]["mime_type"] == "image/png"

    with pytest.raises(RuntimeError, match="is_target_category"):
        gem.evaluate_decisions(prompt="테스트", questions=questions)


def test_decision_gate_service_pass_and_block_reasons(test_settings: Settings):
    fake_ai = FakeGenAIClient(
        decision_responses=[
            {"is_actionable_deal": 0.80, "is_target_category": 0.70, "is_personal_chatter_or_review": 0.20},
            {"is_actionable_deal": 0.39, "is_target_category": 0.90, "is_personal_chatter_or_review": 0.10},
            {"is_actionable_deal": 0.90, "is_target_category": 0.39, "is_personal_chatter_or_review": 0.10},
            {"is_actionable_deal": 0.90, "is_target_category": 0.90, "is_personal_chatter_or_review": 0.60},
        ]
    )
    gate = DecisionGateService(gemini=GeminiClient(settings=test_settings, client=fake_ai))
    post = RawPost(
        source="naver_cafe",
        source_post_id="g1",
        title="배민 5천원 쿠폰",
        content="배민에서 5천원 할인 쿠폰 배포합니다.",
        post_url="https://example.com/g1",
        posted_at=now_kst_iso(),
    )

    ok = gate.evaluate(post, now_kst_iso())
    assert ok.passed is True
    assert ok.reasons == ()
    assert "deal=0.80" in ok.format_summary()

    b_deal = gate.evaluate(post, now_kst_iso())
    assert b_deal.passed is False and any("deal=" in r for r in b_deal.reasons)

    b_cat = gate.evaluate(post, now_kst_iso())
    assert b_cat.passed is False and any("cat=" in r for r in b_cat.reasons)

    b_rev = gate.evaluate(post, now_kst_iso())
    assert b_rev.passed is False and any("rev=" in r for r in b_rev.reasons)


def test_refiner_decision_gate_blocks_without_calling_extractor_and_keeps_skip_reason_none(
    repo: HotdealRepository,
):
    now_iso = now_kst_iso()
    fake_ai = FakeGenAIClient(
        decision_responses=[
            {"is_actionable_deal": 0.08, "is_target_category": 0.02, "is_personal_chatter_or_review": 0.93},
        ]
    )
    refiner = DealRefinerService(repo=repo, genai_client=fake_ai)
    post = RawPost(
        source="dc_chicken",
        source_post_id="gate_block_1",
        title="황올 9500원 컷 ㅅㅅㅅ",
        content="쿠폰이랑 카드할인 겹쳐서 시켜먹었다 개꿀",
        post_url="https://example.com/gate_block_1",
        posted_at=now_iso,
    )
    stats = refiner.process_batch([post])
    assert stats["gate_blocked"] == 1
    assert stats["not_deal"] == 0
    assert stats["created"] == 0
    assert fake_ai.calls == []
    assert len(fake_ai.decision_calls) == 1
    assert repo.get_pending_deals() == []

    saved_post = repo.get_post("dc_chicken#gate_block_1")
    assert saved_post is not None
    assert saved_post["is_deal"] is False
    assert saved_post.get("skip_reason") is None

    rejected = repo.list_llm_rejected_posts(since_iso="2020-01-01T00:00:00+09:00")
    assert any(r["post_id"] == "dc_chicken#gate_block_1" for r in rejected)


def test_refiner_decision_gate_error_does_not_persist_post_or_call_extractor(repo: HotdealRepository):
    now_iso = now_kst_iso()
    fake_ai = FakeGenAIClient(decision_responses=[RuntimeError("decisions boom")])
    refiner = DealRefinerService(repo=repo, genai_client=fake_ai)
    post = RawPost(
        source="naver_cafe",
        source_post_id="gate_err_1",
        title="스타벅스 1+1 이벤트",
        content="스타벅스 아메리카노 1+1 쿠폰 선착순 발급",
        post_url="https://example.com/gate_err_1",
        posted_at=now_iso,
    )
    stats = refiner.process_batch([post])
    assert stats["gate_blocked"] == 0
    assert stats["created"] == 0
    assert fake_ai.calls == []
    assert repo.get_post("naver_cafe#gate_err_1") is None
    assert repo.get_pending_deals() == []


def test_gemini_client_embed_texts_model_branches(test_settings: Settings):
    fake_ai = FakeGenAIClient()
    gem = GeminiClient(settings=test_settings, client=fake_ai)

    # 1) gemini-embedding-2: 접두어 방식, task_type 미전달
    vecs2 = gem.embed_texts(["배민 5천원 쿠폰"], model="gemini-embedding-2", output_dimensionality=768)
    assert len(vecs2) == 1
    call2 = fake_ai.embed_calls[0]
    assert call2["model"] == "gemini-embedding-2"
    assert call2["contents"] == ["task: sentence similarity | query: 배민 5천원 쿠폰"]
    assert call2["config"].task_type is None
    assert call2["config"].output_dimensionality == 768

    # 2) gemini-embedding-001: task_type=SEMANTIC_SIMILARITY, 접두어 없음
    vecs1 = gem.embed_texts(["배민 5천원 쿠폰"], model="gemini-embedding-001", output_dimensionality=512)
    assert len(vecs1) == 1
    call1 = fake_ai.embed_calls[1]
    assert call1["model"] == "gemini-embedding-001"
    assert call1["contents"] == ["배민 5천원 쿠폰"]
    assert call1["config"].task_type == "SEMANTIC_SIMILARITY"
    assert call1["config"].output_dimensionality == 512


def test_format_deal_for_dedup_includes_title_and_normalized_url():
    line = format_deal_for_dedup(
        "[0]",
        {
            "brand_product": "배민 키링 5천원 쿠폰",
            "title": "키링 받아가라 배민 5000원이다",
            "platform": "배달의민족",
            "effective_price_krw": 0,
            "action_url": "https://www.agentic.shopport.ai/keyring/gift/FHnaMmJmSe/?utm_source=dc#top",
            "summary_ko": "배민 5천원권 증정",
        },
    )
    assert "원문제목: 키링 받아가라 배민 5000원이다" in line
    assert "링크: https://agentic.shopport.ai/keyring/gift/FHnaMmJmSe" in line
    assert "utm_source" not in line


def test_merge_deal_fields_preserves_long_expiry_and_shortens_on_expired():
    existing_active = {
        "status": "ACTIVE",
        "expires_at": "2099-12-31T23:59:59+09:00",
        "source_post_ids": ["naver_cafe#1"],
        "mention_count": 1,
    }
    incoming_short_active = {
        "status": "ACTIVE",
        "expires_at": "2026-12-29T12:00:00+09:00",
        "source_post_ids": ["dc_chicken#2"],
    }
    merged_active = merge_deal_fields(existing_active, incoming_short_active)
    assert merged_active["status"] == "ACTIVE"
    assert merged_active["expires_at"] == "2099-12-31T23:59:59+09:00"

    incoming_expired = {
        "status": "EXPIRED",
        "expires_at": "2026-12-29T10:00:00+09:00",
        "source_post_ids": ["dc_chicken#3"],
    }
    merged_expired = merge_deal_fields(existing_active, incoming_expired)
    assert merged_expired["status"] == "EXPIRED"
    assert merged_expired["expires_at"] == "2026-12-29T10:00:00+09:00"


def test_merge_duplicate_deal_preserves_briefed_and_embedding_metadata(repo: HotdealRepository):
    now_iso = now_kst_iso()
    packed = pack_embedding([0.2, 0.4, 0.6, 0.8])
    repo.promote_pending_deal(
        DealRecord(
            deal_id="naver_cafe#b_keep",
            status="PENDING",
            brand_product="스타벅스 1+1",
            title="신한 스벅 1+1",
            source_post_ids=["naver_cafe#b_keep"],
            briefed=True,
            posted_at=now_iso,
            expires_at="2099-12-31T23:59:59+09:00",
            post_url="https://example.com/keep",
            created_at=now_iso,
            updated_at=now_iso,
        ).model_dump(),
        embedding=packed,
        embedding_model=DEFAULT_GEMINI_EMBEDDING_MODEL,
        updated_at=now_iso,
    )

    incoming = DealRecord(
        deal_id="dc_chicken#b_dup",
        status="PENDING",
        brand_product="스벅 아아 1+1",
        title="스벅 1+1",
        source_post_ids=["dc_chicken#b_dup"],
        briefed=False,
        posted_at=now_iso,
        expires_at="2026-12-29T12:00:00+09:00",
        post_url="https://example.com/dup",
        created_at=now_iso,
        updated_at=now_iso,
    )
    updated = repo.merge_duplicate_deal("naver_cafe#b_keep", incoming)
    assert updated is not None
    assert updated["briefed"] is True
    assert updated["mention_count"] == 2
    assert updated["expires_at"] == "2099-12-31T23:59:59+09:00"
    assert updated["embedding_model"] == DEFAULT_GEMINI_EMBEDDING_MODEL
    assert isinstance(updated["embedding"], Binary)

    persisted = repo.get_deal("naver_cafe#b_keep")
    assert persisted["briefed"] is True
    assert persisted["embedding_model"] == DEFAULT_GEMINI_EMBEDDING_MODEL
    assert isinstance(persisted["embedding"], Binary)


def test_dedup_reembeds_when_embedding_model_changes(repo: HotdealRepository):
    now = now_kst()
    now_iso = now.isoformat(timespec="seconds")

    # 구버전 embedding_model로 저장된 ACTIVE 딜
    repo.promote_pending_deal(
        DealRecord(
            deal_id="naver_cafe#old_model",
            status="PENDING",
            brand_product="배민 3천원 쿠폰",
            title="배민 3천원",
            source_post_ids=["naver_cafe#old_model"],
            posted_at=now_iso,
            expires_at="2099-12-31T23:59:59+09:00",
            post_url="https://example.com/old_model",
            created_at=now_iso,
            updated_at=now_iso,
        ).model_dump(),
        embedding=pack_embedding([1.0, 0.0, 0.0, 0.0]),
        embedding_model="gemini-embedding-001",
        updated_at=now_iso,
    )
    repo.save_deal(
        DealRecord(
            deal_id="dc_chicken#new_pend",
            status="PENDING",
            brand_product="배민 3천원 할인",
            title="배민 3000원",
            source_post_ids=["dc_chicken#new_pend"],
            posted_at=now_iso,
            expires_at="2099-12-31T23:59:59+09:00",
            post_url="https://example.com/new_pend",
            created_at=now_iso,
            updated_at=now_iso,
        )
    )

    fake_ai = FakeGenAIClient(
        responses=[DbDedupResult(matches=[])],
        embed_fn=lambda _: [0.0, 1.0, 0.0, 0.0],
    )
    dedup = DealDedupService(repo=repo, genai_client=fake_ai)
    dedup.run(now=now)

    old_deal = repo.get_deal("naver_cafe#old_model")
    assert old_deal["embedding_model"] == DEFAULT_GEMINI_EMBEDDING_MODEL
    assert cosine_similarity(unpack_embedding(old_deal["embedding"]), [0.0, 1.0, 0.0, 0.0]) == pytest.approx(
        1.0, rel=1e-3
    )
    new_deal = repo.get_deal("dc_chicken#new_pend")
    assert new_deal["embedding_model"] == DEFAULT_GEMINI_EMBEDDING_MODEL


def test_refiner_upserts_post_before_saving_pending_deal(
    repo: HotdealRepository,
    monkeypatch: pytest.MonkeyPatch,
):
    call_order: list[str] = []
    orig_upsert = repo.upsert_post
    orig_save = repo.save_deal

    def _spy_upsert(post_rec):
        call_order.append("upsert_post")
        return orig_upsert(post_rec)

    def _spy_save(deal_rec):
        call_order.append("save_deal")
        return orig_save(deal_rec)

    monkeypatch.setattr(repo, "upsert_post", _spy_upsert)
    monkeypatch.setattr(repo, "save_deal", _spy_save)

    fake_ai = FakeGenAIClient(
        responses=[
            RefinedPostResult(
                is_deal=True,
                status="ACTIVE",
                brand_product="KFC 징거버거 1,000원",
                expires_at="2099-12-31T23:59:59+09:00",
                summary_ko="KFC 징거버거 1천원 할인",
            )
        ]
    )
    refiner = DealRefinerService(repo=repo, genai_client=fake_ai)
    refiner.process_batch(
        [
            RawPost(
                source="dc_chicken",
                source_post_id="ord1",
                title="KFC 징거버거 천원",
                content="할인 정보",
                post_url="https://example.com/ord1",
                posted_at=now_kst_iso(),
            )
        ]
    )
    assert call_order == ["upsert_post", "save_deal"]
