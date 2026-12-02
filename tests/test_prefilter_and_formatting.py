"""1차 규칙 필터링, 포맷터, 이미지 리사이저 단위 테스트."""

from __future__ import annotations

import io
from datetime import datetime

from PIL import Image

from backend.services.discord_client import parse_webhook_urls, split_discord_chunks
from backend.services.formatting import (
    default_expires_at,
    format_briefing_messages,
    format_freshness,
    format_qa_response,
)
from backend.services.prefilter import run_prefilter
from collector.base import resize_image_to_base64
from collector.dcinside import parse_dc_datetime
from shared.config import KST
from shared.schemas import RawPost


def _make_post(
    title: str,
    content: str = "",
    source: str = "dc_chicken",
    author: str = "",
    author_id: str = "",
    image_urls: list[str] | None = None,
    action_urls: list[str] | None = None,
) -> RawPost:
    return RawPost(
        source=source,
        source_post_id="1001",
        title=title,
        content=content,
        author=author,
        author_id=author_id,
        image_urls=image_urls or [],
        action_urls=action_urls or [],
        post_url="https://gall.dcinside.com/board/view/?id=chicken&no=1001",
        posted_at="2026-11-27T12:00:00+09:00",
    )


def test_prefilter_unified_3_tier_blacklist():
    # [종료]/(품절) 말머리 제목도 1차 필터는 통과해 2차 정제(EXPIRED 판정)로 넘김
    assert (
        run_prefilter(
            _make_post("[종료] 메가커피 1000원 쿠폰", image_urls=["https://img.example/1.jpg"]),
        )[0]
        is True
    )
    assert run_prefilter(_make_post("(품절) 뿌링클 50% 할인"))[0] is True

    # SEED 기본 차단 없이 block_keywords=None이면 정상 통과
    assert run_prefilter(_make_post("11/27 OX 퀴즈 정답", content="정답은 3번입니다 이벤트 참여하세요"))[0] is True

    # 2순위: DB 차단 규칙 (공백 무시 매칭 + 원본 키워드 반환) -> 이미지/링크가 있어도 무조건 탈락
    passed3, reason3, matched_kw = run_prefilter(
        _make_post(
            "11/27 신한 SOL OX퀴즈 정답",
            source="naver_cafe",
            image_urls=["https://img.example/quiz.jpg"],
            action_urls=["https://quiz.example"],
        ),
        block_keywords=["OX 퀴즈"],
    )
    assert passed3 is False
    assert reason3 == "blocked_rule:OX 퀴즈"
    assert matched_kw == "OX 퀴즈"

    passed4, reason4, matched_kw4 = run_prefilter(
        _make_post("신한 슈퍼Sol룰렛 당첨 공유", source="naver_cafe"),
        block_keywords=["슈퍼 Sol 룰렛"],
    )
    assert passed4 is False
    assert reason4 == "blocked_rule:슈퍼 Sol 룰렛"
    assert matched_kw4 == "슈퍼 Sol 룰렛"

    # 3순위 (디시·네이버 동일): 자짤 이미지가 붙어도 본문 15자 미만 + 숫자/혜택어/링크 없으면 탈락
    for src in ("dc_chicken", "naver_cafe"):
        p_jajal, r_jajal, _ = run_prefilter(
            _make_post("오늘 치킨 땡기네", content="뭐먹지 ㅋㅋ", source=src, image_urls=["https://img/meme.jpg"])
        )
        assert p_jajal is False
        assert r_jajal == "short_low_signal_post"

    # 3순위 통과 케이스들: 숫자 / 핵심 혜택어 / 외부 링크 / 본문 15자 이상
    assert run_prefilter(_make_post("ㅅㅌㅂㅅ 990원 떴어요", source="naver_cafe"))[0] is True
    assert run_prefilter(_make_post("배민 쿠폰 뜸", source="dc_chicken"))[0] is True
    assert run_prefilter(_make_post("지금 달리세요", action_urls=["https://baemin.go.link/a"]))[0] is True
    assert run_prefilter(_make_post("오늘 뜬 정보", content="이거 방금 결제해보니 진짜 싸게 먹히네요 강추"))[0] is True


def test_prefilter_source_scoped_block_author():
    blocked = ["dc_chicken#troll_uid", "dc_chicken#ㅇㅇ-223.39", "dc_chicken#kim"]

    # 같은 소스 + 정확히 일치하는 고닉/유동 -> 할인 제목이어도 즉시 차단
    passed_uid, reason_uid, matched_uid = run_prefilter(
        _make_post("치킨 5000원 할인", source="dc_chicken", author="어그로", author_id="troll_uid"),
        block_authors=blocked,
    )
    assert passed_uid is False
    assert reason_uid == "blocked_author:dc_chicken#troll_uid"
    assert matched_uid == "dc_chicken#troll_uid"

    passed_ip, reason_ip, _ = run_prefilter(
        _make_post("치킨 5000원 할인", source="dc_chicken", author="ㅇㅇ", author_id="ㅇㅇ-223.39"),
        block_authors=blocked,
    )
    assert passed_ip is False
    assert reason_ip == "blocked_author:dc_chicken#ㅇㅇ-223.39"

    # 다른 IP 유동닉은 통과
    assert (
        run_prefilter(
            _make_post("치킨 5000원 할인", source="dc_chicken", author="ㅇㅇ", author_id="ㅇㅇ-118.235"),
            block_authors=blocked,
        )[0]
        is True
    )

    # 커뮤니티 격리: 같은 author_id라도 naver_cafe나 신규 커뮤니티(fmkorea)에서는 차단되지 않음
    for other_src in ("naver_cafe", "fmkorea"):
        assert (
            run_prefilter(
                _make_post("치킨 5000원 할인", source=other_src, author="어그로", author_id="troll_uid"),
                block_authors=blocked,
            )[0]
            is True
        )

    # 부분 문자열 오탐 방지: dc_chicken#kim 차단이 dc_chicken#kimchi를 막지 않음
    assert (
        run_prefilter(
            _make_post("치킨 5000원 할인", source="dc_chicken", author="김치", author_id="kimchi"),
            block_authors=blocked,
        )[0]
        is True
    )


def test_default_expires_at_adds_12_hours():
    exp = default_expires_at("2026-11-27T10:00:00+09:00", hours=12)
    assert exp == "2026-11-27T22:00:00+09:00"


def test_format_freshness_today():
    now = datetime(2026, 11, 27, 14, 0, 0, tzinfo=KST)
    fresh = format_freshness("2026-11-27T12:00:00+09:00", "2026-11-27T23:59:59+09:00", now=now)
    assert fresh == "오늘 23:59 마감 · 2시간 전"


def test_format_briefing_messages_markdown_pagination_and_no_emoji():
    now = datetime(2026, 11, 27, 14, 0, 0, tzinfo=KST)
    deal = {
        "brand_product": "메가커피 아메리카노 50% 할인",
        "platform": "카카오페이",
        "effective_price_krw": 1000,
        "deal_type": "선착순",
        "posted_at": "2026-11-27T12:00:00+09:00",
        "expires_at": "2026-11-27T23:59:59+09:00",
        "action_url": "https://kakaopay.example/mega",
        "post_url": "https://cafe.naver.com/ca-fe/cafes/1/articles/99",
    }
    single = format_briefing_messages([deal], now=now)
    assert len(single) == 1
    msg = single[0]
    assert "**11/27 14:00 · 총 1건**" in msg
    assert "1,000원" in msg
    assert "(선착순)" in msg
    assert "[바로가기](<https://kakaopay.example/mega>)" in msg
    assert "[원문](<https://cafe.naver.com/ca-fe/cafes/1/articles/99>)" in msg
    assert "<b>" not in msg and "<a href=" not in msg
    assert "🔔" not in msg and "⏱" not in msg and "🔗" not in msg

    # 18건 -> 10건 + 8건으로 2개 메시지 분할, 누락 없음
    many = [{**deal, "brand_product": f"딜 {i}"} for i in range(1, 19)]
    pages = format_briefing_messages(many, now=now, page_size=10)
    assert len(pages) == 2
    assert "**11/27 14:00 · 총 18건 (1/2)**" in pages[0]
    assert "10. " in pages[0] and "11. " not in pages[0]
    assert "**11/27 14:00 · 총 18건 (2/2)**" in pages[1]
    assert "11. " in pages[1] and "18. " in pages[1]

    # 1,900자 초과 메시지 줄바꿈 기준 안전 분할
    long_text = "\n".join(f"라인 {i}: " + ("가" * 100) for i in range(30))
    chunks = split_discord_chunks(long_text, max_len=1900)
    assert len(chunks) >= 2
    assert all(len(c) <= 1900 for c in chunks)

    # 복수 Webhook URL 쉼표/줄바꿈 파싱 및 중복 제거
    urls = parse_webhook_urls(" https://a.test/1 , https://b.test/2\nhttps://a.test/1 ")
    assert urls == ["https://a.test/1", "https://b.test/2"]

    # QA 카드 렌더링: 바로가기/원문 링크 및 과거 종료 뱃지 보장
    expired_deal = {**deal, "status": "EXPIRED"}
    qa_msg = format_qa_response("최근 카페 할인 이력입니다.", [expired_deal], now=now, include_status=True)
    assert "**최근 카페 할인 이력입니다.**" in qa_msg
    assert "(종료 · 선착순)" in qa_msg
    assert "[바로가기](<https://kakaopay.example/mega>)" in qa_msg
    assert "[원문](<https://cafe.naver.com/ca-fe/cafes/1/articles/99>)" in qa_msg


def test_resize_image_to_base64_resizes_large_and_skips_tiny():
    # 큰 PNG(RGBA) 이미지 -> JPEG 리사이즈 성공
    buf = io.BytesIO()
    Image.new("RGBA", (2000, 1000), (255, 100, 50, 255)).save(buf, format="PNG")
    encoded = resize_image_to_base64(buf.getvalue(), source_url="https://example.com/big.png", max_dim=1024)
    assert encoded is not None
    assert encoded.mime_type == "image/jpeg"
    assert len(encoded.data_b64) > 100

    # 작은 아이콘 (32x32) -> None으로 필터링
    tiny_buf = io.BytesIO()
    Image.new("RGB", (32, 32), (0, 0, 0)).save(tiny_buf, format="JPEG")
    assert resize_image_to_base64(tiny_buf.getvalue()) is None


def test_parse_dc_datetime():
    assert parse_dc_datetime("2026-11-27 15:30:10") == "2026-11-27T15:30:10+09:00"
    assert parse_dc_datetime("2026.11.27 09:05") == "2026-11-27T09:05:00+09:00"
