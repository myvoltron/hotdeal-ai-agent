"""디시인사이드 및 네이버 카페 수집기 파서/지표/외부링크 테스트 (오프라인)."""

from __future__ import annotations

import threading
from datetime import datetime
from types import SimpleNamespace

import pytest

from collector.dcinside import DCInsideCollector
from collector.naver_cafe import NaverCafeCollector
from collector.runner import (
    DEFAULT_INGEST_BATCH_SIZE,
    compute_sync_window,
    sync_sources,
)
from scripts.sync_deals import IngestApiClient
from shared.config import KST, get_settings
from shared.schemas import RawPost


def test_dcinside_parse_list_metrics_and_detail_links():
    collector = DCInsideCollector(gallery_id="chicken")

    list_html = """
    <table>
      <tr class="ub-content">
        <td class="gall_num">공지</td>
        <td class="gall_tit"><a href="#">공지사항</a></td>
      </tr>
      <tr class="ub-content">
        <td class="gall_num">98765</td>
        <td class="gall_tit">
          <a href="/board/view/?id=chicken&no=98765">BHC 뿌링클 배민 5천원 할인</a>
          <a class="reply_numbox"><span class="reply_num">[4]</span></a>
        </td>
        <td class="gall_writer" data-nick="치킨매니아" data-uid="chicken_mania" data-ip="">
          <span class="nickname">치킨매니아</span>
        </td>
        <td class="gall_date" title="2026-11-27 14:20:00">14:20</td>
        <td class="gall_count">1,234</td>
        <td class="gall_recommend">19</td>
      </tr>
      <tr class="ub-content">
        <td class="gall_num">98766</td>
        <td class="gall_tit">
          <a href="/board/view/?id=chicken&no=98766">유동 뻘글 테스트</a>
        </td>
        <td class="gall_writer" data-nick="ㅇㅇ" data-uid="" data-ip="223.39">
          <span class="nickname">ㅇㅇ</span>
        </td>
        <td class="gall_date" title="2026-11-27 14:25:00">14:25</td>
        <td class="gall_count">10</td>
        <td class="gall_recommend">0</td>
      </tr>
    </table>
    """
    items = collector.parse_list_html(list_html)
    assert len(items) == 2
    assert items[0]["post_no"] == "98765"
    assert items[0]["author"] == "치킨매니아"
    assert items[0]["author_id"] == "chicken_mania"
    assert items[0]["like_count"] == 19
    assert items[0]["view_count"] == 1234
    assert items[0]["comment_count"] == 4
    assert items[1]["author"] == "ㅇㅇ"
    assert items[1]["author_id"] == "ㅇㅇ-223.39"

    detail_html = """
    <html><body>
      <input type="hidden" name="e_s_n_o" value="abc123token" />
      <div class="write_div">
        배민에서 선착순 쿠폰 받으세요
        <a href="https://baemin.go.link/promo123">쿠폰받기</a>
        <a href="https://gall.dcinside.com/board/view/?id=chicken&no=1">내부링크</a>
        <img src="https://dcimg1.dcinside.co.kr/viewimage.php?id=realdeal" />
        <img src="https://nstatic.dcinside.com/dc/w/images/dccon_icon.png" />
      </div>
    </body></html>
    """
    content, image_urls, action_urls, esno = collector.parse_detail_html(detail_html)
    assert "선착순 쿠폰" in content
    assert image_urls == ["https://dcimg1.dcinside.co.kr/viewimage.php?id=realdeal"]
    # 디시 자체 도메인 링크는 제외되고 외부 링크만 남음
    assert action_urls == ["https://baemin.go.link/promo123"]
    assert esno == "abc123token"


def test_naver_cafe_v1_list_detail_and_comments():
    public = NaverCafeCollector(club_id="30786704", menu_ids="21,75")
    assert public.menu_ids == ["21", "75"]
    assert public.max_comments == 10
    assert public._is_member_only_response(403) is True
    assert public._is_member_only_response(200, {"errorCode": "NEED_LOGIN"}) is True

    list_payload = {
        "result": {
            "articleList": [
                {
                    "type": "ARTICLE",
                    "item": {
                        "articleId": 225252,
                        "headName": "지마켓",
                        "subject": "국산 진도향미 백미 10kg",
                        "writerInfo": {"nickName": "죠반떼", "memberKey": "mk_jbt_12345"},
                        "writeDateTimestamp": 1795779714640,
                        "blindArticle": False,
                        "likeCount": 42,
                        "readCount": 980,
                        "commentCount": 11,
                        "representImage": "https://cafeptthumb-phinf.pstatic.net/thumb.jpg",
                    },
                },
                {
                    "type": "ARTICLE",
                    "item": {"articleId": 225253, "subject": "블라인드 글", "blindArticle": True},
                },
            ]
        }
    }
    parsed = public.parse_list_payload(list_payload, menu_id="21")
    assert len(parsed) == 1
    assert parsed[0]["title"] == "[지마켓] 국산 진도향미 백미 10kg"
    assert parsed[0]["author"] == "죠반떼"
    assert parsed[0]["author_id"] == "mk_jbt_12345"
    assert parsed[0]["like_count"] == 42
    assert parsed[0]["view_count"] == 980
    assert parsed[0]["comment_count"] == 11

    html = """
    <div>
      <p>메가커피 아메리카노 1,000원</p>
      <a href="https://www.lotteeatz.com/event/18501">이벤트 바로가기</a>
      <a href="https://cafe.naver.com/f-e/cafes/30786704">카페 내부</a>
      <img src="https://cafeptthumb-phinf.pstatic.net/real_coupon.jpg" />
      <img src="https://storep-phinf.pstatic.net/sticker.png" />
    </div>
    """
    text, imgs, action_urls = public._parse_article_html(html)
    assert "메가커피 아메리카노 1,000원" in text
    assert imgs == ["https://cafeptthumb-phinf.pstatic.net/real_coupon.jpg"]
    assert action_urls == ["https://www.lotteeatz.com/event/18501"]

    sample_comments = [{"content": f"댓글 {i}", "isDeleted": False} for i in range(1, 15)]
    assert len(public._extract_comments_from_payload(sample_comments, max_items=10)) == 10


def test_sync_sources_runs_in_parallel_and_isolates_errors():
    barrier = threading.Barrier(2, timeout=2.0)

    class _FakeCollector:
        def __init__(self, source_id: str, should_fail: bool = False):
            self.source_id = source_id
            self.should_fail = should_fail

        def scan_list(self, *, stop_before=None, max_pages: int = 20):
            # 두 소스가 실제로 동시에 실행되지 않으면 Barrier에서 BrokenBarrierError 발생
            barrier.wait()
            if self.should_fail:
                raise RuntimeError("boom")
            return [
                {
                    "source_post_id": "1",
                    "post_id": f"{self.source_id}#1",
                    "title": f"{self.source_id} 딜",
                    "post_url": f"https://example.com/{self.source_id}/1",
                    "posted_at": "2026-11-30T12:00:00+09:00",
                    "like_count": 1,
                    "view_count": 10,
                    "comment_count": 0,
                }
            ], True

        def collect_items(self, items):
            return [
                RawPost(
                    source=self.source_id,
                    source_post_id=it["source_post_id"],
                    title=it["title"],
                    post_url=it["post_url"],
                    posted_at=it["posted_at"],
                )
                for it in items
            ], True

    sources = [
        {"source_id": "dc_chicken", "max_pages": 5},
        {"source_id": "naver_cafe", "max_pages": 5},
    ]
    now = datetime(2026, 11, 30, 12, 10, tzinfo=KST)

    # 1) 정상 병렬 수집 + 체크포인트 전진
    results = sync_sources(sources, now=now, collector_factory=lambda s: _FakeCollector(s["source_id"]))
    assert [r.source_id for r in results] == ["dc_chicken", "naver_cafe"]
    assert [p.source for r in results for p in r.posts] == ["dc_chicken", "naver_cafe"]
    assert all(r.next_checkpoint == "2026-11-30T12:10:00+09:00" for r in results)

    # 2) 한쪽 소스 실패 시 다른 소스 결과는 정상 반환 & 실패 소스는 체크포인트 미전진
    barrier.reset()
    partial = sync_sources(
        sources,
        now=now,
        collector_factory=lambda s: _FakeCollector(s["source_id"], should_fail=(s["source_id"] == "dc_chicken")),
    )
    assert [p.source for r in partial for p in r.posts] == ["naver_cafe"]
    assert partial[0].next_checkpoint is None
    assert partial[1].next_checkpoint == "2026-11-30T12:10:00+09:00"


def test_lookback_gap_free_backfill_and_metric_refresh():
    """7일 중단 후 새 글 유입 + 구멍 백필 + 기존 글 0원 지표 갱신 + 체크포인트 전진 시나리오."""
    source_cfg = {
        "source_id": "dc_chicken",
        "max_pages": 20,
        "refresh_hours": 6,
        "max_lookback_hours": 168,
        "max_details_per_run": 2,
        "synced_through_at": "2026-11-23T12:00:00+09:00",
    }
    db_posts: dict[str, dict[str, int]] = {}
    board_items = [
        {
            "source_post_id": str(i),
            "post_id": f"dc_chicken#{i}",
            "title": f"딜 {i}",
            "post_url": f"https://example.com/{i}",
            "posted_at": f"2026-11-{24 + (i - 101)}T12:00:00+09:00",
            "like_count": 1,
            "view_count": 10,
            "comment_count": 0,
        }
        for i in (105, 104, 103, 102, 101)
    ]

    class _BoardCollector:
        def __init__(self) -> None:
            self.detail_calls: list[str] = []

        def scan_list(self, *, stop_before=None, max_pages: int = 20):
            return list(board_items), True

        def collect_items(self, items):
            self.detail_calls.extend(it["post_id"] for it in items)
            posts = [
                RawPost(
                    source="dc_chicken",
                    source_post_id=it["source_post_id"],
                    title=it["title"],
                    post_url=it["post_url"],
                    posted_at=it["posted_at"],
                    like_count=it["like_count"],
                    view_count=it["view_count"],
                    comment_count=it["comment_count"],
                )
                for it in items
            ]
            return posts, True

    def lookup(ids):
        return {pid: db_posts[pid] for pid in ids if pid in db_posts}

    def save_to_db(res):
        for p in res.posts:
            db_posts[p.post_id] = {
                "like_count": p.like_count,
                "view_count": p.view_count,
                "comment_count": p.comment_count,
            }
        for u in res.metric_updates:
            db_posts[u.post_id] = {
                "like_count": u.like_count,
                "view_count": u.view_count,
                "comment_count": u.comment_count,
            }
        if res.next_checkpoint:
            source_cfg["synced_through_at"] = res.next_checkpoint

    # 1회차 (11/30 12:00): 미수집 5건 중 최신 2건(#105, #104)만 먼저 수집 -> 체크포인트 유지!
    t1 = datetime(2026, 11, 30, 12, 0, tzinfo=KST)
    stop1, _ = compute_sync_window(source_cfg, t1)
    assert stop1 == datetime(2026, 11, 23, 12, 0, tzinfo=KST)  # max_lookback 7일 상한 적용

    c1 = _BoardCollector()
    r1 = sync_sources([source_cfg], now=t1, status_lookup=lookup, collector_factory=lambda _: c1)[0]
    assert [p.source_post_id for p in r1.posts] == ["105", "104"]
    assert r1.next_checkpoint is None
    save_to_db(r1)

    # 2회차 (11/30 12:10): 새 글 #106 추가 + #105가 6시간 이내이면서 좋아요 증가(1 -> 15)
    board_items[0]["posted_at"] = "2026-11-30T11:30:00+09:00"
    board_items[0]["like_count"] = 15
    board_items.insert(
        0,
        {
            "source_post_id": "106",
            "post_id": "dc_chicken#106",
            "title": "신규 딜 106",
            "post_url": "https://example.com/106",
            "posted_at": "2026-11-30T12:05:00+09:00",
            "like_count": 2,
            "view_count": 20,
            "comment_count": 0,
        },
    )
    t2 = datetime(2026, 11, 30, 12, 10, tzinfo=KST)
    c2 = _BoardCollector()
    r2 = sync_sources([source_cfg], now=t2, status_lookup=lookup, collector_factory=lambda _: c2)[0]
    # 새 글 #106 + 구멍 #103 수집, 이미 긁은 #105/#104는 상세 재요청 0회 + #105만 지표 갱신!
    assert [p.source_post_id for p in r2.posts] == ["106", "103"]
    assert c2.detail_calls == ["dc_chicken#106", "dc_chicken#103"]
    assert [(u.post_id, u.like_count) for u in r2.metric_updates] == [("dc_chicken#105", 15)]
    assert r2.next_checkpoint is None
    save_to_db(r2)

    # 3회차 (11/30 12:20): 남은 구멍 #102, #101 전량 수집 -> 미수집 0건 -> 체크포인트 전진!
    t3 = datetime(2026, 11, 30, 12, 20, tzinfo=KST)
    c3 = _BoardCollector()
    r3 = sync_sources([source_cfg], now=t3, status_lookup=lookup, collector_factory=lambda _: c3)[0]
    assert [p.source_post_id for p in r3.posts] == ["102", "101"]
    assert r3.next_checkpoint == "2026-11-30T12:20:00+09:00"
    save_to_db(r3)
    assert set(db_posts) == {f"dc_chicken#{i}" for i in range(101, 107)}

    # 4회차 (11/30 12:30): 체크포인트 전진 완료 -> 평상시 6시간 창으로 자동 복귀!
    t4 = datetime(2026, 11, 30, 12, 30, tzinfo=KST)
    stop4, refresh4 = compute_sync_window(source_cfg, t4)
    assert stop4 == refresh4 == datetime(2026, 11, 30, 6, 30, tzinfo=KST)


def test_ingest_api_client_send_posts_default_batch_chunking(monkeypatch: pytest.MonkeyPatch):
    sent_sizes: list[int] = []

    def fake_post(url: str, json: dict[str, object]) -> SimpleNamespace:
        posts = json["posts"]
        assert isinstance(posts, list)
        sent_sizes.append(len(posts))
        return SimpleNamespace(raise_for_status=lambda: None, json=lambda: {"accepted": len(posts)})

    cfg = get_settings().model_copy(
        update={"ingest_api_url": "https://api.example.com/ingest", "ingest_api_key": "secret"}
    )
    posts = [
        RawPost(
            source="dc_chicken",
            source_post_id=str(i),
            title=f"딜 {i}",
            post_url=f"https://example.com/{i}",
            posted_at="2026-11-28T12:00:00+09:00",
        )
        for i in range(DEFAULT_INGEST_BATCH_SIZE * 2 + 5)
    ]

    with IngestApiClient(cfg) as api:
        monkeypatch.setattr(api._client, "post", fake_post)
        accepted = api.send_posts(posts)

    assert DEFAULT_INGEST_BATCH_SIZE == 20
    assert sent_sizes == [20, 20, 5]
    assert accepted == 45


def test_download_and_encode_images_skips_oversized_responses():
    from collector.base import MAX_IMAGE_BYTES

    collector = DCInsideCollector(gallery_id="chicken")

    class _FakeSession:
        def get(self, url: str, headers: dict[str, str], timeout: int) -> SimpleNamespace:
            if "by-header" in url:
                return SimpleNamespace(
                    status_code=200,
                    headers={"content-length": str(MAX_IMAGE_BYTES + 1)},
                    content=b"small",
                )
            return SimpleNamespace(
                status_code=200,
                headers={},
                content=b"x" * (MAX_IMAGE_BYTES + 1),
            )

    collector.session = _FakeSession()
    result = collector.download_and_encode_images(
        ["https://img.example/by-header.jpg", "https://img.example/by-body.jpg"],
        referer="https://gall.dcinside.com/",
    )
    assert result == []
