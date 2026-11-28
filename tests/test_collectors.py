"""디시인사이드 및 네이버 카페 수집기 파서/지표/링크(SNS 제외) 테스트 (오프라인)."""

from __future__ import annotations

import threading
from dataclasses import replace
from types import SimpleNamespace

import pytest

from collector.dcinside import DCInsideCollector
from collector.naver_cafe import NaverCafeCollector, strip_cafe_boilerplate
from collector.sync_deals import DEFAULT_INGEST_BATCH_SIZE, IngestApiClient, collect_sources
from shared.config import get_settings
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
        <a href="https://youtu.be/randommeme">유튜브 짤</a>
        <img src="https://dcimg1.dcinside.co.kr/viewimage.php?id=realdeal" />
        <img src="https://nstatic.dcinside.com/dc/w/images/dccon_icon.png" />
      </div>
    </body></html>
    """
    content, image_urls, action_urls, esno = collector.parse_detail_html(detail_html)
    assert "선착순 쿠폰" in content
    assert image_urls == ["https://dcimg1.dcinside.co.kr/viewimage.php?id=realdeal"]
    # 유튜브 링크는 제외되고 실제 프로모션 링크만 남음
    assert action_urls == ["https://baemin.go.link/promo123"]
    assert esno == "abc123token"


def test_naver_cafe_v1_list_boilerplate_and_links():
    public = NaverCafeCollector(club_id="30786704", menu_ids="21,75")
    assert public.menu_ids == ["21", "75"]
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
      <p>질문글 작성시 무통보 카페 강퇴됩니다.</p>
      <p>메가커피 아메리카노 1,000원</p>
      <a href="https://www.lotteeatz.com/event/18501">이벤트 바로가기</a>
      <a href="https://www.instagram.com/p/abc">인스타</a>
      <img src="https://cafeptthumb-phinf.pstatic.net/real_coupon.jpg" />
      <img src="https://storep-phinf.pstatic.net/sticker.png" />
    </div>
    """
    text, imgs, action_urls = public._parse_article_html(html)
    assert "무통보" not in text
    assert "메가커피 아메리카노 1,000원" in text
    assert imgs == ["https://cafeptthumb-phinf.pstatic.net/real_coupon.jpg"]
    assert action_urls == ["https://www.lotteeatz.com/event/18501"]

    assert strip_cafe_boilerplate("핫딜게시판 작성자 필수 숙지사항\n진짜 내용") == "진짜 내용"
    merged = public._merge_early_and_latest_comments(["초기 링크"], ["최신 품절됨", "초기 링크"])
    assert merged == ["초기 링크", "최신 품절됨"]


def test_collect_sources_runs_in_parallel_and_isolates_errors():
    barrier = threading.Barrier(2, timeout=2.0)

    class _FakeCollector:
        def __init__(self, source_id: str, should_fail: bool = False):
            self.source_id = source_id
            self.should_fail = should_fail

        def collect(self, pages: int = 1, limit: int | None = None) -> list[RawPost]:
            # 두 소스가 실제로 동시에 실행되지 않으면 Barrier에서 BrokenBarrierError 발생
            barrier.wait()
            if self.should_fail:
                raise RuntimeError("boom")
            return [
                RawPost(
                    source=self.source_id,
                    source_post_id="1",
                    title=f"{self.source_id} 딜",
                    post_url=f"https://example.com/{self.source_id}/1",
                    posted_at="2026-11-28T12:00:00+09:00",
                )
            ]

    sources = [
        {"source_id": "dc_chicken", "pages": 1},
        {"source_id": "naver_cafe", "pages": 1},
    ]

    # 1) 정상 병렬 수집
    posts = collect_sources(sources, collector_factory=lambda s: _FakeCollector(s["source_id"]))
    assert [p.source for p in posts] == ["dc_chicken", "naver_cafe"]

    # 2) 한쪽 소스 실패 시 다른 소스 결과는 정상 반환
    barrier.reset()
    posts_partial = collect_sources(
        sources,
        collector_factory=lambda s: _FakeCollector(s["source_id"], should_fail=(s["source_id"] == "dc_chicken")),
    )
    assert [p.source for p in posts_partial] == ["naver_cafe"]


def test_ingest_api_client_send_posts_default_batch_chunking(monkeypatch: pytest.MonkeyPatch):
    sent_sizes: list[int] = []

    def fake_post(url: str, json: dict[str, object]) -> SimpleNamespace:
        posts = json["posts"]
        assert isinstance(posts, list)
        sent_sizes.append(len(posts))
        return SimpleNamespace(raise_for_status=lambda: None, json=lambda: {"accepted": len(posts)})

    cfg = replace(get_settings(), ingest_api_url="https://api.example.com/ingest", ingest_api_key="secret")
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
