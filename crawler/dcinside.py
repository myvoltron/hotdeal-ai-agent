"""
crawler/dcinside.py - 디시인사이드 갤러리 크롤러

BaseCrawler를 상속하여 디시인사이드 갤러리를 크롤링합니다.
이 클래스는 페이지 파싱과 상세 크롤링만 담당합니다.
"""

import logging

from .base import BaseCrawler, CrawlerRegistry

logger = logging.getLogger(__name__)

# 갤러리 유형별 URL 경로
_GALLERY_TYPE_PATH = {
    "major": "board",
    "minor": "mgallery/board",
    "mini": "mini/board",
}

_BASE_URL = "https://gall.dcinside.com"

_EXTRA_HEADERS = {
    "Referer": "https://gall.dcinside.com/",
}


@CrawlerRegistry.register
class DCInsideCrawler(BaseCrawler):
    """
    디시인사이드 갤러리 크롤러.

    source_config 키:
        - gallery_id (str): 갤러리 ID (필수)
        - gallery_type (str): 'major' | 'minor' | 'mini' (기본: 'major')
        - crawl_content (bool): 본문 크롤링 여부 (기본: False)
    """

    source_type = "dcinside"

    def parse_list_page(self, page: int, source_config: dict) -> list[dict]:
        """
        갤러리 목록 페이지를 파싱하여 게시글 리스트를 반환합니다.
        최신글(위) → 오래된 글(아래) 순서로 반환합니다.
        """
        gallery_id = source_config.get("gallery_id")
        gallery_type = source_config.get("gallery_type", "major")
        search_keyword = source_config.get("search_keyword") # Not used in current _list_url, but kept for future use

        url = self._list_url(gallery_id, page, gallery_type)
        logger.info(f"  Requesting {gallery_id} gallery page {page}")

        soup = self.request_page(url, extra_headers=_EXTRA_HEADERS)
        if not soup:
            return []

        posts = []
        rows = soup.select("tr.ub-content")

        for row in rows:
            try:
                num_el = row.select_one("td.gall_num")
                if not num_el:
                    continue

                num_text = num_el.get_text(strip=True)
                # 숫자가 아닌 게시글 번호는 공지/설문 등이므로 제외
                if not num_text.isdigit():
                    continue

                post_no = int(num_text)

                title_el = row.select_one("td.gall_tit a:not(.reply_numbox)")
                title = title_el.get_text(strip=True) if title_el else ""

                reply_el = row.select_one("td.gall_tit .reply_numbox .reply_num")
                comment_count = 0
                if reply_el:
                    reply_text = reply_el.get_text(strip=True).strip("[]")
                    comment_count = int(reply_text) if reply_text.isdigit() else 0

                writer_el = row.select_one("td.gall_writer .nickname")
                if not writer_el:
                    writer_el = row.select_one("td.gall_writer")
                author = writer_el.get_text(strip=True) if writer_el else ""

                date_el = row.select_one("td.gall_date")
                created_at = (
                    date_el.get("title", date_el.get_text(strip=True))
                    if date_el
                    else ""
                )

                count_el = row.select_one("td.gall_count")
                view_text = count_el.get_text(strip=True) if count_el else "0"
                view_count = int(view_text) if view_text.isdigit() else 0

                rec_el = row.select_one("td.gall_recommend")
                rec_text = rec_el.get_text(strip=True) if rec_el else "0"
                recommend_count = int(rec_text) if rec_text.isdigit() else 0

                posts.append(
                    {
                        "post_no": post_no,
                        "title": title,
                        "author": author,
                        "created_at": created_at,
                        "view_count": view_count,
                        "comment_count": comment_count,
                        "recommend_count": recommend_count,
                        "content": None,
                    }
                )

            except Exception as e:
                logger.warning(f"Error parsing post: {e}")
                continue

        logger.info(f"Parsed {len(posts)} posts (Page {page})")
        return posts

    def fetch_post_detail(self, post_no: int, source_config: dict) -> dict | None:
        """게시글 상세 페이지를 크롤링하여 본문과 추천수를 반환합니다."""
        gallery_id = source_config["gallery_id"]
        gallery_type = source_config.get("gallery_type", "major")

        url = self._view_url(gallery_id, post_no, gallery_type)
        logger.debug(f"  Fetching post details: #{post_no}")

        soup = self.request_page(url, extra_headers=_EXTRA_HEADERS)
        if not soup:
            return None

        result = {}

        content_el = soup.select_one(".write_div")
        if content_el:
            for img in content_el.find_all("img"):
                img.replace_with("[Image]")
            for video in content_el.find_all(["video", "iframe"]):
                video.replace_with("[Video]")
            result["content"] = content_el.get_text(separator="\n", strip=True)
        else:
            result["content"] = ""

        recommend_el = soup.select_one(
            ".btn_recommend_box .up_num, .btn_recommend_box .sup_num"
        )
        if recommend_el:
            text = recommend_el.get_text(strip=True)
            result["recommend_count"] = int(text) if text.isdigit() else 0
        else:
            result["recommend_count"] = 0

        return result

    # ── URL 헬퍼 ─────────────────────────────────────────────────

    def _list_url(self, gallery_id, page, gallery_type):
        path = _GALLERY_TYPE_PATH.get(gallery_type, "board")
        return f"{_BASE_URL}/{path}/lists/?id={gallery_id}&page={page}"

    def _view_url(self, gallery_id, post_no, gallery_type):
        path = _GALLERY_TYPE_PATH.get(gallery_type, "board")
        return f"{_BASE_URL}/{path}/view/?id={gallery_id}&no={post_no}"
