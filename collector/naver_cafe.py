"""네이버 카페('정가거부') 공개 수집기 (최신 v1/v4 API + 반응지표 + 상위 댓글 + 리사이즈 이미지)."""

from __future__ import annotations

import logging
import re
from collections.abc import Sequence
from datetime import datetime
from typing import Any

from bs4 import BeautifulSoup

from collector.base import BaseCollector, extract_action_urls, extract_html_media
from shared.config import KST, now_kst_iso
from shared.schemas import RawPost

logger = logging.getLogger(__name__)

_LIST_API_TMPL = "https://apis.naver.com/cafe-web/cafe-boardlist-api/v1/cafes/{club_id}/menus/{menu_id}/articles"
_DETAIL_API_TMPL = "https://article.cafe.naver.com/gw/v4/cafes/{club_id}/articles/{article_id}"

_IGNORED_IMG_PATTERN = re.compile(
    r"(storep-phinf\.pstatic\.net|sticker|emoticon|cafe_meta|ssl\.pstatic\.net/static/cafe|member-level-icons)",
    re.IGNORECASE,
)
_IGNORED_ACTION_HOST_PATTERN = re.compile(
    r"(cafe\.naver\.com|nid\.naver\.com|pstatic\.net|naver\.com/ca-fe|static\.naver)",
    re.IGNORECASE,
)


def _timestamp_ms_to_iso(ts_ms: int | float | None) -> str:
    if not ts_ms:
        return now_kst_iso()
    try:
        return datetime.fromtimestamp(float(ts_ms) / 1000.0, tz=KST).isoformat(timespec="seconds")
    except (TypeError, ValueError, OSError):
        return now_kst_iso()


class NaverCafeCollector(BaseCollector):
    """네이버 카페 공개 최신글·반응지표·본문·초기/최신 댓글·외부링크·이미지 수집기."""

    source_name = "naver_cafe"

    def __init__(
        self,
        club_id: str = "30786704",
        menu_ids: Sequence[str] | str = ("21", "75", "9", "31", "33", "20"),
        per_page: int = 30,
        max_comments: int = 10,
        max_images: int = 3,
        source_id: str | None = None,
    ):
        super().__init__(impersonate="chrome")
        self.club_id = club_id.strip()
        raw_menus = menu_ids.split(",") if isinstance(menu_ids, str) else menu_ids
        self.menu_ids = [str(m).strip() for m in raw_menus if str(m).strip()]
        self.per_page = per_page
        self.max_comments = max_comments
        self.max_images = max_images
        self.source_name = source_id or "naver_cafe"

        self.session.headers.update(
            {
                "Referer": f"https://cafe.naver.com/f-e/cafes/{self.club_id}",
                "Origin": "https://cafe.naver.com",
                "Accept": "application/json, text/plain, */*",
            }
        )

    def _is_member_only_response(self, status_code: int, body: dict[str, Any] | None = None) -> bool:
        if status_code in (401, 403):
            return True
        if not isinstance(body, dict):
            return False
        err_obj = body.get("message", {}).get("error", {}) if isinstance(body.get("message"), dict) else {}
        err_code = str(body.get("errorCode") or err_obj.get("code") or "")
        err_msg = str(body.get("errorMessage") or err_obj.get("msg") or "")
        err_text = f"{err_code} {err_msg}".lower()
        return any(token in err_text for token in ("login", "auth", "permission", "로그인", "권한"))

    def _get_json_public(
        self,
        url: str,
        *,
        params: dict[str, Any],
        referer: str,
        raise_on_error: bool = False,
    ) -> tuple[dict[str, Any] | None, bool]:
        """공개 API JSON을 조회합니다. 반환: (json_data | None, is_member_only)."""
        resp = self.session.get(url, params=params, headers={"Referer": referer}, timeout=15)
        try:
            data = resp.json()
        except Exception:
            data = None

        if self._is_member_only_response(resp.status_code, data):
            return None, True
        if raise_on_error:
            resp.raise_for_status()
        if data is None or resp.status_code != 200:
            return None, False
        return data, False

    def _article_url(self, article_id: str) -> str:
        return f"https://cafe.naver.com/f-e/cafes/{self.club_id}/articles/{article_id}"

    def _parse_article_entry(self, entry: Any, menu_id: str) -> dict[str, Any] | None:
        if not isinstance(entry, dict):
            return None
        entry_type = entry.get("type")
        if entry_type and entry_type != "ARTICLE":
            return None

        item = entry.get("item") if isinstance(entry.get("item"), dict) else entry
        if item.get("blindArticle") or item.get("notice") or item.get("isNotice"):
            return None

        article_id = str(item.get("articleId") or "").strip()
        subject = str(item.get("subject") or "").strip()
        if not article_id or not subject:
            return None

        head_name = str(item.get("headName") or "").strip()
        title = f"[{head_name}] {subject}" if head_name and f"[{head_name}]" not in subject else subject
        writer_info = item.get("writerInfo") or {}
        return {
            "article_id": article_id,
            "source_post_id": article_id,
            "post_id": f"{self.source_name}#{article_id}",
            "menu_id": menu_id,
            "title": title,
            "author": str(writer_info.get("nickName") or item.get("writerNickname") or "").strip(),
            "author_id": str(writer_info.get("memberKey") or item.get("writerId") or "").strip(),
            "posted_at": _timestamp_ms_to_iso(item.get("writeDateTimestamp")),
            "post_url": self._article_url(article_id),
            "represent_image": str(item.get("representImage") or "").strip(),
            "like_count": int(item.get("likeCount") or 0),
            "view_count": int(item.get("readCount") or 0),
            "comment_count": int(item.get("commentCount") or 0),
        }

    def parse_list_payload(self, data: dict[str, Any], menu_id: str) -> list[dict[str, Any]]:
        """v1 boardlist JSON 응답에서 일반 최신글 목록과 좋아요/조회수/댓글수를 추출합니다."""
        articles = data.get("result", {}).get("articleList", [])
        return [parsed for entry in articles if (parsed := self._parse_article_entry(entry, menu_id)) is not None]

    def _fetch_list_page(self, menu_id: str, page: int) -> list[dict[str, Any]]:
        data, member_only = self._get_json_public(
            _LIST_API_TMPL.format(club_id=self.club_id, menu_id=menu_id),
            params={"page": page, "pageSize": self.per_page, "sortBy": "TIME", "viewType": "L"},
            referer=f"https://cafe.naver.com/f-e/cafes/{self.club_id}/menus/{menu_id}",
            raise_on_error=True,
        )
        if member_only or not data:
            if member_only:
                logger.debug("Skipping member-only menu=%s", menu_id)
            return []
        return self.parse_list_payload(data, menu_id=menu_id)

    def _parse_article_html(self, html: str) -> tuple[str, list[str], list[str]]:
        soup = BeautifulSoup(html or "", "lxml")
        image_urls, raw_links = extract_html_media(
            soup,
            ignored_img_pattern=_IGNORED_IMG_PATTERN,
            lazy_src_attr="data-lazy-src",
        )
        text = soup.get_text(separator="\n", strip=True)
        action_urls = extract_action_urls(raw_links, [text], ignored_host_pattern=_IGNORED_ACTION_HOST_PATTERN)
        return text, image_urls, action_urls

    @staticmethod
    def _extract_comments_from_payload(items: list[dict[str, Any]], max_items: int) -> list[str]:
        if max_items <= 0:
            return []
        comments: list[str] = []
        for item in items:
            if item.get("isDeleted"):
                continue
            text = str(item.get("content") or "").strip()
            if text:
                comments.append(text)
                if len(comments) >= max_items:
                    break
        return comments

    def _fetch_detail_and_comments(
        self,
        article_id: str,
        menu_id: str,
    ) -> tuple[str, list[str], list[str], list[str], int] | None:
        data, member_only = self._get_json_public(
            _DETAIL_API_TMPL.format(club_id=self.club_id, article_id=article_id),
            params={"query": "", "menuId": menu_id, "boardType": "L", "useCafeId": "true", "requestFrom": "A"},
            referer=self._article_url(article_id),
        )
        if member_only:
            logger.debug("Skipping member-only article #%s", article_id)
            return None
        if not data:
            return "", [], [], [], 0

        result = data.get("result") or {}
        article = result.get("article") or {}
        content_html = str(article.get("contentHtml") or article.get("content") or "")
        content, image_urls, action_urls = self._parse_article_html(content_html)
        comment_count = int(article.get("commentCount") or 0)

        comments = self._extract_comments_from_payload(
            result.get("comments", {}).get("items") or [],
            max_items=self.max_comments,
        )
        action_urls = extract_action_urls(action_urls, comments, ignored_host_pattern=_IGNORED_ACTION_HOST_PATTERN)
        return content, image_urls, action_urls, comments, comment_count

    def scan_list(
        self,
        *,
        stop_before: datetime | None = None,
        max_pages: int = 10,
    ) -> tuple[list[dict[str, Any]], bool]:
        if not self.club_id or not self.menu_ids:
            raise ValueError("Naver Cafe config requires club_id and menu_ids.")

        logger.info(
            "Scanning Naver Cafe [club=%s, menus=%s] (max_pages=%d, stop_before=%s)...",
            self.club_id,
            ",".join(self.menu_ids),
            max_pages,
            stop_before.isoformat(timespec="seconds") if stop_before else "none",
        )
        seen_ids: set[str] = set()
        list_items: list[dict[str, Any]] = []
        all_menus_reached = True

        for menu_id in self.menu_ids:
            menu_items, menu_reached = self._scan_pages(
                lambda page, mid=menu_id: self._fetch_list_page(menu_id=mid, page=page),
                id_key="article_id",
                stop_before=stop_before,
                max_pages=max_pages,
                delay_range=(0.5, 1.2),
                seen_ids=seen_ids,
                error_context=f"Naver Cafe menu={menu_id}",
            )
            list_items.extend(menu_items)
            all_menus_reached = all_menus_reached and menu_reached
            self.delay(0.3, 0.8)

        list_items.sort(key=lambda x: str(x.get("posted_at") or ""), reverse=True)
        logger.info(
            "Scanned %d list item(s) from Naver Cafe [club=%s] (reached_boundary=%s)",
            len(list_items),
            self.club_id,
            all_menus_reached,
        )
        return list_items, all_menus_reached

    def fetch_post_detail(self, item: dict[str, Any]) -> RawPost | None:
        detail = self._fetch_detail_and_comments(article_id=item["article_id"], menu_id=item["menu_id"])
        if detail is None:
            return None
        content, image_urls, action_urls, comments, detail_comment_count = detail
        if not image_urls and item.get("represent_image"):
            image_urls = [item["represent_image"]]

        return self._build_raw_post(
            item,
            content=content,
            comments=comments,
            image_urls=image_urls,
            action_urls=action_urls,
            max_images=self.max_images,
            comment_count=max(int(item.get("comment_count") or 0), detail_comment_count),
        )
