"""네이버 카페('정가거부') 공개 수집기 (최신 v1/v4 API + 반응지표 + 초기/최신 댓글 + 보일러플레이트 제거)."""

from __future__ import annotations

import logging
import re
from collections.abc import Sequence
from datetime import datetime
from typing import Any

from bs4 import BeautifulSoup

from collector.base import (
    COMMON_IGNORED_ACTION_HOSTS,
    BaseCollector,
    extract_action_urls,
    extract_html_media,
)
from shared.config import KST, now_kst_iso
from shared.domain import merge_unique
from shared.schemas import RawPost

logger = logging.getLogger(__name__)

_LIST_API_TMPL = "https://apis.naver.com/cafe-web/cafe-boardlist-api/v1/cafes/{club_id}/menus/{menu_id}/articles"
_DETAIL_API_TMPL = "https://article.cafe.naver.com/gw/v4/cafes/{club_id}/articles/{article_id}"
_COMMENTS_API_TMPL = "https://article.cafe.naver.com/gw/v4/cafes/{club_id}/articles/{article_id}/comments/pages/1"

_IGNORED_IMG_PATTERN = re.compile(
    r"(storep-phinf\.pstatic\.net|sticker|emoticon|cafe_meta|ssl\.pstatic\.net/static/cafe|member-level-icons)",
    re.IGNORECASE,
)
_IGNORED_ACTION_HOST_PATTERN = re.compile(
    rf"(cafe\.naver\.com|nid\.naver\.com|pstatic\.net|naver\.com/ca-fe|static\.naver|{COMMON_IGNORED_ACTION_HOSTS})",
    re.IGNORECASE,
)

# 정가거부 게시판 기본 안내 문구(보일러플레이트) 제거 패턴
_BOILERPLATE_LINE_PATTERN = re.compile(
    r"(질문글\s*작성\s*시\s*무통보|핫딜\s*게시판\s*작성자\s*필수\s*숙지|"
    r"무통보\s*(?:카페\s*)?강퇴|게시판\s*규정\s*위반\s*시|수익\s*링크\s*금지|"
    r"홍보\s*및\s*바이럴\s*글\s*작성\s*시|양식을\s*지켜\s*작성해\s*주세요)",
    re.IGNORECASE,
)


def strip_cafe_boilerplate(text: str) -> str:
    """게시판 기본 안내 문구 라인을 제거해 토큰과 노이즈를 줄입니다."""
    cleaned_lines = [line for line in (text or "").splitlines() if not _BOILERPLATE_LINE_PATTERN.search(line)]
    return "\n".join(cleaned_lines).strip()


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
        per_page: int = 15,
        max_comments: int = 15,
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
        err_code = str(body.get("errorCode") or body.get("message", {}).get("error", {}).get("code") or "")
        err_msg = str(body.get("errorMessage") or body.get("message", {}).get("error", {}).get("msg") or "")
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
            if self._is_member_only_response(resp.status_code):
                return None, True
            if raise_on_error:
                resp.raise_for_status()
            return None, False

        if self._is_member_only_response(resp.status_code, data):
            return None, True
        if raise_on_error:
            resp.raise_for_status()
        elif resp.status_code != 200:
            return None, False
        return data, False

    def _article_url(self, article_id: str) -> str:
        return f"https://cafe.naver.com/f-e/cafes/{self.club_id}/articles/{article_id}"

    def parse_list_payload(self, data: dict[str, Any], menu_id: str) -> list[dict[str, Any]]:
        """v1 boardlist JSON 응답에서 일반 최신글 목록과 좋아요/조회수/댓글수를 추출합니다."""
        results: list[dict[str, Any]] = []
        for entry in data.get("result", {}).get("articleList", []):
            if not isinstance(entry, dict):
                continue
            entry_type = entry.get("type")
            if entry_type and entry_type != "ARTICLE":
                continue

            item = entry.get("item") if isinstance(entry.get("item"), dict) else entry
            if item.get("blindArticle") or item.get("notice") or item.get("isNotice"):
                continue

            article_id = str(item.get("articleId") or "").strip()
            subject = str(item.get("subject") or "").strip()
            if not article_id or not subject:
                continue

            head_name = str(item.get("headName") or "").strip()
            title = f"[{head_name}] {subject}" if head_name and f"[{head_name}]" not in subject else subject
            writer_info = item.get("writerInfo") or {}
            author = str(writer_info.get("nickName") or item.get("writerNickname") or "").strip()
            author_id = str(writer_info.get("memberKey") or item.get("writerId") or "").strip()

            results.append(
                {
                    "article_id": article_id,
                    "menu_id": menu_id,
                    "title": title,
                    "author": author,
                    "author_id": author_id,
                    "posted_at": _timestamp_ms_to_iso(item.get("writeDateTimestamp")),
                    "post_url": self._article_url(article_id),
                    "represent_image": str(item.get("representImage") or "").strip(),
                    "like_count": int(item.get("likeCount") or 0),
                    "view_count": int(item.get("readCount") or 0),
                    "comment_count": int(item.get("commentCount") or 0),
                }
            )
        return results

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
        text = strip_cafe_boilerplate(soup.get_text(separator="\n", strip=True))
        action_urls = extract_action_urls(raw_links, [text], ignored_host_pattern=_IGNORED_ACTION_HOST_PATTERN)
        return text, image_urls, action_urls

    @staticmethod
    def _extract_comments_from_payload(items: list[dict[str, Any]], max_items: int) -> list[str]:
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

    def _fetch_comments_api(
        self,
        article_id: str,
        referer: str,
        order_by: str = "desc",
        max_items: int = 10,
    ) -> list[str]:
        url = _COMMENTS_API_TMPL.format(club_id=self.club_id, article_id=article_id)
        try:
            resp = self.session.get(
                url,
                params={"requestFrom": "A", "orderBy": order_by},
                headers={"Referer": referer},
                timeout=10,
            )
            if resp.status_code != 200:
                return []
            items = resp.json().get("result", {}).get("comments", {}).get("items") or []
            return self._extract_comments_from_payload(items, max_items=max_items)
        except Exception as exc:
            logger.debug("Naver Cafe comment fetch failed (#%s, order=%s): %s", article_id, order_by, exc)
            return []

    def _merge_early_and_latest_comments(self, early: list[str], latest: list[str]) -> list[str]:
        return merge_unique(early, latest, limit=self.max_comments)

    def _fetch_detail_and_comments(
        self,
        article_id: str,
        menu_id: str,
    ) -> tuple[str, list[str], list[str], list[str], int] | None:
        referer = self._article_url(article_id)
        data, member_only = self._get_json_public(
            _DETAIL_API_TMPL.format(club_id=self.club_id, article_id=article_id),
            params={"query": "", "menuId": menu_id, "boardType": "L", "useCafeId": "true", "requestFrom": "A"},
            referer=referer,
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

        head_limit = min(5, self.max_comments)
        tail_limit = max(0, self.max_comments - head_limit)
        early_comments = self._extract_comments_from_payload(
            result.get("comments", {}).get("items") or [],
            max_items=head_limit,
        )

        latest_comments: list[str] = []
        if self.max_comments > 0 and comment_count > len(early_comments):
            latest_comments = self._fetch_comments_api(
                article_id,
                referer=referer,
                order_by="desc",
                max_items=tail_limit or self.max_comments,
            )
            latest_comments.reverse()

        comments = self._merge_early_and_latest_comments(early_comments, latest_comments)
        action_urls = extract_action_urls(action_urls, comments, ignored_host_pattern=_IGNORED_ACTION_HOST_PATTERN)
        return content, image_urls, action_urls, comments, comment_count

    def collect(self, pages: int = 1, limit: int | None = None) -> list[RawPost]:
        if not self.club_id or not self.menu_ids:
            raise ValueError("Naver Cafe config requires club_id and menu_ids.")

        logger.info(
            "Collecting Naver Cafe [club=%s, menus=%s] latest %d page(s) per menu...",
            self.club_id,
            ",".join(self.menu_ids),
            pages,
        )
        seen_ids: set[str] = set()
        list_items: list[dict[str, Any]] = []

        for menu_id in self.menu_ids:
            for page in range(1, pages + 1):
                try:
                    page_items = self._fetch_list_page(menu_id=menu_id, page=page)
                except Exception as exc:
                    logger.error("Failed to fetch Naver Cafe menu=%s page=%d: %s", menu_id, page, exc)
                    break

                for item in page_items:
                    if item["article_id"] not in seen_ids:
                        seen_ids.add(item["article_id"])
                        list_items.append(item)

                if page < pages:
                    self.delay(0.8, 1.8)
            self.delay(0.5, 1.2)

        if limit is not None:
            list_items = list_items[:limit]

        posts: list[RawPost] = []
        for idx, item in enumerate(list_items, start=1):
            detail = self._fetch_detail_and_comments(article_id=item["article_id"], menu_id=item["menu_id"])
            if detail is None:
                continue
            content, image_urls, action_urls, comments, detail_comment_count = detail
            if not image_urls and item.get("represent_image"):
                image_urls = [item["represent_image"]]

            post_url = item["post_url"]
            encoded_images = self.download_and_encode_images(image_urls, referer=post_url, max_images=self.max_images)
            posts.append(
                RawPost(
                    source=self.source_name,
                    source_post_id=item["article_id"],
                    title=item["title"],
                    content=content,
                    comments=comments,
                    image_urls=image_urls,
                    action_urls=action_urls,
                    images=encoded_images,
                    post_url=post_url,
                    posted_at=item["posted_at"],
                    author=item["author"],
                    author_id=item.get("author_id", ""),
                    like_count=item["like_count"],
                    view_count=item["view_count"],
                    comment_count=max(item["comment_count"], detail_comment_count),
                )
            )
            if idx < len(list_items):
                self.delay(0.8, 2.0)

        logger.info("Collected %d post(s) from Naver Cafe [club=%s]", len(posts), self.club_id)
        return posts
