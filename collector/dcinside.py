"""디시인사이드 수집기 (curl_cffi + 최신 목록 + 반응지표 + 본문 + 댓글 + 외부링크 + 리사이즈 이미지)."""

from __future__ import annotations

import logging
import re
from datetime import datetime
from typing import Any

from bs4 import BeautifulSoup

from collector.base import BaseCollector, extract_action_urls, extract_html_media
from shared.config import KST, now_kst, now_kst_iso
from shared.schemas import RawPost

logger = logging.getLogger(__name__)

_GALLERY_TYPE_PATH = {"major": "board", "minor": "mgallery/board", "mini": "mini/board"}
_GALLERY_TYPE_CODE = {"major": "G", "minor": "M", "mini": "MI"}
_BASE_URL = "https://gall.dcinside.com"

_IGNORED_IMG_PATTERN = re.compile(
    r"(dccon|nstatic\.dcinside\.com|blank\.gif|emoticon|icon|loading|ad\.dcinside)",
    re.IGNORECASE,
)
_IGNORED_ACTION_HOST_PATTERN = re.compile(
    r"(dcinside\.com|dcimg\d*\.dcinside)",
    re.IGNORECASE,
)


def parse_dc_datetime(raw_date: str) -> str:
    """디시인사이드 날짜 문자열을 ISO-8601 KST 문자열로 정규화합니다."""
    text = (raw_date or "").strip()
    if not text:
        return now_kst_iso()

    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y.%m.%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y.%m.%d %H:%M"):
        try:
            return datetime.strptime(text, fmt).replace(tzinfo=KST).isoformat(timespec="seconds")
        except ValueError:
            continue

    if re.fullmatch(r"\d{2}:\d{2}", text):
        hh, mm = map(int, text.split(":"))
        return now_kst().replace(hour=hh, minute=mm, second=0, microsecond=0).isoformat(timespec="seconds")

    return now_kst_iso()


def _parse_int(text: str | None) -> int:
    if not text:
        return 0
    cleaned = re.sub(r"[^0-9]", "", text)
    return int(cleaned) if cleaned else 0


def _extract_author(row: Any) -> tuple[str, str]:
    """디시 목록 행에서 (표시 닉네임, 고유 식별자 uid 또는 닉네임-IP)를 추출합니다."""
    writer_td = row.select_one("td.gall_writer")
    nick_el = row.select_one("td.gall_writer .nickname") or writer_td
    data_nick = str(writer_td.get("data-nick") or "").strip() if writer_td else ""
    author = data_nick or (nick_el.get_text(strip=True) if nick_el else "")

    uid = str(writer_td.get("data-uid") or "").strip() if writer_td else ""
    ip = str(writer_td.get("data-ip") or "").strip() if writer_td else ""
    author_id = uid or (f"{author}-{ip}" if ip else "")
    return author, author_id


class DCInsideCollector(BaseCollector):
    """디시인사이드 갤러리 최신글·반응지표·본문·댓글·이미지 수집기."""

    def __init__(
        self,
        gallery_id: str = "chicken",
        gallery_type: str = "major",
        max_comments: int = 10,
        max_images: int = 3,
        source_id: str | None = None,
    ):
        super().__init__(impersonate="chrome")
        self.gallery_id = gallery_id
        self.gallery_type = gallery_type
        self.max_comments = max_comments
        self.max_images = max_images
        self.source_name = source_id or f"dc_{gallery_id}"

    def _board_url(self, action: str, query: str) -> str:
        path = _GALLERY_TYPE_PATH.get(self.gallery_type, "board")
        return f"{_BASE_URL}/{path}/{action}/?id={self.gallery_id}&{query}"

    def parse_list_html(self, html: str) -> list[dict]:
        """목록 페이지 HTML에서 공지 제외 최신 일반 게시글 메타 및 반응지표를 추출합니다."""
        soup = BeautifulSoup(html, "lxml")
        items: list[dict] = []

        for row in soup.select("tr.ub-content"):
            num_el = row.select_one("td.gall_num")
            num_text = num_el.get_text(strip=True) if num_el else ""
            if not num_text.isdigit():
                continue

            title_el = row.select_one("td.gall_tit a:not(.reply_numbox)")
            title = title_el.get_text(strip=True) if title_el else ""
            if not title:
                continue

            author, author_id = _extract_author(row)
            reply_el = row.select_one("td.gall_tit .reply_numbox .reply_num")
            date_el = row.select_one("td.gall_date")
            count_el = row.select_one("td.gall_count")
            rec_el = row.select_one("td.gall_recommend")
            raw_date = (date_el.get("title") or date_el.get_text(strip=True)) if date_el else ""

            items.append(
                {
                    "post_no": num_text,
                    "source_post_id": num_text,
                    "post_id": f"{self.source_name}#{num_text}",
                    "title": title,
                    "author": author,
                    "author_id": author_id,
                    "posted_at": parse_dc_datetime(str(raw_date)),
                    "post_url": self._board_url("view", f"no={num_text}"),
                    "like_count": _parse_int(rec_el.get_text(strip=True)) if rec_el else 0,
                    "view_count": _parse_int(count_el.get_text(strip=True)) if count_el else 0,
                    "comment_count": _parse_int(reply_el.get_text(strip=True)) if reply_el else 0,
                }
            )
        return items

    def parse_detail_html(self, html: str) -> tuple[str, list[str], list[str], str | None]:
        """상세 HTML에서 본문, 이미지 URL, 외부 액션 URL, 댓글 조회용 e_s_n_o 토큰을 추출합니다."""
        soup = BeautifulSoup(html, "lxml")
        content_el = soup.select_one(".write_div")
        image_urls, raw_links = extract_html_media(
            content_el,
            ignored_img_pattern=_IGNORED_IMG_PATTERN,
            lazy_src_attr="data-original",
        )
        content = content_el.get_text(separator="\n", strip=True) if content_el else ""
        action_urls = extract_action_urls(raw_links, [content], ignored_host_pattern=_IGNORED_ACTION_HOST_PATTERN)

        esno_el = soup.select_one("input[name='e_s_n_o']")
        esno = str(esno_el.get("value")).strip() if esno_el and esno_el.get("value") else None
        return content, image_urls, action_urls, esno

    def _fetch_comments(self, post_no: str, esno: str | None, post_url: str) -> list[str]:
        """디시인사이드 댓글 Ajax 엔드포인트에서 상위 댓글을 최대 max_comments개 수집합니다."""
        if not esno or self.max_comments <= 0:
            return []

        payload = {
            "id": self.gallery_id,
            "no": post_no,
            "cmt_id": self.gallery_id,
            "cmt_no": post_no,
            "e_s_n_o": esno,
            "comment_page": "1",
            "sort": "D",
            "_GALLTYPE_": _GALLERY_TYPE_CODE.get(self.gallery_type, "G"),
        }
        headers = {"Referer": post_url, "X-Requested-With": "XMLHttpRequest", "Origin": _BASE_URL}
        try:
            resp = self.session.post(f"{_BASE_URL}/board/comment/", data=payload, headers=headers, timeout=10)
            if resp.status_code != 200:
                return []
            comments: list[str] = []
            for c in resp.json().get("comments") or []:
                if c.get("del_yn") == "Y":
                    continue
                memo = BeautifulSoup(str(c.get("memo") or ""), "lxml").get_text(" ", strip=True)
                if memo and memo != "댓글돌이":
                    comments.append(memo)
                    if len(comments) >= self.max_comments:
                        break
            return comments
        except Exception as exc:
            logger.debug("DCInside comment fetch failed (#%s): %s", post_no, exc)
            return []

    def _fetch_list_page(self, page: int) -> list[dict[str, Any]]:
        resp = self.session.get(
            self._board_url("lists", f"page={page}"),
            headers={"Referer": f"{_BASE_URL}/"},
            timeout=15,
        )
        resp.raise_for_status()
        return self.parse_list_html(resp.text)

    def scan_list(
        self,
        *,
        stop_before: datetime | None = None,
        max_pages: int = 20,
    ) -> tuple[list[dict[str, Any]], bool]:
        """최신 목록 페이지를 stop_before 또는 max_pages까지 스캔합니다."""
        logger.info(
            "Scanning DCInside [%s] list (max_pages=%d, stop_before=%s)...",
            self.gallery_id,
            max_pages,
            stop_before.isoformat(timespec="seconds") if stop_before else "none",
        )
        list_items, reached_boundary = self._scan_pages(
            self._fetch_list_page,
            id_key="post_no",
            stop_before=stop_before,
            max_pages=max_pages,
            delay_range=(0.8, 1.8),
            error_context=f"DCInside [{self.gallery_id}] list",
        )
        logger.info(
            "Scanned %d list item(s) from DCInside [%s] (reached_boundary=%s)",
            len(list_items),
            self.gallery_id,
            reached_boundary,
        )
        return list_items, reached_boundary

    def fetch_post_detail(self, item: dict[str, Any]) -> RawPost | None:
        post_no, post_url = str(item["post_no"]), str(item["post_url"])
        resp = self.session.get(post_url, headers={"Referer": self._board_url("lists", "page=1")}, timeout=15)
        if resp.status_code == 404:
            return None
        resp.raise_for_status()

        content, image_urls, action_urls, esno = self.parse_detail_html(resp.text)
        comments = self._fetch_comments(post_no, esno, post_url)
        action_urls = extract_action_urls(
            action_urls,
            comments,
            ignored_host_pattern=_IGNORED_ACTION_HOST_PATTERN,
        )
        return self._build_raw_post(
            item,
            content=content,
            comments=comments,
            image_urls=image_urls,
            action_urls=action_urls,
            max_images=self.max_images,
        )
