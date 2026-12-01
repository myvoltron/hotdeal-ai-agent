"""수집기 베이스 클래스 (curl_cffi Chrome TLS 위장 · 이미지 리사이징 · 공통 HTML/URL/페이지 스캔 유틸)."""

from __future__ import annotations

import base64
import io
import logging
import random
import re
import time
from abc import ABC, abstractmethod
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime
from typing import Any

from curl_cffi import requests as cffi_requests
from PIL import Image

from shared.config import parse_iso_kst
from shared.schemas import EncodedImage, RawPost

logger = logging.getLogger(__name__)

_URL_IN_TEXT_PATTERN = re.compile(r"https?://[^\s<>\"'()]+")
MAX_IMAGE_BYTES = 5 * 1024 * 1024  # 5MB

__all__ = [
    "BaseCollector",
    "extract_action_urls",
    "extract_html_media",
    "parse_iso_kst",
    "resize_image_to_base64",
]


def extract_action_urls(
    urls: Sequence[str],
    texts: Sequence[str],
    *,
    ignored_host_pattern: re.Pattern[str],
    limit: int = 5,
) -> list[str]:
    """링크 목록과 텍스트 본문/댓글에서 자체 도메인을 제외한 외부 URL을 추출합니다."""
    candidates = list(urls)
    for text in texts:
        candidates.extend(_URL_IN_TEXT_PATTERN.findall(text or ""))

    found: list[str] = []
    for raw in candidates:
        u = raw.strip().rstrip(".,;)]}")
        if u.startswith("http") and not ignored_host_pattern.search(u) and u not in found:
            found.append(u)
            if len(found) >= limit:
                break
    return found


def extract_html_media(
    node: Any,
    *,
    ignored_img_pattern: re.Pattern[str],
    lazy_src_attr: str,
) -> tuple[list[str], list[str]]:
    """BeautifulSoup 요소에서 유효 이미지 URL과 외부 앵커 href 목록을 추출합니다."""
    image_urls: list[str] = []
    raw_links: list[str] = []
    if node is None:
        return image_urls, raw_links

    for img in node.find_all("img"):
        src = str(img.get(lazy_src_attr) or img.get("src") or "").strip()
        if src.startswith("//"):
            src = "https:" + src
        if src.startswith("http") and not ignored_img_pattern.search(src) and src not in image_urls:
            image_urls.append(src)

    for a_tag in node.find_all("a", href=True):
        href = str(a_tag.get("href") or "").strip()
        if href.startswith("http"):
            raw_links.append(href)

    return image_urls, raw_links


def resize_image_to_base64(
    image_bytes: bytes,
    source_url: str | None = None,
    max_dim: int = 1024,
    min_dim: int = 80,
    quality: int = 80,
) -> EncodedImage | None:
    """이미지를 리사이즈(긴 변 max_dim 이하 JPEG) 후 Base64로 인코딩합니다.

    작은 아이콘/배지(min_dim 미만)나 손상된 이미지는 None을 반환해 제외합니다.
    """
    try:
        with Image.open(io.BytesIO(image_bytes)) as img:
            width, height = img.size
            if width < min_dim or height < min_dim:
                return None

            if img.mode not in ("RGB", "L"):
                background = Image.new("RGB", img.size, (255, 255, 255))
                if img.mode == "RGBA":
                    background.paste(img, mask=img.split()[3])
                else:
                    background.paste(img.convert("RGB"))
                img = background
            elif img.mode == "L":
                img = img.convert("RGB")

            if max(width, height) > max_dim:
                img.thumbnail((max_dim, max_dim), Image.Resampling.LANCZOS)

            buf = io.BytesIO()
            img.save(buf, format="JPEG", quality=quality, optimize=True)
            encoded = base64.b64encode(buf.getvalue()).decode("ascii")
            return EncodedImage(mime_type="image/jpeg", data_b64=encoded, source_url=source_url)
    except Exception as exc:
        logger.debug("Image decode/resize skipped (%s): %s", source_url, exc)
        return None


class BaseCollector(ABC):
    """Chrome TLS 지문 위장(curl_cffi) 기반 수집기 베이스 클래스."""

    source_name: str = ""

    def __init__(self, impersonate: str = "chrome"):
        self.session = cffi_requests.Session(impersonate=impersonate)
        self.session.headers.update({"Accept-Language": "ko-KR,ko;q=0.9,en-US;q=0.8,en;q=0.7"})

    @staticmethod
    def delay(min_sec: float = 1.0, max_sec: float = 3.0) -> None:
        time.sleep(random.uniform(min_sec, max_sec))

    def download_and_encode_images(
        self,
        image_urls: list[str],
        referer: str,
        max_images: int = 3,
    ) -> list[EncodedImage]:
        """본문 이미지를 로컬 세션(Referer/쿠키 포함)으로 다운로드해 리사이즈합니다."""
        encoded_images: list[EncodedImage] = []
        for url in image_urls:
            if len(encoded_images) >= max_images:
                break
            try:
                resp = self.session.get(url, headers={"Referer": referer}, timeout=10)
                if resp.status_code != 200 or not resp.content:
                    continue
                content_length = (getattr(resp, "headers", None) or {}).get("content-length")
                if content_length is not None:
                    try:
                        if int(content_length) > MAX_IMAGE_BYTES:
                            logger.debug("Skipping oversized image (%s bytes): %s", content_length, url)
                            continue
                    except (TypeError, ValueError):
                        pass
                if len(resp.content) > MAX_IMAGE_BYTES:
                    logger.debug("Skipping oversized image (%d bytes): %s", len(resp.content), url)
                    continue
                encoded = resize_image_to_base64(resp.content, source_url=url)
                if encoded:
                    encoded_images.append(encoded)
            except Exception as exc:
                logger.debug("Failed to download image %s: %s", url, exc)
        return encoded_images

    def _scan_pages(
        self,
        fetch_page: Callable[[int], list[dict[str, Any]]],
        *,
        id_key: str,
        stop_before: datetime | None,
        max_pages: int,
        delay_range: tuple[float, float],
        seen_ids: set[str] | None = None,
        error_context: str = "",
    ) -> tuple[list[dict[str, Any]], bool]:
        """목록 페이지를 순회하며 stop_before 경계 판별·중복 제거·오류 격리를 공통 처리합니다."""
        seen = seen_ids if seen_ids is not None else set()
        collected: list[dict[str, Any]] = []
        reached_boundary = stop_before is None
        context_label = error_context or self.source_name

        for page in range(1, max_pages + 1):
            try:
                page_items = fetch_page(page)
            except Exception as exc:
                logger.error("Failed to fetch %s page %d: %s", context_label, page, exc)
                reached_boundary = False
                break

            if not page_items:
                reached_boundary = True
                break

            page_has_recent = False
            for item in page_items:
                item_dt = parse_iso_kst(item.get("posted_at"))
                if stop_before is not None and item_dt is not None and item_dt < stop_before:
                    continue
                page_has_recent = True
                item_id = str(item[id_key])
                if item_id not in seen:
                    seen.add(item_id)
                    collected.append(item)

            if stop_before is not None and not page_has_recent:
                reached_boundary = True
                break

            if page < max_pages:
                self.delay(*delay_range)

        return collected, reached_boundary

    def _build_raw_post(
        self,
        item: Mapping[str, Any],
        *,
        content: str,
        comments: list[str],
        image_urls: list[str],
        action_urls: list[str],
        max_images: int,
        comment_count: int | None = None,
    ) -> RawPost:
        """목록 메타와 상세 파싱 결과·이미지를 결합해 공통 RawPost를 조립합니다."""
        post_url = str(item["post_url"])
        source_post_id = str(item.get("source_post_id") or item.get("post_no") or item.get("article_id") or "")
        encoded_images = self.download_and_encode_images(image_urls, referer=post_url, max_images=max_images)
        return RawPost(
            source=self.source_name,
            source_post_id=source_post_id,
            title=str(item["title"]),
            content=content,
            comments=comments,
            image_urls=image_urls,
            action_urls=action_urls,
            images=encoded_images,
            post_url=post_url,
            posted_at=str(item["posted_at"]),
            author=str(item.get("author") or ""),
            author_id=str(item.get("author_id") or ""),
            like_count=int(item.get("like_count") or 0),
            view_count=int(item.get("view_count") or 0),
            comment_count=int(item.get("comment_count") or 0) if comment_count is None else int(comment_count),
        )

    @abstractmethod
    def scan_list(
        self,
        *,
        stop_before: datetime | None = None,
        max_pages: int = 20,
    ) -> tuple[list[dict[str, Any]], bool]:
        """목록 페이지만 빠르게 스캔해 (게시글 메타 목록, stop_before 경계 도달 여부)를 반환합니다."""

    @abstractmethod
    def fetch_post_detail(self, item: dict[str, Any]) -> RawPost | None:
        """단일 목록 항목의 상세 본문·댓글·이미지를 수집해 RawPost로 반환합니다 (접근 불가/삭제 시 None)."""

    def collect_items(
        self,
        items: Sequence[dict[str, Any]],
        *,
        delay_range: tuple[float, float] = (0.8, 2.0),
    ) -> tuple[list[RawPost], bool]:
        """선별된 목록 항목들만 상세 수집하고 (수집 결과, 전건 오류 없이 완료 여부)를 반환합니다."""
        posts: list[RawPost] = []
        all_ok = True
        total = len(items)
        for idx, item in enumerate(items, start=1):
            try:
                post = self.fetch_post_detail(item)
                if post is not None:
                    posts.append(post)
            except Exception as exc:
                all_ok = False
                logger.warning(
                    "Failed to fetch detail for %s#%s: %s",
                    self.source_name,
                    item.get("source_post_id"),
                    exc,
                )
            if idx < total:
                self.delay(*delay_range)
        return posts, all_ok

    def collect(self, pages: int = 2, limit: int | None = None) -> list[RawPost]:
        """최신 N페이지 게시글을 수집해 공통 RawPost 리스트로 반환합니다."""
        list_items, _ = self.scan_list(stop_before=None, max_pages=pages)
        if limit is not None:
            list_items = list_items[:limit]
        posts, _ = self.collect_items(list_items)
        return posts
