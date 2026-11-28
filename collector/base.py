"""수집기 베이스 클래스 (curl_cffi Chrome TLS 위장 · 이미지 리사이징 · 공통 HTML/URL/댓글 유틸)."""

from __future__ import annotations

import base64
import io
import logging
import random
import re
import time
from abc import ABC, abstractmethod
from collections.abc import Sequence
from typing import Any

from curl_cffi import requests as cffi_requests
from PIL import Image

from shared.schemas import EncodedImage, RawPost

logger = logging.getLogger(__name__)

_URL_IN_TEXT_PATTERN = re.compile(r"https?://[^\s<>\"'()]+")

# 모든 수집기에서 구매/쿠폰 액션 링크 후보에서 제외할 공통 SNS·동영상·위키 호스트
COMMON_IGNORED_ACTION_HOSTS = (
    r"youtube\.com|youtu\.be|instagram\.com|twitter\.com|x\.com|"
    r"twitch\.tv|chzzk\.naver\.com|namu\.wiki"
)


def extract_action_urls(
    urls: Sequence[str],
    texts: Sequence[str],
    *,
    ignored_host_pattern: re.Pattern[str],
    limit: int = 5,
) -> list[str]:
    """링크 목록과 텍스트 본문/댓글에서 SNS·자체 도메인을 제외한 외부 구매/쿠폰 URL을 추출합니다."""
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


def select_head_tail_comments(comments: Sequence[str], max_comments: int) -> list[str]:
    """댓글이 많을 때 앞쪽(추가 정보/링크)과 뒤쪽(최신 품절/마감 제보)을 혼합 추출합니다."""
    if max_comments <= 0:
        return []
    if len(comments) <= max_comments:
        return list(comments)
    head_n = min(5, max_comments // 3)
    tail_n = max_comments - head_n
    head = list(comments[:head_n]) if head_n > 0 else []
    tail = list(comments[-tail_n:]) if tail_n > 0 else []
    return head + tail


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
                encoded = resize_image_to_base64(resp.content, source_url=url)
                if encoded:
                    encoded_images.append(encoded)
            except Exception as exc:
                logger.debug("Failed to download image %s: %s", url, exc)
        return encoded_images

    @abstractmethod
    def collect(self, pages: int = 2, limit: int | None = None) -> list[RawPost]:
        """최신 N페이지 게시글을 수집해 공통 RawPost 리스트로 반환합니다."""
