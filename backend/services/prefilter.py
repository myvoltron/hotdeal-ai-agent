"""통합 3단계 순수 블랙리스트 1차 필터링 (디시·네이버 동일 규칙, DB 차단 규칙 캐시)."""

from __future__ import annotations

import logging
import re
import time
from collections.abc import Sequence
from typing import Any

from shared.defaults import DEFAULT_BLOCK_KEYWORDS
from shared.schemas import RawPost

logger = logging.getLogger(__name__)

# [1순위] 이미 종료/품절 말머리가 붙은 제목 패턴
EXPIRED_TITLE_PATTERN = re.compile(
    r"(\[(?:종료|품절|마감|끌올종료|판매종료)\]|"
    r"\((?:종료|품절|마감|판매종료)\)|"
    r"(?:^|\s)(?:종료됨|품절됨|마감됨|끝남)(?:\s|$))"
)

# [3순위] 초단문 뻘글 판별 시 예외적으로 살려둘 최소 핵심 혜택어 (숫자나 외부 링크가 없어도 통과)
CORE_BENEFIT_PATTERN = re.compile(
    r"(할인|쿠폰|특가|선착|반값|무료|증정|핫딜|적립|페이백|배민|요기요|쿠팡이츠|땡겨요|타겟|랜덤|행사|세일|이벤트)",
    re.IGNORECASE,
)

SHORT_CONTENT_MIN_CHARS = 15
_BLOCKED_AUTHOR_PREFIX = "blocked_author:"
_BLOCKED_TITLE_PREFIX = "blocked_rule:"


def _match_blocked_author(
    post: RawPost,
    block_authors: Sequence[str] | frozenset[str] | None,
) -> str | None:
    if not block_authors or not post.author_key:
        return None
    active_authors = (
        block_authors
        if isinstance(block_authors, (set, frozenset))
        else {str(a).strip() for a in block_authors if str(a).strip()}
    )
    return post.author_key if post.author_key in active_authors else None


def _match_blocked_title(title: str, block_keywords: Sequence[str] | None) -> str | None:
    active_blocks = DEFAULT_BLOCK_KEYWORDS if block_keywords is None else block_keywords
    title_lower = title.lower()
    for kw in active_blocks:
        cleaned = (kw or "").strip()
        if cleaned and cleaned.lower() in title_lower:
            return cleaned
    return None


def _is_low_signal_short_post(post: RawPost, title: str, content: str) -> bool:
    if len(content) >= SHORT_CONTENT_MIN_CHARS or post.action_urls:
        return False
    combined = f"{title} {content}"
    return not (re.search(r"\d", combined) or CORE_BENEFIT_PATTERN.search(combined))


def run_prefilter(
    post: RawPost,
    block_keywords: Sequence[str] | None = None,
    block_authors: Sequence[str] | frozenset[str] | None = None,
) -> tuple[bool, str | None, str | None]:
    """모든 소스에 동일하게 적용되는 순수 블랙리스트 1차 필터링 (LLM 비용 0원).

    우선순위:
      1순위: 빈 제목 / 종료·품절 말머리 -> 즉시 탈락
      2순위: DB 차단 규칙 — 작성자(BLOCK_AUTHOR, `{source}#{author_id}` 정확 일치) & 제목(BLOCK_TITLE) -> 즉시 탈락
      3순위: 초단문 뻘글(본문 15자 미만 + 숫자 없음 + 핵심 혜택어 없음 + 외부 링크 없음) -> 이미지 유무 무관 탈락
      그 외: 전부 통과 -> Gemini 정제

    Returns:
        (passed, skip_reason, matched_block_key)
    """
    title = (post.title or "").strip()
    content = (post.content or "").strip()

    if not title:
        return False, "empty_title", None
    if EXPIRED_TITLE_PATTERN.search(title):
        return False, "expired_title_prefix", None
    if blocked_author := _match_blocked_author(post, block_authors):
        return False, f"{_BLOCKED_AUTHOR_PREFIX}{blocked_author}", blocked_author
    if blocked_kw := _match_blocked_title(title, block_keywords):
        return False, f"{_BLOCKED_TITLE_PREFIX}{blocked_kw}", blocked_kw
    if _is_low_signal_short_post(post, title, content):
        return False, "short_low_signal_post", None

    return True, None, None


class PrefilterService:
    """filter_rules 테이블의 ACTIVE 차단 규칙(BLOCK_TITLE · BLOCK_AUTHOR)을 TTL 캐시로 운용하는 필터 서비스."""

    def __init__(self, repo: Any | None = None, cache_ttl_seconds: int = 300):
        self.repo = repo
        self.cache_ttl_seconds = cache_ttl_seconds
        self._cached_keywords: list[str] | None = None
        self._cached_authors: frozenset[str] | None = None
        self._cache_loaded_at: float = 0.0

    def invalidate_cache(self) -> None:
        self._cached_keywords = None
        self._cached_authors = None
        self._cache_loaded_at = 0.0

    def _ensure_cache(self) -> tuple[list[str], frozenset[str]]:
        if self.repo is None:
            return list(DEFAULT_BLOCK_KEYWORDS), frozenset()

        now_mono = time.monotonic()
        if (
            self._cached_keywords is not None
            and self._cached_authors is not None
            and (now_mono - self._cache_loaded_at) < self.cache_ttl_seconds
        ):
            return self._cached_keywords, self._cached_authors

        try:
            title_rules = self.repo.list_filter_rules(rule_type="BLOCK_TITLE", status="ACTIVE")
            author_rules = self.repo.list_filter_rules(rule_type="BLOCK_AUTHOR", status="ACTIVE")
            self._cached_keywords = [str(r["keyword"]) for r in title_rules if r.get("keyword")]
            self._cached_authors = frozenset(str(r["keyword"]).strip() for r in author_rules if r.get("keyword"))
            self._cache_loaded_at = now_mono
            return self._cached_keywords, self._cached_authors
        except Exception as exc:
            logger.warning("Failed to load filter_rules from DynamoDB; falling back to defaults: %s", exc)
            return list(DEFAULT_BLOCK_KEYWORDS), frozenset()

    def evaluate(self, post: RawPost) -> tuple[bool, str | None]:
        keywords, authors = self._ensure_cache()
        passed, skip_reason, matched_key = run_prefilter(
            post,
            block_keywords=keywords,
            block_authors=authors,
        )
        if not passed and matched_key and self.repo is not None:
            rule_type = "BLOCK_AUTHOR" if (skip_reason or "").startswith(_BLOCKED_AUTHOR_PREFIX) else "BLOCK_TITLE"
            self.repo.increment_filter_rule_hit(matched_key, rule_type=rule_type)
        return passed, skip_reason
