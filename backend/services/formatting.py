"""디스코드 마크다운 포맷터 (이모지 없음, 담백한 2줄/항목 카드, 인라인 하이퍼링크) 및 LLM 컨텍스트 포맷터."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta
from itertools import batched
from typing import Any

from backend.domain import normalize_action_url
from shared.config import now_kst, parse_iso_kst

_SHORT_DEAL_TYPES: dict[str, str] = {
    "타겟/계정별": "타겟",
    "추첨/랜덤": "추첨",
    "선착순": "선착순",
}

__all__ = [
    "default_expires_at",
    "format_briefing_messages",
    "format_deal_for_dedup",
    "format_deal_for_embedding",
    "format_deals_for_tool",
    "format_freshness",
    "format_price",
    "format_qa_response",
    "parse_iso_kst",
]


def default_expires_at(posted_at_iso: str, hours: int = 12) -> str:
    """기한 미명시 당일/선착순 딜의 보수적 만료 시각(posted_at + 12시간)을 반환합니다."""
    posted = parse_iso_kst(posted_at_iso) or now_kst()
    return (posted + timedelta(hours=hours)).isoformat(timespec="seconds")


def format_price(price_krw: int | None) -> str:
    if price_krw is None:
        return ""
    return f"{int(price_krw):,}원"


def _format_expiry(expires: datetime | None, current: datetime) -> str:
    if expires is None:
        return "마감 미정"
    if expires <= current:
        return "마감됨"
    if expires.date() == current.date():
        return f"오늘 {expires.strftime('%H:%M')} 마감"
    if expires.date() == (current + timedelta(days=1)).date():
        return f"내일 {expires.strftime('%H:%M')} 마감"
    return f"{expires.strftime('%m/%d %H:%M')} 마감"


def _format_elapsed(posted: datetime | None, current: datetime) -> str:
    if posted is None:
        return "시각 미상"
    diff_minutes = max(0, int((current - posted).total_seconds() // 60))
    if diff_minutes < 1:
        return "방금 전"
    if diff_minutes < 60:
        return f"{diff_minutes}분 전"
    if diff_minutes < 60 * 24:
        return f"{diff_minutes // 60}시간 전"
    return f"{diff_minutes // (60 * 24)}일 전"


def format_freshness(posted_at_iso: str | None, expires_at_iso: str | None, now: datetime | None = None) -> str:
    """예: '오늘 19:28 마감 · 7시간 전' (이모지 없음)."""
    current = now or now_kst()
    exp_str = _format_expiry(parse_iso_kst(expires_at_iso), current)
    reg_str = _format_elapsed(parse_iso_kst(posted_at_iso), current)
    return f"{exp_str} · {reg_str}"


def _md_link(label: str, url: str) -> str:
    """디스코드 마크다운 링크 (<URL> 감싸기로 링크 미리보기 억제)."""
    safe_url = url.strip().replace(" ", "%20").replace("<", "").replace(">", "")
    return f"[{label}](<{safe_url}>)"


def _format_deal_headline(deal: Mapping[str, Any], *, include_expired_badge: bool = False) -> str:
    """1행: **[플랫폼] 상품명 · 가격** (유형) — 중복 플랫폼/가격 표기 자동 정리."""
    name = str(deal.get("brand_product") or deal.get("title") or "할인 정보").strip()
    platform = str(deal.get("platform") or "").strip()
    if platform and not name.lower().startswith(platform.lower()) and f"[{platform}]" not in name:
        title_part = f"[{platform}] {name}"
    else:
        title_part = name

    price = format_price(deal.get("effective_price_krw"))
    if price and price not in title_part:
        title_part = f"{title_part} · {price}"

    badges: list[str] = []
    if include_expired_badge and str(deal.get("status") or "").upper() == "EXPIRED":
        badges.append("종료")
    short_type = _SHORT_DEAL_TYPES.get(str(deal.get("deal_type") or "").strip(), "")
    if short_type:
        badges.append(short_type)
    suffix = f" ({' · '.join(badges)})" if badges else ""
    return f"**{title_part}**{suffix}"


def _format_deal_meta_line(deal: Mapping[str, Any], now: datetime | None = None) -> str:
    """2행: 마감 · 경과시간 · 바로가기 · 원문 (디스코드 마크다운 인라인 링크)."""
    parts = [format_freshness(deal.get("posted_at"), deal.get("expires_at"), now=now)]
    action_url = str(deal.get("action_url") or "").strip()
    post_url = str(deal.get("post_url") or "").strip()
    if action_url:
        parts.append(_md_link("바로가기", action_url))
    if post_url:
        parts.append(_md_link("원문", post_url))
    return " · ".join(parts)


def _render_deal_lines(
    deals: Sequence[Mapping[str, Any]],
    *,
    start: int = 1,
    now: datetime,
    include_expired_badge: bool = False,
) -> list[str]:
    """딜 목록을 번호 매긴 2줄 디스코드 마크다운 카드 라인 목록으로 렌더링합니다."""
    lines: list[str] = []
    for idx, deal in enumerate(deals, start=start):
        lines.append(f"{idx}. {_format_deal_headline(deal, include_expired_badge=include_expired_badge)}")
        lines.append(f"   {_format_deal_meta_line(deal, now=now)}")
    return lines


def format_briefing_messages(
    deals: list[dict[str, Any]],
    now: datetime | None = None,
    page_size: int = 10,
) -> list[str]:
    """Track 2 브리핑 메시지 목록 (디스코드 마크다운, 이모지 없음, page_size 단위로 분할해 전건 발송)."""
    if not deals:
        return []
    current = now or now_kst()
    total = len(deals)
    size = max(1, page_size)
    pages = list(batched(deals, size))
    total_pages = len(pages)

    messages: list[str] = []
    for page_idx, chunk in enumerate(pages):
        page_suffix = f" ({page_idx + 1}/{total_pages})" if total_pages > 1 else ""
        lines = [f"**{current.strftime('%m/%d %H:%M')} · 총 {total}건{page_suffix}**", ""]
        lines.extend(_render_deal_lines(chunk, start=page_idx * size + 1, now=current))
        messages.append("\n".join(lines))

    return messages


def format_deal_for_dedup(label: str, deal: Mapping[str, Any], *, include_meta: bool = False) -> str:
    """Stage 2/3 중복 대조 프롬프트용 단일 딜 요약 라인."""
    price = format_price(deal.get("effective_price_krw")) or "가격미상"
    name = str(deal.get("brand_product") or deal.get("title") or "").strip()
    platform = deal.get("platform") or "미상"
    meta = (
        f" | 유형: {deal.get('deal_type', '확정할인')} | 좋아요: {deal.get('max_like_count', 0)}"
        if include_meta
        else ""
    )
    raw_title = str(deal.get("title") or "").strip()
    title_part = f" | 원문제목: {raw_title[:60]}" if raw_title and raw_title != name else ""
    norm_url = normalize_action_url(deal.get("action_url"))
    url_part = f" | 링크: {norm_url[:80]}" if norm_url else ""
    return (
        f"{label} {name} | 플랫폼: {platform} | {price}{meta}"
        f"{title_part}{url_part} | 요약: {deal.get('summary_ko', '')}"
    )


def format_deal_for_embedding(deal: Mapping[str, Any]) -> str:
    """임베딩 벡터 생성용 안정적 텍스트 표현 (변동 메타 필드 deal_id/posted_at/like_count 제외)."""
    parts: list[str] = []
    platform = str(deal.get("platform") or "").strip()
    if platform:
        parts.append(platform)
    brand_product = str(deal.get("brand_product") or "").strip()
    if brand_product:
        parts.append(brand_product)
    title = str(deal.get("title") or "").strip()
    if title and title != brand_product:
        parts.append(title)
    price = format_price(deal.get("effective_price_krw"))
    if price:
        parts.append(price)
    summary = str(deal.get("summary_ko") or "").strip()
    if summary:
        parts.append(summary)
    norm_url = normalize_action_url(deal.get("action_url"))
    if norm_url:
        parts.append(norm_url)
    return " | ".join(parts)


def format_qa_response(
    intro: str,
    deals: list[dict[str, Any]],
    *,
    now: datetime | None = None,
    include_status: bool = False,
) -> str:
    """Track 3 QA 응답 포맷터 (한 줄 안내 + DB 원본 기반 2줄 카드·링크 결정론적 렌더링)."""
    header = (intro or "").strip()
    if not deals:
        return header or "현재 조건에 맞는 할인 정보가 없습니다."

    current = now or now_kst()
    lines: list[str] = []
    if header:
        lines.extend([f"**{header}**", ""])
    lines.extend(_render_deal_lines(deals, start=1, now=current, include_expired_badge=include_status))
    return "\n".join(lines)


def format_deals_for_tool(deals: list[dict[str, Any]], *, include_status: bool = False) -> str:
    """Track 3 QA 선별 프롬프트용 구조화 목록 (각 항목에 deal_id 포함, 링크는 코드가 후처리 조립)."""
    if not deals:
        return "(조회된 할인 정보 없음)"
    current = now_kst()
    lines: list[str] = []
    for d in deals:
        deal_id = str(d.get("deal_id") or "")
        name = d.get("brand_product") or d.get("title") or "할인 정보"
        platform = f"[{d['platform']}] " if d.get("platform") else ""
        deal_type = d.get("deal_type") or "확정할인"
        price = format_price(d.get("effective_price_krw")) or "가격미상"
        status_tag = f"[{d.get('status')}] " if include_status else ""
        freshness = format_freshness(d.get("posted_at"), d.get("expires_at"), now=current)
        conditions = ", ".join(d.get("conditions") or [])
        lines.append(
            f"- {deal_id} | {status_tag}{platform}{name} ({deal_type}) | "
            f"체감가: {price} | 조건: {conditions or '없음'} | "
            f"요약: {d.get('summary_ko', '')} | {freshness}"
        )
    return "\n".join(lines)
