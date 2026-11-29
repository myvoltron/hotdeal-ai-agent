"""텔레그램 HTML 포맷터 (이모지 없음, 담백한 2줄/항목 카드, 인라인 하이퍼링크) 및 LLM 컨텍스트 포맷터."""

from __future__ import annotations

import html
from collections.abc import Mapping
from datetime import datetime, timedelta
from typing import Any

from shared.config import KST, now_kst


def parse_iso_kst(iso_str: str | None) -> datetime | None:
    if not iso_str:
        return None
    try:
        dt = datetime.fromisoformat(iso_str.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            return dt.replace(tzinfo=KST)
        return dt.astimezone(KST)
    except ValueError:
        return None


def default_expires_at(posted_at_iso: str, hours: int = 12) -> str:
    """기한 미명시 당일/선착순 딜의 보수적 만료 시각(posted_at + 12시간)을 반환합니다."""
    posted = parse_iso_kst(posted_at_iso) or now_kst()
    return (posted + timedelta(hours=hours)).isoformat(timespec="seconds")


def format_price(price_krw: int | None) -> str:
    if price_krw is None:
        return ""
    return f"{int(price_krw):,}원"


def format_freshness(posted_at_iso: str | None, expires_at_iso: str | None, now: datetime | None = None) -> str:
    """예: '오늘 19:28 마감 · 7시간 전' (이모지 없음)."""
    current = now or now_kst()
    posted = parse_iso_kst(posted_at_iso)
    expires = parse_iso_kst(expires_at_iso)

    if expires:
        if expires <= current:
            exp_str = "마감됨"
        elif expires.date() == current.date():
            exp_str = f"오늘 {expires.strftime('%H:%M')} 마감"
        elif expires.date() == (current + timedelta(days=1)).date():
            exp_str = f"내일 {expires.strftime('%H:%M')} 마감"
        else:
            exp_str = f"{expires.strftime('%m/%d %H:%M')} 마감"
    else:
        exp_str = "마감 미정"

    if posted:
        diff_minutes = max(0, int((current - posted).total_seconds() // 60))
        if diff_minutes < 1:
            reg_str = "방금 전"
        elif diff_minutes < 60:
            reg_str = f"{diff_minutes}분 전"
        elif diff_minutes < 60 * 24:
            reg_str = f"{diff_minutes // 60}시간 전"
        else:
            reg_str = f"{diff_minutes // (60 * 24)}일 전"
    else:
        reg_str = "시각 미상"

    return f"{exp_str} · {reg_str}"


def _esc(text: Any) -> str:
    return html.escape(str(text or ""), quote=True)


def _format_deal_headline(deal: Mapping[str, Any]) -> str:
    """1행: <b>[플랫폼] 상품명 · 가격</b> (유형) — 중복 플랫폼/가격 표기 자동 정리."""
    name = str(deal.get("brand_product") or deal.get("title") or "할인 정보").strip()
    platform = str(deal.get("platform") or "").strip()
    if platform and not name.lower().startswith(platform.lower()) and f"[{platform}]" not in name:
        title_part = f"[{platform}] {name}"
    else:
        title_part = name

    price = format_price(deal.get("effective_price_krw"))
    if price and price not in title_part:
        title_part = f"{title_part} · {price}"

    deal_type = str(deal.get("deal_type") or "").strip()
    short_type = {
        "타겟/계정별": "타겟",
        "추첨/랜덤": "추첨",
        "선착순": "선착순",
    }.get(deal_type, "")
    type_suffix = f" ({_esc(short_type)})" if short_type else ""

    return f"<b>{_esc(title_part)}</b>{type_suffix}"


def _format_deal_meta_line(deal: Mapping[str, Any], now: datetime | None = None) -> str:
    """2행: 마감 · 경과시간 · 바로가기 · 원문 (HTML 인라인 링크)."""
    parts = [_esc(format_freshness(deal.get("posted_at"), deal.get("expires_at"), now=now))]
    action_url = str(deal.get("action_url") or "").strip()
    post_url = str(deal.get("post_url") or "").strip()
    if action_url:
        parts.append(f'<a href="{_esc(action_url)}">바로가기</a>')
    if post_url:
        parts.append(f'<a href="{_esc(post_url)}">원문</a>')
    return " · ".join(parts)


def format_briefing_messages(
    deals: list[dict[str, Any]],
    now: datetime | None = None,
    page_size: int = 15,
) -> list[str]:
    """Track 2 브리핑 메시지 목록 (HTML, 이모지 없음, page_size 단위로 분할해 전건 발송)."""
    if not deals:
        return []
    current = now or now_kst()
    total = len(deals)
    size = max(1, page_size)
    total_pages = (total + size - 1) // size

    messages: list[str] = []
    for page_idx in range(total_pages):
        start = page_idx * size
        chunk = deals[start : start + size]
        page_suffix = f" ({page_idx + 1}/{total_pages})" if total_pages > 1 else ""
        lines = [f"<b>{current.strftime('%m/%d %H:%M')} · 총 {total}건{page_suffix}</b>", ""]
        for idx, deal in enumerate(chunk, start=start + 1):
            lines.append(f"{idx}. {_format_deal_headline(deal)}")
            lines.append(f"   {_format_deal_meta_line(deal, now=current)}")
        messages.append("\n".join(lines))

    return messages


def format_deal_for_dedup(label: str, deal: Mapping[str, Any], *, include_meta: bool = False) -> str:
    """Stage 2/3 중복 대조 프롬프트용 단일 딜 요약 라인."""
    price = format_price(deal.get("effective_price_krw")) or "가격미상"
    name = deal.get("brand_product") or deal.get("title")
    platform = deal.get("platform") or "미상"
    meta = (
        f" | 유형: {deal.get('deal_type', '확정할인')} | 좋아요: {deal.get('max_like_count', 0)}"
        if include_meta
        else ""
    )
    return f"{label} {name} | 플랫폼: {platform} | {price}{meta} | 요약: {deal.get('summary_ko', '')}"


def format_deals_for_tool(deals: list[dict[str, Any]], *, include_status: bool = False) -> str:
    """Track 3 챗봇 도구(get_active_deals / search_past_deals) 반환용 구조화 텍스트."""
    if not deals:
        return "조회된 할인 정보가 없습니다."
    current = now_kst()
    lines: list[str] = []
    for d in deals:
        name = d.get("brand_product") or d.get("title") or "할인 정보"
        platform = f"[{d['platform']}] " if d.get("platform") else ""
        deal_type = d.get("deal_type") or "확정할인"
        price = format_price(d.get("effective_price_krw")) or "가격 정보 없음"
        status_tag = f"[{d.get('status')}] " if include_status else ""
        freshness = format_freshness(d.get("posted_at"), d.get("expires_at"), now=current)
        conditions = ", ".join(d.get("conditions") or [])
        action_part = f" | 바로가기URL: {d['action_url']}" if d.get("action_url") else ""
        lines.append(
            f"- {status_tag}{platform}{name} ({deal_type}) | "
            f"체감가: {price} | 조건: {conditions or '없음'} | "
            f"요약: {d.get('summary_ko', '')} | {freshness}{action_part} | 원문URL: {d.get('post_url', '')}"
        )
    return "\n".join(lines)
