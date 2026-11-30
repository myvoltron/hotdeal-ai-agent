"""filter_rules 테이블 반자동 학습 루프 및 로컬 관리 CLI.

Gemini가 is_deal=False로 판정한 최근 비먹거리 글 제목들을 주기적으로 분석해
안전한 차단 키워드 후보를 filter_rules(status='PENDING')에 제안합니다.
실제 deals 테이블의 먹거리 딜과 충돌하는 후보는 오탐 방지를 위해 자동 제외합니다.

Usage:
    uv run python -m backend.services.filter_learner --suggest --days 7
    uv run python -m backend.services.filter_learner --list [--type BLOCK_TITLE|BLOCK_AUTHOR] [--status PENDING]
    uv run python -m backend.services.filter_learner --approve "삼성증권"
    uv run python -m backend.services.filter_learner --type BLOCK_AUTHOR --source dc_chicken --approve "ㅇㅇ-223.39"
    uv run python -m backend.services.filter_learner --reject "신한"
    uv run python -m backend.services.filter_learner --disable "클릭 적립"
"""

from __future__ import annotations

import argparse
import logging
from collections.abc import Sequence
from datetime import timedelta
from typing import Any

from backend.db import HotdealRepository, create_repository
from backend.services.gemini_client import GeminiClient
from shared.config import Settings, configure_logging, get_settings, now_kst
from shared.schemas import FilterRuleSuggestionBatch, FilterRuleSuggestionItem

logger = logging.getLogger(__name__)

# 절대 차단 키워드로 제안/승인되어서는 안 되는 포괄어 안전장치
FORBIDDEN_BROAD_KEYWORDS: frozenset[str] = frozenset(
    {
        "할인",
        "쿠폰",
        "특가",
        "핫딜",
        "이벤트",
        "선착순",
        "적립",
        "페이",
        "네이버페이",
        "카카오페이",
        "토스",
        "페이코",
        "치킨",
        "피자",
        "커피",
        "카페",
        "배민",
        "요기요",
        "편의점",
        "cu",
        "gs25",
        "추천",
        "후기",
        "당첨",
        "무료",
        "공유",
    }
)

LEARNER_SYSTEM_PROMPT = """너는 먹거리 할인 정보 수집기의 1차 차단 규칙을 최적화하는 데이터 분석가야.
아래에 주어지는 제목들은 1차 필터를 통과해 LLM 비용을 썼지만 최종적으로 '비먹거리/비할인(is_deal=False)'으로
판정된 게시글 제목들이야.

이 제목들 중에서 반복적으로 등장하는 '100% 확실한 비먹거리 노이즈 패턴'만 골라 BLOCK_TITLE 후보를 제안해.

엄격한 안전 규칙:
1. 반드시 2건 이상 반복 등장한 확실한 비먹거리 주제만 제안해
   (예: 'OX 퀴즈', '삼성증권', '알뜰폰', '따릉이', '클릭 적립').
2. 먹거리 딜에도 쓰일 수 있는 포괄 단어(예: '쿠폰', '할인', '이벤트', '적립', '네이버페이', '카카오페이',
   '토스', '신한', '국민', '당첨', '후기', '추천', '무료')는 절대 제안하지 마.
3. 키워드는 2~20자 사이의 구체적 구문으로 작성해 (예: '신한' 대신 '신한 SOL OX 퀴즈').
4. 이미 등록/거절된 키워드 목록에 있는 것은 중복 제안하지 마.
5. 안전한 후보가 없으면 빈 리스트(suggestions=[])를 반환해.
"""


class FilterRuleLearner:
    """비먹거리 LLM 탈락 이력 분석 -> 오탐 안전 검증 -> PENDING 후보 등록 서비스."""

    def __init__(
        self,
        repo: HotdealRepository,
        settings: Settings | None = None,
        genai_client: Any | None = None,
    ):
        self.repo = repo
        self.settings = settings or get_settings()
        self.gemini = GeminiClient(settings=self.settings, client=genai_client)

    def _is_safe_keyword(self, keyword: str, real_deal_texts: list[str]) -> tuple[bool, str | None]:
        """오탐 방지 안전장치: 너무 짧거나 포괄적이거나 실제 먹거리 딜과 충돌하면 차단합니다."""
        kw = keyword.strip()
        kw_lower = kw.lower()
        if len(kw) < 2 or len(kw) > 25:
            return False, "invalid_length"
        if kw_lower in FORBIDDEN_BROAD_KEYWORDS:
            return False, "forbidden_broad_keyword"
        if any(kw_lower in deal_text for deal_text in real_deal_texts):
            return False, "collides_with_real_deal"
        return True, None

    def _filter_and_save_suggestions(
        self,
        suggestions: Sequence[FilterRuleSuggestionItem],
        *,
        min_matched_count: int,
    ) -> tuple[list[str], list[dict[str, str]]]:
        real_deal_texts = self.repo.list_all_deal_texts(limit=1000)
        saved_pending: list[str] = []
        discarded_unsafe: list[dict[str, str]] = []

        for item in suggestions:
            kw = item.keyword.strip()
            if item.matched_count < min_matched_count:
                continue
            is_safe, reject_reason = self._is_safe_keyword(kw, real_deal_texts)
            if not is_safe:
                logger.info("Discarded unsafe AI rule suggestion '%s' (%s)", kw, reject_reason)
                discarded_unsafe.append({"keyword": kw, "reason": str(reject_reason)})
                continue
            if self.repo.suggest_filter_rule(
                keyword=kw,
                reason=item.reason,
                sample_titles=item.sample_titles[:5],
                suggested_hits=item.matched_count,
            ):
                saved_pending.append(kw)
                logger.info("Saved PENDING filter rule suggestion: '%s' (hits=%d)", kw, item.matched_count)

        return saved_pending, discarded_unsafe

    def run_suggestion_cycle(
        self,
        days: int = 7,
        min_posts: int = 3,
        min_matched_count: int = 2,
    ) -> dict[str, Any]:
        """최근 N일간 LLM 비먹거리 탈락 글을 분석해 안전한 차단 후보를 PENDING으로 저장합니다."""
        since_iso = (now_kst() - timedelta(days=days)).isoformat(timespec="seconds")
        rejected_posts = self.repo.list_llm_rejected_posts(since_iso=since_iso, limit=300)

        if len(rejected_posts) < min_posts:
            logger.info(
                "Not enough LLM-rejected posts for suggestion cycle (%d < %d).",
                len(rejected_posts),
                min_posts,
            )
            return {
                "analyzed_posts": len(rejected_posts),
                "proposed": 0,
                "saved_pending": [],
                "discarded_unsafe": [],
            }

        existing_rules = self.repo.list_filter_rules(rule_type="BLOCK_TITLE")
        existing_summary = ", ".join(f"{r['keyword']}({r['status']})" for r in existing_rules) or "(없음)"
        titles_block = "\n".join(f"- {p.get('title', '')}" for p in rejected_posts[:200])
        prompt = (
            f"이미 등록/거절된 규칙 목록: {existing_summary}\n\n"
            f"최근 {days}일간 LLM에서 비먹거리로 탈락한 제목 목록 ({len(rejected_posts)}건):\n"
            f"{titles_block}"
        )

        batch = self.gemini.generate_structured(
            contents=prompt,
            system_instruction=LEARNER_SYSTEM_PROMPT,
            response_schema=FilterRuleSuggestionBatch,
            log_tag="filter_learner",
        )
        saved_pending, discarded_unsafe = self._filter_and_save_suggestions(
            batch.suggestions,
            min_matched_count=min_matched_count,
        )
        return {
            "analyzed_posts": len(rejected_posts),
            "proposed": len(batch.suggestions),
            "saved_pending": saved_pending,
            "discarded_unsafe": discarded_unsafe,
        }


def _resolve_rule_key(raw_key: str, rule_type: str, source: str | None) -> str:
    """BLOCK_AUTHOR 규칙 키를 `{source}#{author_id}` 형태로 정규화합니다."""
    cleaned = raw_key.strip()
    if rule_type != "BLOCK_AUTHOR" or "#" in cleaned:
        return cleaned
    if source and source.strip():
        return f"{source.strip()}#{cleaned}"
    raise ValueError("BLOCK_AUTHOR 규칙은 --source <source_id> 또는 'source#author_id' 형식이 필요합니다.")


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="filter_rules 반자동 학습 및 규칙 관리 CLI")
    parser.add_argument("--type", dest="rule_type", choices=["BLOCK_TITLE", "BLOCK_AUTHOR"], default="BLOCK_TITLE")
    parser.add_argument(
        "--source", type=str, default=None, help="BLOCK_AUTHOR 대상 소스 ID (예: dc_chicken, naver_cafe)"
    )
    parser.add_argument("--reason", type=str, default="", help="차단 사유 메모")
    parser.add_argument("--suggest", action="store_true", help="최근 비먹거리 탈락 글 분석 -> PENDING 후보 제안")
    parser.add_argument("--days", type=int, default=7, help="--suggest 분석 기간(일, 기본 7)")
    parser.add_argument("--list", action="store_true", help="현재 filter_rules 목록 출력")
    parser.add_argument("--status", choices=["ACTIVE", "PENDING", "REJECTED", "DISABLED"], default=None)
    parser.add_argument(
        "--approve", type=str, default=None, help="키워드 또는 작성자 ID를 ACTIVE 차단 규칙으로 승인/등록"
    )
    parser.add_argument("--reject", type=str, default=None, help="규칙을 REJECTED로 거절 (재제안 방지)")
    parser.add_argument("--disable", type=str, default=None, help="ACTIVE 규칙 일시 비활성화")
    return parser


def _run_status_update(repo: HotdealRepository, args: argparse.Namespace) -> bool:
    transitions = (
        (args.approve, "ACTIVE", args.reason, "APPROVED [{rule_type}] -> ACTIVE: '{key}' (ok={ok})"),
        (args.reject, "REJECTED", args.reason, "REJECTED [{rule_type}]: '{key}' (ok={ok})"),
        (args.disable, "DISABLED", "", "DISABLED [{rule_type}]: '{key}' (ok={ok})"),
    )
    for raw_key, target_status, reason, message_tmpl in transitions:
        if not raw_key:
            continue
        key = _resolve_rule_key(raw_key, args.rule_type, args.source)
        ok = repo.set_filter_rule_status(key, target_status, rule_type=args.rule_type, reason=reason)
        print(message_tmpl.format(rule_type=args.rule_type, key=key, ok=ok))
        return True
    return False


def _print_rules(repo: HotdealRepository, args: argparse.Namespace) -> None:
    rules = repo.list_filter_rules(rule_type=args.rule_type, status=args.status)
    if args.rule_type == "BLOCK_AUTHOR" and args.source:
        prefix = f"{args.source.strip()}#"
        rules = [r for r in rules if str(r.get("keyword", "")).startswith(prefix)]
    if not rules:
        print("등록된 규칙이 없습니다.")
        return
    for r in sorted(rules, key=lambda x: (x.get("status", ""), x.get("keyword", ""))):
        samples = ", ".join(r.get("sample_titles") or [])
        sample_part = f" | 예시: {samples}" if samples else ""
        print(
            f"[{r['status']}] {r['keyword']} (source={r.get('source')}, "
            f"hits={r.get('hit_count', 0)}, reason={r.get('reason', '')}){sample_part}"
        )


def main() -> None:
    args = _build_arg_parser().parse_args()
    configure_logging()
    cfg = get_settings()
    repo = create_repository(cfg, init_db=True, seed_defaults=True)

    if _run_status_update(repo, args):
        return
    if args.suggest:
        result = FilterRuleLearner(repo=repo, settings=cfg).run_suggestion_cycle(days=args.days)
        print(
            f"분석 완료: 대상 {result['analyzed_posts']}건 | AI 제안 {result['proposed']}건 | "
            f"PENDING 저장 {len(result['saved_pending'])}건 {result['saved_pending']} | "
            f"안전장치 제외 {len(result['discarded_unsafe'])}건"
        )
        return
    _print_rules(repo, args)


if __name__ == "__main__":
    main()
