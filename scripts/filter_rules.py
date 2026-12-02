"""DynamoDB filter_rules 동적 차단 규칙(BLOCK_TITLE · BLOCK_AUTHOR) 로컬 관리 CLI.

Usage:
    uv run python -m scripts.filter_rules --list [--type BLOCK_TITLE|BLOCK_AUTHOR] [--status ACTIVE|DISABLED]
    uv run python -m scripts.filter_rules --add "삼성증권" --reason "금융 비먹거리"
    uv run python -m scripts.filter_rules --disable "클릭 적립"
    uv run python -m scripts.filter_rules --type BLOCK_AUTHOR --source dc_chicken --add "ㅇㅇ-223.39" --reason "도배"
"""

from __future__ import annotations

import argparse

from backend.db import HotdealRepository, create_repository
from shared.config import configure_logging, get_settings


def _resolve_rule_key(raw_key: str, rule_type: str, source: str | None) -> str:
    """BLOCK_AUTHOR 규칙 키를 `{source}#{author_id}` 형태로 정규화합니다."""
    cleaned = raw_key.strip()
    if rule_type != "BLOCK_AUTHOR" or "#" in cleaned:
        return cleaned
    if source and source.strip():
        return f"{source.strip()}#{cleaned}"
    raise ValueError("BLOCK_AUTHOR 규칙은 --source <source_id> 또는 'source#author_id' 형식이 필요합니다.")


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="filter_rules 동적 차단 규칙 관리 CLI")
    parser.add_argument("--type", dest="rule_type", choices=["BLOCK_TITLE", "BLOCK_AUTHOR"], default="BLOCK_TITLE")
    parser.add_argument(
        "--source", type=str, default=None, help="BLOCK_AUTHOR 대상 소스 ID (예: dc_chicken, naver_cafe)"
    )
    parser.add_argument("--reason", type=str, default="", help="차단 사유 메모")
    parser.add_argument("--list", action="store_true", help="현재 filter_rules 목록 출력 (기본 동작)")
    parser.add_argument("--status", choices=["ACTIVE", "DISABLED"], default=None)
    parser.add_argument(
        "--add", type=str, default=None, help="키워드 또는 작성자 ID를 ACTIVE 차단 규칙으로 등록/활성화"
    )
    parser.add_argument("--disable", type=str, default=None, help="ACTIVE 규칙 일시 비활성화")
    return parser


def _print_rules(repo: HotdealRepository, args: argparse.Namespace) -> None:
    rules = repo.list_filter_rules(rule_type=args.rule_type, status=args.status)
    if args.rule_type == "BLOCK_AUTHOR" and args.source:
        prefix = f"{args.source.strip()}#"
        rules = [r for r in rules if str(r.get("keyword", "")).startswith(prefix)]
    if not rules:
        print("등록된 규칙이 없습니다.")
        return
    for r in sorted(rules, key=lambda x: (x.get("status", ""), x.get("keyword", ""))):
        print(
            f"[{r['status']}] {r['keyword']} "
            f"(source={r.get('source')}, hits={r.get('hit_count', 0)}, reason={r.get('reason', '')})"
        )


def main() -> None:
    args = _build_arg_parser().parse_args()
    configure_logging()
    repo = create_repository(get_settings(), init_db=True, seed_defaults=False)

    if args.add:
        key = _resolve_rule_key(args.add, args.rule_type, args.source)
        ok = repo.set_filter_rule_status(key, "ACTIVE", rule_type=args.rule_type, reason=args.reason)
        print(f"ADDED [{args.rule_type}] -> ACTIVE: '{key}' (ok={ok})")
        return
    if args.disable:
        key = _resolve_rule_key(args.disable, args.rule_type, args.source)
        ok = repo.set_filter_rule_status(key, "DISABLED", rule_type=args.rule_type, reason=args.reason)
        print(f"DISABLED [{args.rule_type}]: '{key}' (ok={ok})")
        return

    _print_rules(repo, args)


if __name__ == "__main__":
    main()
