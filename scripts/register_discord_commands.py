"""디스코드 슬래시 명령어(/ask, /brief, /help) 최초 1회 등록 스크립트.

Usage:
    # 특정 서버(길드) 즉시 반영 등록 (권장, 1초 내 반영)
    uv run python scripts/register_discord_commands.py \
      --app-id <DISCORD_APP_ID> \
      --bot-token <DISCORD_BOT_TOKEN> \
      --guild-id <DISCORD_GUILD_ID>

    # 글로벌 등록 (전 서버/DM 적용, 반영까지 최대 1시간 소요)
    uv run python scripts/register_discord_commands.py \
      --app-id <DISCORD_APP_ID> \
      --bot-token <DISCORD_BOT_TOKEN>
"""

from __future__ import annotations

import argparse
import os
import sys

import httpx

DISCORD_API_BASE = "https://discord.com/api/v10"

COMMANDS: list[dict[str, object]] = [
    {
        "name": "ask",
        "description": "먹거리 할인 정보에 대해 AI 비서에게 질문합니다",
        "contexts": [0],
        "integration_types": [0],
        "options": [
            {
                "name": "question",
                "description": "질문 내용 (예: 오늘 카페 할인 있어?, 최근 뿌링클 최저가)",
                "type": 3,  # STRING
                "required": True,
            }
        ],
    },
    {
        "name": "brief",
        "description": "만료된 딜을 정리하고 미브리핑 신규 딜을 즉시 브리핑합니다",
        "contexts": [0],
        "integration_types": [0],
    },
    {
        "name": "help",
        "description": "사용 가능한 명령어와 질문 예시를 안내합니다",
        "contexts": [0],
        "integration_types": [0],
    },
]


def main() -> None:
    parser = argparse.ArgumentParser(description="Discord 슬래시 명령어(/ask, /brief, /help) 등록")
    parser.add_argument("--app-id", default=os.getenv("DISCORD_APP_ID", ""), help="Discord Application ID")
    parser.add_argument(
        "--bot-token",
        default=os.getenv("DISCORD_BOT_TOKEN", ""),
        help="Discord Bot Token (등록 1회용)",
    )
    parser.add_argument(
        "--guild-id",
        default=os.getenv("DISCORD_GUILD_ID", ""),
        help="특정 서버(Guild) ID (즉시 반영)",
    )
    args = parser.parse_args()

    app_id = args.app_id.strip()
    bot_token = args.bot_token.strip()
    guild_id = args.guild_id.strip()

    if not app_id or not bot_token:
        print(
            "오류: --app-id 와 --bot-token (또는 환경변수 DISCORD_APP_ID / DISCORD_BOT_TOKEN)을 지정하세요.",
            file=sys.stderr,
        )
        sys.exit(1)

    if guild_id:
        url = f"{DISCORD_API_BASE}/applications/{app_id}/guilds/{guild_id}/commands"
        scope = f"guild={guild_id} (즉시 반영)"
    else:
        url = f"{DISCORD_API_BASE}/applications/{app_id}/commands"
        scope = "global (반영까지 최대 1시간 소요)"

    resp = httpx.put(
        url,
        headers={"Authorization": f"Bot {bot_token}"},
        json=COMMANDS,
        timeout=15.0,
    )
    if resp.status_code >= 400:
        print(f"등록 실패 ({resp.status_code}): {resp.text}", file=sys.stderr)
        sys.exit(1)

    registered = [item["name"] for item in resp.json()]
    print(f"등록 완료 [{scope}]: {', '.join('/' + name for name in registered)}")


if __name__ == "__main__":
    main()
