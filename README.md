# hotdeal-ai-agent

먹거리 특화 할인 정보 어그리게이터 (**AWS Serverless + Local Edge Collector**).  
디시인사이드·네이버 카페를 주기 수집하고 **Lambda + S3/SQS + DynamoDB + `NVIDIA Build (1순위) / gemini-2.5-flash-lite (폴백)` + EventBridge + Discord Webhook / Interactions**로 정제·브리핑·슬래시 명령어 Q&A를 처리합니다.

## 아키텍처 요약

* **수집기 (`collector/` + `CollectorFunction`):** EventBridge(매일 06:00~23:30 KST 30분 주기, 00:00~06:00 야간 중단)로 AWS Lambda에서 디시인사이드·네이버 카페를 병렬 수집하거나, 로컬 CLI(`scripts.sync_deals`)로 `GET /sources` → `POST /posts/status` → `POST /ingest` 하이브리드 실행 지원
* **AWS 서버리스 백엔드 (`template.yaml`, `backend/handlers/`)**:
  * **Collector Lambda (EventBridge Scheduler, 06:00~23:30 KST 30분 주기):** 전용 Layer(`curl-cffi`, `lxml`, `pillow`, `bs4`)로 활성 소스를 병렬 수집해 S3+SQS에 직접 적재하고 반응지표·체크포인트 갱신 (`CollectorSourceFilter`로 특정 소스만 실행 가능)
  * **Ingest Lambda (`GET /sources`, `POST /posts/status`, `POST /posts/metrics`, `POST /sources/checkpoint`, `POST /ingest`):** `X-API-Key` 검증 후 배치 JSON을 S3(1일 만료)에 저장하고 SQS에 키 전달 (API Gateway Throttling 적용)
  * **Worker Lambda (SQS 트리거):**
    * **순수 블랙리스트 1차 필터 (0원):** ① `filter_rules` 차단 규칙(`BLOCK_AUTHOR`·`BLOCK_TITLE` 공백 무시 매칭) → ② 초단문 뻘글 (`[종료]` 등은 2차 정제에서 `EXPIRED` 판정)
    * **2차 멀티모달 정제 (`NVIDIA_MODEL` 1순위 + `GEMINI_MODEL` 자동 폴백):** 1:1 대표 딜 추출, 배치/DB 중복 병합, 기존 글 반응지표 0원 갱신 (`410`/`404` 10분 · 연속 3회 오류 3분 서킷브레이커)
    * 미브리핑 `ACTIVE` 딜 **5건 이상** 도달 시 즉시 디스코드 Webhook 브리핑
  * **Briefing Lambda (EventBridge Scheduler):** 매일 **09:00 / 12:00 / 17:00 KST** 만료 정리 + 정기 디스코드 Webhook 브리핑(신규 0건 생략)
  * **Discord Webhook Lambda (`POST /discord/interactions`, 접수 전용):** `SSM_PARAM_PREFIX: ""` 최소 권한으로 Ed25519 서명(±5분 타임스탬프)·허용 서버(`ALLOWED_DISCORD_GUILD_IDS`, Fail-Closed) 검증 후 `/help` 즉시 응답, `/ask`·`/brief`는 `DiscordWorkerFunction` 비동기 위임 후 즉시 Deferred(`type=5`) 반환
  * **Discord Worker Lambda (내부 비동기 전용):** `/ask`(LLM `deal_id` 선별 + 코드 카드/링크 렌더링, NVIDIA 1순위 + Gemini 폴백) · `/brief` 실행 후 Follow-up API로 응답 갱신
* **영구 DB (Amazon DynamoDB On-Demand — 4개 테이블):** `posts`, `deals`(+ `StatusExpiresIndex`), `crawl_sources`, `filter_rules`
* **시크릿 (SSM Parameter Store `SecureString`):** `/hotdeal/{google-api-key,nvidia-api-key,discord-webhook-url,ingest-api-key}` (`nvidia-api-key`는 선택 사항이며 미등록 시 자동 Gemini 직행, `discord-webhook-url`은 쉼표로 여러 서버·채널 Webhook URL 동시 지정 가능)
* **모델 설정 (SAM Parameters / GitHub Variables):** `NVIDIA_MODEL` (`off` 설정 시 NVIDIA 비활성화 → Gemini 직행), `GEMINI_MODEL`

## 개발 환경 및 AWS 배포

### 1. 의존성 설치 (Python 3.13)
```bash
cp .env.example .env
uv sync
```

### 2. AWS SAM 빌드 및 배포
`make sam-build`는 `uv.lock`에서 백엔드 Layer(`deploy/aws/layer/`)와 수집기 전용 Layer(`deploy/aws/collector-layer/`)용 `requirements.txt`를 자동 추출한 뒤 `backend/`·`collector/`·`shared/`를 스테이징해 ARM64 컨테이너로 빌드합니다.
```bash
# SSM Parameter Store에 시크릿 등록 (nvidia-api-key 미등록 시 자동으로 Gemini만 사용)
aws ssm put-parameter --name /hotdeal/discord-webhook-url --type SecureString \
  --value "https://discord.com/api/webhooks/..." --overwrite
aws ssm put-parameter --name /hotdeal/nvidia-api-key --type SecureString \
  --value "nvapi-..." --overwrite

make sam-build
sam deploy --guided   # DiscordPublicKey, AllowedDiscordGuildIds, NvidiaModel 입력 (이후에는 GitHub Actions 배포)

# Collector Lambda 수동 1회 테스트 (디시/네이버 AWS IP 통과 여부 확인)
aws lambda invoke --function-name <Outputs의 CollectorFunctionName> \
  --cli-binary-format raw-in-base64-out \
  --payload '{"limit": 3, "dry_run": true}' /dev/stdout
```

### 3. 초기 시드 및 디스코드 Interactions / 슬래시 명령어 설정 (최초 1회)
```bash
# crawl_sources 기본 시드
uv run python -c "from backend.db import create_repository; create_repository(init_db=False, seed_defaults=True)"

# 슬래시 명령어(/ask, /brief, /help) 등록 (개인 서버 guild-id 지정 시 즉시 반영)
uv run python scripts/register_discord_commands.py \
  --app-id <DISCORD_APP_ID> \
  --bot-token <DISCORD_BOT_TOKEN> \
  --guild-id <DISCORD_GUILD_ID>
```
그다음 Discord Developer Portal → 앱 선택 → **General Information → Interactions Endpoint URL**에 SAM Outputs의 `DiscordInteractionsUrl`을 입력하고 저장합니다. (런타임 Lambda에는 Bot Token이 필요하지 않습니다.)

## 로컬 운영 CLI

### 1. Edge 수집기 실행
`.env`에 `INGEST_API_URL`, `INGEST_API_KEY` 설정 후 실행합니다.
```bash
uv run python -m scripts.sync_deals

# 부분 테스트
uv run python -m scripts.sync_deals --source naver --pages 1 --limit 5 --dry-run
uv run python -m scripts.sync_deals --source dc --pages 1 --limit 5
```

### 2. `filter_rules` 동적 차단 규칙 관리 CLI
로컬 AWS 프로필로 운영 DynamoDB의 `filter_rules`를 직접 조회·등록·비활성화합니다.
```bash
uv run python -m scripts.filter_rules --list --status ACTIVE
uv run python -m scripts.filter_rules --add "키워드" --reason "비먹거리"
uv run python -m scripts.filter_rules --disable "키워드"

# 커뮤니티별 작성자 차단 (BLOCK_AUTHOR — `{source}#{author_id}` 격리 저장)
uv run python -m scripts.filter_rules --type BLOCK_AUTHOR --source dc_chicken --add "고닉uid" --reason "뻘글 도배"
uv run python -m scripts.filter_rules --type BLOCK_AUTHOR --list
uv run python -m scripts.filter_rules --type BLOCK_AUTHOR --source dc_chicken --disable "고닉uid"
```

## 테스트 실행 (`moto` 오프라인)
```bash
uv run ruff check . && uv run pytest -v
```
