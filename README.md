# Hotdeal AI Agent

커뮤니티 게시판을 주기적으로 크롤링해 **할인 소식**을 디스코드로 알려주는 봇입니다. 새 할인은 채널 브리핑으로 받아보고, 궁금한 메뉴는 `/ask`로 현재 행사와 과거 가격을 찾아볼 수 있습니다.

[디스코드 사용법](#디스코드-사용법) · [로컬 테스트](#로컬-테스트) · [동작 원리](#동작-원리) · [AWS 배포](#aws-배포) · [운영 도구](#운영-도구)

## 디스코드 사용법

“오늘 쓸 수 있는 카페 할인 있어?”처럼 `/ask`에 질문하면, 수집한 할인 중 조건에 맞는 항목을 골라 마감 시각과 원문 링크를 함께 보여줍니다.

<img src="docs/images/ask.jpg" width="680" alt="카페 할인 질문에 스타벅스 아메리카노 1+1, 메가커피 적립 등 7건의 마감 시각과 링크를 보여주는 디스코드 응답">

| 명령어 | 사용 예시 |
| --- | --- |
| `/ask` | “최근에 뿌링클 얼마까지 떨어졌어?”라고 물어 저장된 과거 할인 이력을 확인합니다. |
| `/brief` | 아직 알리지 않은 유효 할인을 지금 채널에 보내고, 처리 건수를 확인합니다. |
| `/help` | 디스코드 안에서 명령어와 질문 예시를 확인합니다. |

자동 브리핑은 매일 09:00 · 12:00 · 17:00(한국 시간)에 새 할인이 있을 때 발송합니다. 다음 정기 브리핑 전에 아직 알리지 않은 유효 할인이 **5건 이상** 쌓이면 먼저 보냅니다.

<details>
<summary>채널 브리핑 예시 보기 · 새 할인 7건</summary>

<img src="docs/images/briefing.jpg" width="680" alt="치킨·핫도그·피자 할인 7건을 가격, 마감 시각, 원문 링크와 함께 모은 디스코드 채널 브리핑">

</details>

## 로컬 테스트

Python 3.13과 [uv](https://docs.astral.sh/uv/)를 준비한 뒤 저장소 루트에서 실행합니다. 테스트는 AWS, 디스코드, LLM 응답을 로컬에서 모의하므로 API 키 없이 실행할 수 있습니다.

```bash
uv sync --frozen
uv run ruff check .
uv run pytest -q
```

## 동작 원리

```mermaid
flowchart TD
    C["커뮤니티 수집기"] --> S["S3에 원문 저장 · SQS에 위치 전달"]
    S --> W["Worker Lambda · 필터링 및 추출"]
    W --> P[("DynamoDB · PENDING")]
    P --> M["Dedup Lambda · URL·임베딩 기반 중복 통합"]
    M --> D[("DynamoDB · ACTIVE")]
    D --> B["Briefing Lambda · 정기(09/12/17시) 및 임계치(5건+) 브리핑"]
    D --> Q["질문에 맞는 할인 검색"]
    B --> H["디스코드 채널 Webhook"]
    Q --> A["디스코드 /ask 응답"]
```

- **수집** — 매일 06:00부터 23:30까지 30분 간격(`:00`, `:30`)으로 게시판을 확인합니다. 마지막 수집 시점과 기존 글 ID를 기준으로 새 글의 상세 내용을 가져오고, 이미 수집한 글은 목록에서 추천·조회·댓글 수를 갱신합니다.
- **정제(추출 계층)** — 규칙 필터(차단 작성자·제목 키워드·짧은 잡담) → Decisions 게이트(`gemini-decision-2`)로 명백한 비대상·개인 잡담 글을 먼저 걸러냅니다. 통과한 글만 멀티모달 LLM(`gemini-3.5-flash-lite`)이 글과 이미지에서 할인 정보를 추출해 유효한 딜은 `PENDING`, 이미 만료된 딜은 `EXPIRED`로 저장합니다.
- **중복 통합(독립 계층)** — 매일 06:05부터 23:35까지 30분 간격(`:05`, `:35`)으로 `PENDING` 딜을 단독 실행으로 통합합니다. 정규화 URL 1차 병합 후 10건 소청크를 순차 누적 처리하며, `최근 6시간 ACTIVE ∪ 건별 임베딩 Top-K(gemini-embedding-2, float16 바이너리)`와 LLM 대조해 기존 딜에 병합하거나 `ACTIVE`로 승격합니다.
- **브리핑·질의응답** — `BriefingFunction`은 정기 슬롯(09/12/17시)과 임계치 체크(`:08`, `:38`)에서 미브리핑 `ACTIVE` 딜만 발송합니다. `/ask`에서 LLM은 저장된 후보 중 질문에 맞는 `deal_id`를 고르고, 봇은 레코드에서 마감 시각과 링크를 읽어 답변을 구성합니다.

<details>
<summary>AWS Lambda 7개의 역할과 소스 코드</summary>

| 함수 | 호출 경로와 역할 |
| --- | --- |
| `CollectorFunction` | EventBridge 일정에 따라 활성 게시판을 수집하고 체크포인트를 갱신합니다. |
| `IngestFunction` | 로컬 수집기가 HTTP API와 `X-API-Key`로 접근해 원문을 같은 S3·SQS 경로로 보냅니다. |
| `WorkerFunction` | SQS 메시지를 받아 3단계(규칙 필터 → Decisions 게이트 → 멀티모달 추출)로 정제해 `PENDING`/`EXPIRED` 상태로 저장합니다. |
| `DedupFunction` | EventBridge 일정(`:05`, `:35`)에 따라 `PENDING` 딜을 URL·임베딩·LLM으로 통합해 `ACTIVE`로 승격합니다. |
| `BriefingFunction` | 정기(09/12/17시) 및 임계치(`:08`, `:38`) 일정으로 만료 정리 후 미발송 `ACTIVE` 딜을 채널로 보냅니다. |
| `DiscordWebhookFunction` | 요청 서명과 허용 서버를 확인한 뒤 `/help`에 응답하고, `/ask`와 `/brief`는 비동기로 위임합니다. |
| `DiscordWorkerFunction` | 위임받은 명령을 처리하고 결과로 디스코드 응답을 갱신합니다. |

[수집기](collector/) · [Lambda 진입점](backend/handlers/) · [정제·중복통합·브리핑·질의응답](backend/services/) · [DB](backend/db/) · [공유 설정과 스키마](shared/) · [SAM 템플릿](template.yaml)

</details>

## AWS 배포

로컬에서 배포하려면 AWS 자격 증명, AWS CLI, AWS SAM CLI, Docker가 필요합니다. 디스코드에서는 알림을 받을 **채널 Webhook URL**과 슬래시 명령어를 사용할 **Discord Application**을 준비합니다.

### 1. 런타임 키 등록

배포할 AWS 계정의 서울 리전(`ap-northeast-2`)에서 다음 값을 SSM Parameter Store의 `SecureString`으로 등록합니다.

| 파라미터 | 값 |
| --- | --- |
| `/hotdeal/google-api-key` | Gemini API 키 |
| `/hotdeal/discord-webhook-url` | 브리핑을 받을 채널의 Webhook URL. 여러 채널은 쉼표로 구분합니다. |
| `/hotdeal/ingest-api-key` | 로컬 수집기와 수집 API가 공유할 인증 키 |

### 2. SAM 스택 배포

Docker를 실행하고 다음 명령으로 Python 3.13 · arm64용 Lambda와 인프라를 배포합니다.

```bash
make sam-build
sam deploy --guided --region ap-northeast-2
```

배포 안내에서 `DiscordPublicKey`에는 앱의 Public Key를, `AllowedDiscordGuildIds`에는 명령어를 허용할 서버 ID를 입력합니다. 서버가 여러 개면 쉼표로 구분합니다. 목록이 비어 있으면 모든 서버의 명령 요청이 거절됩니다.

<details>
<summary>GitHub Actions로 자동 배포하기</summary>

저장소의 **Settings → Secrets and variables → Actions**에서 다음 항목을 설정합니다.

| 구분 | 이름 | 용도 |
| --- | --- | --- |
| Secret | `AWS_DEPLOY_ROLE_ARN` | GitHub OIDC로 맡을 배포용 IAM 역할 |
| Secret | `DISCORD_PUBLIC_KEY`, `ALLOWED_DISCORD_GUILD_IDS` | 디스코드 서명 검증 키와 허용 서버 목록 |
| Variable | `GEMINI_MODEL` | 기본값은 `gemini-3.5-flash-lite`입니다. |
| Variable | `GEMINI_DECISION_MODEL` | 기본값은 `gemini-decision-2`입니다. |
| Variable | `GEMINI_EMBEDDING_MODEL` | 기본값은 `gemini-embedding-2`입니다. |
| Variable | `COLLECTOR_SCHEDULE` | 기본값은 `cron(0,30 6-23 * * ? *)`입니다. |
| Variable | `DEDUP_SCHEDULE` | 기본값은 `cron(5,35 6-23 * * ? *)`입니다. |

`main` 대상 PR에서 린트와 테스트를 실행합니다. 문서·설정 파일(`*.md`, `docs/`, `.env.example` 등)만 바뀌면 워크플로를 생략하고, `main`에 배포 대상 파일이 변경되거나 워크플로를 수동 실행할 때만 테스트 통과 후 배포합니다. [배포 워크플로](.github/workflows/deploy.yml)

</details>

### 3. 수집 소스와 디스코드 연결

배포에 사용한 AWS 계정의 자격 증명으로 기본 수집 소스를 한 번 등록합니다.

```bash
uv run python -c "from backend.db import create_repository; create_repository(init_db=False, seed_defaults=True)"
```

1. Discord Developer Portal의 **General Information → Interactions Endpoint URL**에 SAM 출력의 `DiscordInteractionsUrl`을 저장합니다.
2. 사용할 서버에 앱을 설치하고, 로컬 셸에 `DISCORD_APP_ID`와 `DISCORD_BOT_TOKEN`을 설정한 뒤 아래 명령을 실행합니다. Bot Token은 명령어 등록에만 사용합니다.
3. 허용한 서버에서 `/help`를 입력해 연결을 확인합니다.

```bash
uv run python scripts/register_discord_commands.py
```

특정 서버에만 명령어를 등록하려면 위 명령에 `--guild-id "서버_ID"`를 추가합니다.

## 운영 도구

<details>
<summary>수집을 한 번 점검하거나 로컬에서 실행하기</summary>

SAM 출력의 `CollectorFunctionName`으로 아래 함수 이름을 바꾸면, AWS에서 소스별 최대 3건의 새 글을 상세 수집해 결과를 확인할 수 있습니다. `dry_run`은 결과 저장과 체크포인트 갱신을 생략합니다.

```bash
aws lambda invoke --region ap-northeast-2 --function-name "수집_함수_이름" \
  --cli-binary-format raw-in-base64-out \
  --payload '{"limit": 3, "dry_run": true}' /dev/stdout
```

로컬 수집기를 사용하려면 `.env.example`을 `.env`로 복사하고 `INGEST_API_URL`에 SAM 출력의 `IngestUrl`, `INGEST_API_KEY`에 SSM에 등록한 인증 키를 입력합니다.

```bash
# 활성 수집 소스마다 목록 한 페이지에서 새 글 최대 5건 점검
uv run python -m scripts.sync_deals --max-pages 1 --limit 5 --dry-run

# 활성 소스를 수집해 AWS로 전송
uv run python -m scripts.sync_deals
```

</details>

<details>
<summary>제목 키워드와 작성자 차단 규칙 관리하기</summary>

로컬 AWS 자격 증명으로 DynamoDB의 `filter_rules`를 수정합니다. 제목 키워드는 공백을 무시하고 부분 일치로 검사하며, 작성자 규칙은 지정한 수집 소스에만 적용합니다.

```bash
uv run python -m scripts.filter_rules --list --status ACTIVE
uv run python -m scripts.filter_rules --add "키워드" --reason "비먹거리 이벤트"
uv run python -m scripts.filter_rules --disable "키워드"

# "수집_소스_ID"를 crawl_sources 테이블의 source_id로 바꿔 실행
uv run python -m scripts.filter_rules --type BLOCK_AUTHOR --source "수집_소스_ID" --add "작성자ID" --reason "반복 도배"
uv run python -m scripts.filter_rules --type BLOCK_AUTHOR --list
uv run python -m scripts.filter_rules --type BLOCK_AUTHOR --source "수집_소스_ID" --disable "작성자ID"
```

</details>

## 수집 데이터 이용 안내

개인 학습 및 비상업적 할인 정보 요약을 위한 프로젝트입니다. 수집 전에 각 사이트의 이용약관과 `robots.txt`를 확인하고, 요청 간격과 동시 요청 수를 조절해 대상 서버의 부담을 줄여 주세요. 게시글과 이미지의 저작권은 원작성자에게 있습니다. 원문을 무단으로 복제·재배포하거나 상업적으로 이용하지 마세요.
