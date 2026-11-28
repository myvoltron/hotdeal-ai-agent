# hotdeal-ai-agent

먹거리 특화 할인 정보 어그리게이터 (**Local-First Hybrid Serverless** 아키텍처).  
로컬에서 **Docker DynamoDB Local + FastAPI + `gemini-2.5-flash-lite` 멀티모달 정제 + 텔레그램 봇(브리핑·Q&A)**으로 실행되며, 핵심 로직과 DynamoDB 코드를 수정 없이 AWS 서버리스로 이전할 수 있도록 설계되었습니다.

## 아키텍처 요약

* **로컬 Edge 수집기 (`collector/`)**: 백엔드 `GET /sources`에서 활성 수집 소스를 읽어 디시인사이드 + 네이버 카페(정가거부) 최신글·반응지표·초기/최신 댓글·리사이즈 이미지를 병렬 수집해 `POST /ingest`로 전송
* **백엔드 정제 서버 (`backend/api_server.py`)**:
  * **순수 블랙리스트 1차 필터 (0원):** ① 종료 말머리 → ② `filter_rules` DB 차단 규칙(`BLOCK_AUTHOR`·`BLOCK_TITLE`) → ③ 초단문 뻘글(본문 15자 미만 + 숫자·핵심혜택어·외부링크 없음, 이미지 유무 무관)
  * **2차 멀티모달 정제 (`gemini-2.5-flash-lite`, `thinking_budget=0`):** 1:1 대표 딜 추출, N:1 중복 병합, 기존 글 반응지표 0원 갱신
* **영구 DB (`docker-compose.yml` — 4개 테이블)**: `posts`(원본·판정 이력), `deals`(순수 정제 핫딜 + `StatusExpiresIndex`), `crawl_sources`(수집 소스 설정), `filter_rules`(동적 제목/작성자 차단 규칙·반자동 학습)
* **브리핑 & Q&A (`backend/bot_runner.py`)**:
  * **브리핑:** 미브리핑 `ACTIVE` 딜 **5건 이상**(방해금지 23:00~08:59 제외) 도달 시 즉시 발송 + **매일 09:00 / 12:00 / 17:00** 정기 발송 (신규 0건 생략)
  * **Q&A:** Gemini Tool Calling(`get_active_deals`, `search_past_deals`) + `/brief`

## 로컬 실행 방법

### 1. 환경변수 설정 및 의존성 설치
```bash
cp .env.example .env
# .env에 GOOGLE_API_KEY 입력 (텔레그램 테스트 시 TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID 추가)
uv sync
```

### 2. Docker DynamoDB Local 실행
```bash
docker compose up -d
# 웹 DB 뷰어: http://localhost:8001
```

### 3. 백엔드 API + 정제 워커 실행 (터미널 1)
```bash
uv run python -m backend.api_server
```

### 4. (선택) 텔레그램 봇 + 정기 브리핑 스케줄러 실행 (터미널 2)
```bash
uv run python -m backend.bot_runner
```

### 5. 로컬 Edge 수집기 1회 실행 (터미널 3)
```bash
# crawl_sources 테이블의 모든 활성 소스 수집 -> /ingest 전송
uv run python -m collector.sync_deals

# 빠른 테스트 (--source, --pages, --limit, --dry-run)
uv run python -m collector.sync_deals --source naver --pages 1 --limit 5 --dry-run
uv run python -m collector.sync_deals --source dc --pages 1 --limit 5
```

### 6. `filter_rules` 반자동 학습 및 작성자 차단 CLI
```bash
uv run python -m backend.services.filter_learner --suggest --days 7
uv run python -m backend.services.filter_learner --list --status PENDING
uv run python -m backend.services.filter_learner --approve "키워드"
uv run python -m backend.services.filter_learner --reject "키워드"

# 커뮤니티별 작성자 차단 (BLOCK_AUTHOR — `{source}#{author_id}`로 격리 저장)
uv run python -m backend.services.filter_learner --type BLOCK_AUTHOR --source dc_chicken --approve "고닉uid" --reason "뻘글 도배"
uv run python -m backend.services.filter_learner --type BLOCK_AUTHOR --source dc_chicken --approve "ㅇㅇ-223.39"
uv run python -m backend.services.filter_learner --type BLOCK_AUTHOR --list
uv run python -m backend.services.filter_learner --type BLOCK_AUTHOR --source dc_chicken --disable "고닉uid"
```

## 테스트 실행
```bash
uv run ruff check . && uv run pytest -v
```
