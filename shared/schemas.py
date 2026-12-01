"""수집기 <-> 백엔드 <-> AI 정제 <-> DynamoDB(posts + deals) 공통 Pydantic 스키마."""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field

DealStatus = Literal["ACTIVE", "EXPIRED"]
DealType = Literal["확정할인", "선착순", "타겟/계정별", "추첨/랜덤"]
FilterRuleType = Literal["BLOCK_TITLE", "BLOCK_AUTHOR"]
FilterRuleStatus = Literal["ACTIVE", "PENDING", "REJECTED", "DISABLED"]
FilterRuleSource = Literal["SEED", "MANUAL", "AI_SUGGESTED"]


class _DynamoModel(BaseModel):
    """DynamoDB 저장용 None 제거 직렬화를 제공하는 베이스 모델."""

    def to_dynamodb_item(self) -> dict:
        return {k: v for k, v in self.model_dump().items() if v is not None}


class EncodedImage(BaseModel):
    """로컬 수집기에서 리사이즈 및 인코딩한 이미지 페이로드 (DB 미저장, 정제용)."""

    mime_type: str = Field(default="image/jpeg", description="이미지 MIME 타입")
    data_b64: str = Field(description="Base64 인코딩된 이미지 바이트")
    source_url: str | None = Field(default=None, description="원본 이미지 URL")


class RawPost(BaseModel):
    """수집기가 POST /ingest 로 전송하는 공통 정규화 게시글 스키마."""

    source: str = Field(description="수집 소스 식별자 (예: dc_chicken, naver_cafe)")
    source_post_id: str = Field(description="소스 내 게시글 고유 ID")
    title: str = Field(description="게시글 제목")
    content: str = Field(default="", description="게시글 본문 텍스트")
    comments: list[str] = Field(default_factory=list, description="상위 댓글 목록 (추가 정보/품절 검증용)")
    image_urls: list[str] = Field(default_factory=list, description="본문 이미지 URL 목록")
    action_urls: list[str] = Field(default_factory=list, description="본문/댓글에서 추출한 외부 구매·쿠폰 URL")
    images: list[EncodedImage] = Field(
        default_factory=list,
        description="로컬에서 리사이즈한 이미지 데이터 (Referer/쿠키 차단 회피용)",
    )
    post_url: str = Field(description="원문 게시글 URL")
    posted_at: str = Field(description="작성 시각 (ISO-8601, KST 권장)")
    author: str = Field(default="", description="작성자 닉네임 (표시용)")
    author_id: str = Field(
        default="",
        description="소스 내 작성자 고유 식별자 (디시: data-uid 또는 닉네임-IP, 네이버 카페: memberKey 등)",
    )
    like_count: int = Field(default=0, description="추천/좋아요 수")
    view_count: int = Field(default=0, description="조회수")
    comment_count: int = Field(default=0, description="댓글 수")

    @property
    def post_id(self) -> str:
        return f"{self.source}#{self.source_post_id}"

    @property
    def author_key(self) -> str:
        """커뮤니티(source)별로 격리된 작성자 식별 키 (`{source}#{author_id}`)."""
        aid = (self.author_id or "").strip()
        return f"{self.source}#{aid}" if aid else ""


class IngestBatchRequest(BaseModel):
    """POST /ingest 요청 바디."""

    posts: list[RawPost] = Field(default_factory=list, max_length=100)


class IngestBatchResponse(BaseModel):
    """POST /ingest 응답 바디."""

    accepted: int
    queued_ids: list[str]


class PostStatusRequest(BaseModel):
    """POST /posts/status 요청 바디 (수집기 중복/갱신 판별용)."""

    post_ids: list[str] = Field(default_factory=list, max_length=500)


class PostStatusItem(BaseModel):
    """기존 저장된 게시글의 최소 상태 요약."""

    post_id: str
    like_count: int = 0
    view_count: int = 0
    comment_count: int = 0
    last_seen_at: str = ""


class PostStatusResponse(BaseModel):
    """POST /posts/status 응답 바디."""

    statuses: dict[str, PostStatusItem] = Field(default_factory=dict)


class PostMetricUpdate(BaseModel):
    """상세 크롤링 없이 목록 지표만으로 기존 글 반응지표를 갱신하는 항목."""

    post_id: str
    like_count: int = 0
    view_count: int = 0
    comment_count: int = 0


class PostMetricsBatchRequest(BaseModel):
    """POST /posts/metrics 요청 바디."""

    updates: list[PostMetricUpdate] = Field(default_factory=list, max_length=200)


class SourceSyncCheckpointRequest(BaseModel):
    """POST /sources/checkpoint 요청 바디 (무누락 완료 시각 전진)."""

    source_id: str = Field(min_length=1, max_length=64)
    synced_through_at: str = Field(min_length=1, max_length=64)


class RefinedPostResult(BaseModel):
    """Gemini Flash 멀티모달 Structured Output 스키마 (Stage 1 1:1 순수 추출)."""

    is_deal: bool = Field(
        description=(
            "실제 이용 가능한 먹거리/식음료/배달 할인·쿠폰·특가 정보이면 true, "
            "잡담·질문·단순 구매후기·당첨자랑·바이럴/광고·비먹거리(화장품/의류/통신/금융/퀴즈)면 false"
        )
    )
    status: DealStatus = Field(
        default="ACTIVE",
        description=(
            "현재 시점 기준 이용 가능하면 ACTIVE, 본문/댓글에 종료·품절·마감·놓침 언급이 있거나 "
            "이미 기한이 지났으면 EXPIRED"
        ),
    )
    brand_product: str | None = Field(
        default=None,
        description="핵심 브랜드 및 상품명 (예: '메가커피 아메리카노 50% 할인'). 본문·이미지에 없으면 null",
    )
    deal_type: DealType = Field(
        default="확정할인",
        description="할인 유형: 확정할인 | 선착순 | 타겟/계정별 | 추첨/랜덤",
    )
    platform: str | None = Field(
        default=None,
        description="구매/발급 플랫폼 (예: '배달의민족', '카카오페이', '토스페이', '지마켓'). 없으면 null",
    )
    effective_price_krw: int | None = Field(
        default=None,
        description="체감 최종 결제 금액(원, 정수). 본문·이미지에 명확히 없으면 절대 추측하지 말고 null",
    )
    conditions: list[str] = Field(
        default_factory=list,
        description="이용 조건 및 댓글 실전 팁 (예: ['오후 2시 선착순', '미참여 매장 많음', 'T멤버십 중복가능'])",
    )
    action_url: str | None = Field(
        default=None,
        description="본문/댓글에서 추출된 실제 쿠폰·구매·이벤트 이동 URL (있을 때만 그대로 기재, 없으면 null)",
    )
    expires_at: str | None = Field(
        default=None,
        description=(
            "마감 예상 시각 ISO-8601(+09:00). 명시되지 않은 당일/선착순 먹거리 딜은 "
            "보수적으로 posted_at + 12시간으로 추론"
        ),
    )
    summary_ko: str = Field(
        default="",
        description="알림·검색용 한 줄 한국어 핵심 요약 (40~80자 내외, 모음글은 주요 브랜드명 포함)",
    )


class InBatchMergeGroup(BaseModel):
    """Stage 2 배치 내부 중복 병합 그룹."""

    keep_index: int = Field(description="대표로 남길 항목의 인덱스 번호")
    merge_indices: list[int] = Field(description="대표 항목에 병합할 중복 항목 인덱스 목록")


class InBatchDedupResult(BaseModel):
    """Stage 2 배치 내부 중복 통합 결과."""

    groups: list[InBatchMergeGroup] = Field(
        default_factory=list,
        description="완전히 동일한 행사로 판정된 중복 그룹 목록 (중복 없으면 빈 리스트)",
    )


class DbDedupMatch(BaseModel):
    """Stage 3 배치 후보와 기존 DB ACTIVE 딜 간 매칭 항목."""

    candidate_index: int = Field(description="신규 배치 후보 항목의 인덱스 번호")
    existing_deal_id: str = Field(description="매칭된 기존 DB ACTIVE 딜의 deal_id")


class DbDedupResult(BaseModel):
    """Stage 3 DB 최종 대조 결과."""

    matches: list[DbDedupMatch] = Field(
        default_factory=list,
        description="기존 DB ACTIVE 딜과 동일한 행사로 매칭된 목록 (신규만 있으면 빈 리스트)",
    )


class PostRecord(_DynamoModel):
    """DynamoDB posts 테이블 레코드 (원본 메타·반응지표·is_deal 판정 기록)."""

    post_id: str
    source: str
    source_post_id: str
    title: str
    content: str = ""
    comments: list[str] = Field(default_factory=list)
    image_urls: list[str] = Field(default_factory=list)
    action_urls: list[str] = Field(default_factory=list)
    post_url: str
    author: str = ""
    author_id: str = ""
    posted_at: str
    like_count: int = 0
    view_count: int = 0
    comment_count: int = 0
    is_deal: bool = False
    deal_id: str | None = None
    skip_reason: str | None = None
    first_seen_at: str
    last_seen_at: str

    @classmethod
    def from_raw_post(
        cls,
        post: RawPost,
        *,
        now_iso: str,
        is_deal: bool = False,
        skip_reason: str | None = None,
        deal_id: str | None = None,
    ) -> PostRecord:
        data = post.model_dump(exclude={"images"})
        data["comments"] = post.comments[:20]
        return cls(
            **data,
            post_id=post.post_id,
            is_deal=is_deal,
            deal_id=deal_id,
            skip_reason=skip_reason,
            first_seen_at=now_iso,
            last_seen_at=now_iso,
        )

    def to_dynamodb_item(self) -> dict:
        item = super().to_dynamodb_item()
        # DynamoDB 400KB 제한 여유 확보를 위해 본문 텍스트 상한 적용
        if item.get("content"):
            item["content"] = item["content"][:10000]
        return item


class DealRecord(_DynamoModel):
    """DynamoDB deals 테이블 레코드 (순수 정제된 먹거리 핫딜 영구 저장)."""

    deal_id: str
    status: DealStatus
    deal_type: DealType = "확정할인"
    brand_product: str | None = None
    platform: str | None = None
    effective_price_krw: int | None = None
    conditions: list[str] = Field(default_factory=list)
    summary_ko: str = ""
    action_url: str | None = None
    source_post_ids: list[str] = Field(default_factory=list)
    post_urls: list[str] = Field(default_factory=list)
    post_url: str = ""
    title: str = ""
    mention_count: int = 1
    max_like_count: int = 0
    max_view_count: int = 0
    max_comment_count: int = 0
    posted_at: str
    expires_at: str
    created_at: str
    updated_at: str
    briefed: bool = False

    @classmethod
    def from_refined_result(
        cls,
        result: RefinedPostResult,
        post: RawPost,
        *,
        status: DealStatus,
        expires_at: str,
        action_url: str | None,
        now_iso: str,
    ) -> DealRecord:
        return cls(
            **result.model_dump(exclude={"is_deal", "status", "expires_at", "action_url"}),
            deal_id=post.post_id,
            status=status,
            expires_at=expires_at,
            action_url=action_url,
            source_post_ids=[post.post_id],
            post_urls=[post.post_url],
            post_url=post.post_url,
            title=post.title,
            mention_count=1,
            max_like_count=post.like_count,
            max_view_count=post.view_count,
            max_comment_count=post.comment_count,
            posted_at=post.posted_at,
            created_at=now_iso,
            updated_at=now_iso,
        )


class ChatDealSelection(BaseModel):
    """Track 3 QA 응답용 Gemini Structured Output (deal_id 선별 + 한 줄 안내)."""

    intro: str = Field(
        default="",
        description="질문에 대한 담백한 한 줄 안내 또는 요약 (이모지 금지, 링크나 목록은 직접 쓰지 말 것)",
    )
    deal_ids: list[str] = Field(
        default_factory=list,
        description="질문과 직접 관련된 deal_id 목록 (최대 8개, 관련도/인기순). 제공된 목록의 deal_id만 그대로 사용",
    )
    past_search_keyword: str | None = Field(
        default=None,
        description=(
            "사용자가 '예전에 얼마였어 / 역대 최저가 / 최근 얼마까지 떨어졌어' 등 종료된 과거 이력까지 "
            "조회해야 하는 질문을 했을 때만 핵심 브랜드/메뉴 키워드 1개 (예: '뿌링클'). 현재 할인 질문이면 null"
        ),
    )


class FilterRuleSuggestionItem(BaseModel):
    """반자동 학습 루프가 제안하는 단일 차단 키워드 후보."""

    keyword: str = Field(
        description="제목에 포함될 때 확실히 비먹거리 노이즈를 차단할 구체적 키워드 (2~20자, 너무 포괄적인 단어 금지)"
    )
    reason: str = Field(description="이 키워드를 차단 후보로 제안하는 이유 (한국어 한 줄)")
    matched_count: int = Field(description="분석 대상 비먹거리 제목 중 이 키워드에 해당하는 건수")
    sample_titles: list[str] = Field(default_factory=list, description="해당 키워드가 포함된 대표 제목 최대 3개")


class FilterRuleSuggestionBatch(BaseModel):
    """Gemini가 제안하는 차단 키워드 후보 목록."""

    suggestions: list[FilterRuleSuggestionItem] = Field(default_factory=list)


class CrawlSourceConfig(BaseModel):
    """DynamoDB crawl_sources 테이블 및 GET /sources 응답 스키마."""

    source_id: str
    source_type: Literal["dcinside", "naver_cafe"]
    name: str
    enabled: bool = True
    max_pages: int = 20
    refresh_hours: int = 6
    max_lookback_hours: int = 168
    max_details_per_run: int = 60
    max_comments: int = 10
    max_images: int = 3
    synced_through_at: str | None = None
    config: dict = Field(default_factory=dict)
