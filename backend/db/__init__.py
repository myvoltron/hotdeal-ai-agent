"""DynamoDB 클라이언트 및 리포지토리 패키지."""

from backend.db.client import STATUS_EXPIRES_INDEX, ensure_tables_exist, get_dynamodb_resource
from backend.db.repository import HotdealRepository, create_repository

__all__ = [
    "STATUS_EXPIRES_INDEX",
    "HotdealRepository",
    "create_repository",
    "ensure_tables_exist",
    "get_dynamodb_resource",
]
