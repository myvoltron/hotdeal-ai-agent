"""로컬 Edge 수집기 패키지."""

from collector.base import BaseCollector
from collector.dcinside import DCInsideCollector
from collector.naver_cafe import NaverCafeCollector

__all__ = ["BaseCollector", "DCInsideCollector", "NaverCafeCollector"]
