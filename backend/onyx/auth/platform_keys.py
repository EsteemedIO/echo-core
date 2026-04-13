"""Platform key fetcher — strategy pattern for LLM API key resolution.

In Oceanic mode (ECHO_PLATFORM_KEYS_URL set), keys are fetched from the
Platform Service (agent-runner). In standalone mode, keys are read directly
from environment variables (ANTHROPIC_API_KEY, OPENAI_API_KEY, etc.).
"""

import functools
import logging
import os
import time
from enum import Enum
from typing import Protocol

logger = logging.getLogger(__name__)


class KeyScope(str, Enum):
    OPENAI = "openai"
    ANTHROPIC = "anthropic"
    COHERE = "cohere"


class PlatformKeyFetcher(Protocol):
    def fetch(self, scope: KeyScope) -> str | None:
        """Return the API key for the given provider, or None if unavailable."""
        ...


class OceanicPlatformKeyFetcher:
    """Fetches keys from the Oceanic agent-runner Platform Service."""

    def __init__(self, base_url: str, service_secret: str) -> None:
        self._base_url = base_url
        self._secret = service_secret
        self._cache: dict[KeyScope, tuple[str, float]] = {}
        self._ttl_seconds = 300.0

    def fetch(self, scope: KeyScope) -> str | None:
        import httpx

        now = time.monotonic()
        cached = self._cache.get(scope)
        if cached and (now - cached[1]) < self._ttl_seconds:
            return cached[0]
        try:
            resp = httpx.get(
                f"{self._base_url}/{scope.value}",
                headers={"X-Internal-Service": self._secret},
                timeout=10.0,
            )
            resp.raise_for_status()
            key = resp.json().get("key")
            if key:
                self._cache[scope] = (key, now)
            return key
        except Exception:
            logger.warning(
                "Failed to fetch key for scope=%s from platform service", scope.value
            )
            return cached[0] if cached else None


class EnvVarKeyFetcher:
    """Reads keys directly from process environment variables."""

    _ENV_MAP = {
        KeyScope.OPENAI: "OPENAI_API_KEY",
        KeyScope.ANTHROPIC: "ANTHROPIC_API_KEY",
        KeyScope.COHERE: "COHERE_API_KEY",
    }

    def fetch(self, scope: KeyScope) -> str | None:
        return os.environ.get(self._ENV_MAP.get(scope, ""), None) or None


@functools.lru_cache(maxsize=1)
def build_platform_key_fetcher() -> PlatformKeyFetcher:
    """Factory: picks the fetcher based on env. Memoized once per process."""
    url = os.environ.get("ECHO_PLATFORM_KEYS_URL") or os.environ.get(
        "PLATFORM_KEYS_URL"
    )
    if url:
        if os.environ.get("PLATFORM_KEYS_URL") and not os.environ.get(
            "ECHO_PLATFORM_KEYS_URL"
        ):
            logger.warning(
                "PLATFORM_KEYS_URL is deprecated; use ECHO_PLATFORM_KEYS_URL instead"
            )
        secret = os.environ.get("INTERNAL_SERVICE_SECRET", "")
        return OceanicPlatformKeyFetcher(base_url=url, service_secret=secret)
    return EnvVarKeyFetcher()
