"""
Client for the third-party text-analysis API.

Handles:
- 429 responses: honour Retry-After, then retry
- 5xx / timeouts: exponential backoff with jitter
- Permanent failure after max_retries exceeded
"""

import asyncio
import random
import time

import httpx

from app.core.config import get_settings
from app.core.logging import get_logger

logger = get_logger(__name__)


class ThirdPartyAPIError(Exception):
    """Raised when an item permanently fails (retries exhausted)."""


class ThirdPartyClient:
    def __init__(self) -> None:
        settings = get_settings()
        self._base_url = settings.third_party_api_url.rstrip("/")
        self._api_key = settings.third_party_api_key
        self._max_retries = settings.max_item_retries
        self._base_delay = settings.item_retry_base_delay
        self._max_delay = settings.item_retry_max_delay

    def _make_client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            base_url=self._base_url,
            headers={
                "X-API-Key": self._api_key,
                "Content-Type": "application/json",
            },
            timeout=httpx.Timeout(30.0, connect=5.0),
        )

    async def analyse(self, text: str) -> str:
        """
        Call POST /v1/analyse with the given text.

        Returns the analysis result string.
        Raises ThirdPartyAPIError if all retries are exhausted.
        """
        last_error: str = "unknown error"

        async with self._make_client() as client:
            for attempt in range(1, self._max_retries + 1):
                try:
                    response = await client.post(
                        "/v1/analyse",
                        json={"text": text},
                    )

                    if response.status_code == 200:
                        data = response.json()
                        return data.get("result", "")

                    if response.status_code == 429:
                        retry_after = self._parse_retry_after(response)
                        last_error = f"429 rate limited (retry-after={retry_after}s)"
                        logger.warning(
                            "third_party_rate_limited",
                            attempt=attempt,
                            retry_after=retry_after,
                        )
                        await asyncio.sleep(retry_after)
                        continue

                    if response.status_code >= 500:
                        last_error = f"HTTP {response.status_code}: {response.text[:200]}"
                        delay = self._backoff_delay(attempt)
                        logger.warning(
                            "third_party_server_error",
                            status=response.status_code,
                            attempt=attempt,
                            retry_in=delay,
                        )
                        await asyncio.sleep(delay)
                        continue

                    # 4xx (not 429) — don't retry
                    last_error = f"HTTP {response.status_code}: {response.text[:200]}"
                    logger.error(
                        "third_party_client_error",
                        status=response.status_code,
                        error=last_error,
                    )
                    raise ThirdPartyAPIError(last_error)

                except (httpx.TimeoutException, httpx.ConnectError) as exc:
                    last_error = f"Network error: {exc}"
                    delay = self._backoff_delay(attempt)
                    logger.warning(
                        "third_party_network_error",
                        error=str(exc),
                        attempt=attempt,
                        retry_in=delay,
                    )
                    if attempt < self._max_retries:
                        await asyncio.sleep(delay)

        raise ThirdPartyAPIError(
            f"Exhausted {self._max_retries} retries. Last error: {last_error}"
        )

    def _parse_retry_after(self, response: httpx.Response) -> float:
        """Parse Retry-After header (seconds or HTTP-date)."""
        header = response.headers.get("Retry-After", "")
        try:
            return float(header)
        except (ValueError, TypeError):
            pass
        # Fall back to a sensible default
        return 5.0

    def _backoff_delay(self, attempt: int) -> float:
        """Exponential backoff with full jitter."""
        cap = min(self._max_delay, self._base_delay * (2 ** (attempt - 1)))
        return random.uniform(0, cap)