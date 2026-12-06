import logging
import random
import threading
import time
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any

import httpx

logger = logging.getLogger(__name__)

DEFAULT_USER_AGENT = "aviation-ops-lakehouse/0.1"
DEFAULT_RETRY_DELAYS_SECONDS: tuple[float, ...] = (2.0, 4.0, 8.0)
MAX_RETRY_AFTER_SECONDS = 60.0


def parse_retry_after_seconds(
    header_value: str | None,
    *,
    max_delay: float = MAX_RETRY_AFTER_SECONDS,
) -> float | None:
    """Parse an HTTP Retry-After header (delta-seconds or RFC-7231 date) into bounded seconds."""
    if header_value is None:
        return None
    cleaned = header_value.strip()
    if not cleaned:
        return None

    try:
        numeric_seconds = float(cleaned)
        return min(max(numeric_seconds, 0.0), max_delay)
    except ValueError:
        pass

    try:
        retry_dt = parsedate_to_datetime(cleaned)
        if retry_dt.tzinfo is None:
            retry_dt = retry_dt.replace(tzinfo=UTC)
        delta = (retry_dt - datetime.now(UTC)).total_seconds()
        return min(max(delta, 0.0), max_delay)
    except (TypeError, ValueError, OverflowError):
        return None


def compute_backoff_delay(
    base_delay: float,
    *,
    retry_after: float | None = None,
    jitter_ratio: float = 0.25,
) -> float:
    """Compute retry sleep seconds honoring Retry-After and adding bounded positive jitter."""
    effective_base = max(base_delay, retry_after) if retry_after is not None else base_delay
    if jitter_ratio <= 0.0 or effective_base <= 0.0:
        return effective_base
    return effective_base + random.uniform(0.0, effective_base * jitter_ratio)


def get_json_with_retry(
    url: str,
    *,
    source_name: str,
    params: Mapping[str, Any] | None = None,
    headers: Mapping[str, str] | None = None,
    timeout: float = 20.0,
    follow_redirects: bool = False,
    retry_delays: Sequence[float] = DEFAULT_RETRY_DELAYS_SECONDS,
    jitter_ratio: float = 0.25,
    allow_204_empty_list: bool = False,
) -> Any:
    """Perform a GET request expecting JSON with Retry-After + jittered exponential backoff."""
    merged_headers = {"User-Agent": DEFAULT_USER_AGENT}
    if headers:
        merged_headers.update(headers)

    last_error: Exception | None = None
    total_attempts = len(retry_delays)

    with httpx.Client(
        timeout=timeout,
        follow_redirects=follow_redirects,
        headers=merged_headers,
    ) as client:
        for attempt, base_delay in enumerate(retry_delays, start=1):
            retry_after_hint: float | None = None
            try:
                response = client.get(url, params=params)
                if allow_204_empty_list and response.status_code == 204:
                    return []
                if response.status_code == 429 or response.status_code >= 500:
                    retry_after_hint = parse_retry_after_seconds(
                        response.headers.get("Retry-After")
                    )
                    raise httpx.HTTPStatusError(
                        f"Retryable HTTP {response.status_code} from {source_name}",
                        request=response.request,
                        response=response,
                    )
                response.raise_for_status()
                return response.json()
            except (httpx.HTTPStatusError, httpx.RequestError, ValueError) as exc:
                last_error = exc
                status = getattr(getattr(exc, "response", None), "status_code", None)
                if (
                    isinstance(exc, httpx.HTTPStatusError)
                    and isinstance(status, int)
                    and status != 429
                    and status < 500
                ):
                    raise
                sleep_seconds = compute_backoff_delay(
                    base_delay,
                    retry_after=retry_after_hint,
                    jitter_ratio=jitter_ratio,
                )
                logger.warning(
                    "%s request attempt %d/%d failed (%s); retrying in %.2fs",
                    source_name,
                    attempt,
                    total_attempts,
                    exc,
                    sleep_seconds,
                )
                if attempt < total_attempts:
                    time.sleep(sleep_seconds)

    raise RuntimeError(
        f"{source_name} API failed after {total_attempts} attempts"
    ) from last_error


def get_bytes_with_retry(
    url: str,
    *,
    source_name: str,
    headers: Mapping[str, str] | None = None,
    timeout: float = 30.0,
    follow_redirects: bool = True,
    retry_delays: Sequence[float] = DEFAULT_RETRY_DELAYS_SECONDS,
    jitter_ratio: float = 0.25,
) -> bytes:
    """Perform a GET request returning raw bytes with Retry-After + jittered backoff."""
    merged_headers = {"User-Agent": DEFAULT_USER_AGENT}
    if headers:
        merged_headers.update(headers)

    last_error: Exception | None = None
    total_attempts = len(retry_delays)

    with httpx.Client(
        timeout=timeout,
        follow_redirects=follow_redirects,
        headers=merged_headers,
    ) as client:
        for attempt, base_delay in enumerate(retry_delays, start=1):
            retry_after_hint: float | None = None
            try:
                response = client.get(url)
                if response.status_code == 429 or response.status_code >= 500:
                    retry_after_hint = parse_retry_after_seconds(
                        response.headers.get("Retry-After")
                    )
                    raise httpx.HTTPStatusError(
                        f"Retryable HTTP {response.status_code} from {source_name}",
                        request=response.request,
                        response=response,
                    )
                response.raise_for_status()
                return response.content
            except (httpx.HTTPStatusError, httpx.RequestError) as exc:
                last_error = exc
                status = getattr(getattr(exc, "response", None), "status_code", None)
                if (
                    isinstance(exc, httpx.HTTPStatusError)
                    and isinstance(status, int)
                    and status != 429
                    and status < 500
                ):
                    raise
                sleep_seconds = compute_backoff_delay(
                    base_delay,
                    retry_after=retry_after_hint,
                    jitter_ratio=jitter_ratio,
                )
                logger.warning(
                    "%s download attempt %d/%d failed (%s); retrying in %.2fs",
                    source_name,
                    attempt,
                    total_attempts,
                    exc,
                    sleep_seconds,
                )
                if attempt < total_attempts:
                    time.sleep(sleep_seconds)

    raise RuntimeError(
        f"{source_name} download failed after {total_attempts} attempts"
    ) from last_error


class OpenSkyOAuth2TokenManager:
    """Thread-safe OAuth2 client-credentials token cache for authenticated OpenSky polling."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._tokens: dict[tuple[str, str], tuple[str, float]] = {}

    def invalidate(self, token_url: str, client_id: str) -> None:
        with self._lock:
            self._tokens.pop((token_url, client_id), None)

    def get_bearer_token(
        self,
        *,
        token_url: str,
        client_id: str,
        client_secret: str,
        timeout: float = 15.0,
        retry_delays: Sequence[float] = DEFAULT_RETRY_DELAYS_SECONDS,
        jitter_ratio: float = 0.25,
    ) -> str:
        cache_key = (token_url, client_id)
        now_mono = time.monotonic()
        with self._lock:
            cached = self._tokens.get(cache_key)
            if cached is not None and cached[1] > now_mono:
                return cached[0]

        token, ttl_seconds = self._fetch_token(
            token_url=token_url,
            client_id=client_id,
            client_secret=client_secret,
            timeout=timeout,
            retry_delays=retry_delays,
            jitter_ratio=jitter_ratio,
        )
        expires_at = time.monotonic() + max(ttl_seconds - 30.0, 5.0)
        with self._lock:
            self._tokens[cache_key] = (token, expires_at)
        return token

    def _fetch_token(
        self,
        *,
        token_url: str,
        client_id: str,
        client_secret: str,
        timeout: float,
        retry_delays: Sequence[float],
        jitter_ratio: float,
    ) -> tuple[str, float]:
        headers = {"User-Agent": DEFAULT_USER_AGENT}
        form_data = {
            "grant_type": "client_credentials",
            "client_id": client_id,
            "client_secret": client_secret,
        }
        last_error: Exception | None = None
        total_attempts = len(retry_delays)

        with httpx.Client(timeout=timeout, headers=headers) as client:
            for attempt, base_delay in enumerate(retry_delays, start=1):
                retry_after_hint: float | None = None
                try:
                    response = client.post(token_url, data=form_data)
                    if response.status_code == 429 or response.status_code >= 500:
                        retry_after_hint = parse_retry_after_seconds(
                            response.headers.get("Retry-After")
                        )
                        raise httpx.HTTPStatusError(
                            f"Retryable HTTP {response.status_code} from OpenSky OAuth2",
                            request=response.request,
                            response=response,
                        )
                    response.raise_for_status()
                    payload = response.json()
                    if not isinstance(payload, dict) or not payload.get("access_token"):
                        raise ValueError("OpenSky OAuth2 response missing 'access_token'")
                    access_token = str(payload["access_token"])
                    raw_expires = payload.get("expires_in", 1800)
                    is_valid_num = isinstance(raw_expires, (int, float)) and not isinstance(
                        raw_expires, bool
                    )
                    ttl = float(raw_expires) if is_valid_num else 1800.0
                    return access_token, ttl
                except (httpx.HTTPStatusError, httpx.RequestError, ValueError) as exc:
                    last_error = exc
                    status = getattr(getattr(exc, "response", None), "status_code", None)
                    if (
                        isinstance(exc, httpx.HTTPStatusError)
                        and isinstance(status, int)
                        and status != 429
                        and status < 500
                    ):
                        raise
                    sleep_seconds = compute_backoff_delay(
                        base_delay,
                        retry_after=retry_after_hint,
                        jitter_ratio=jitter_ratio,
                    )
                    logger.warning(
                        "OpenSky OAuth2 token attempt %d/%d failed (%s); retrying in %.2fs",
                        attempt,
                        total_attempts,
                        exc,
                        sleep_seconds,
                    )
                    if attempt < total_attempts:
                        time.sleep(sleep_seconds)

        raise RuntimeError(
            f"OpenSky OAuth2 token request failed after {total_attempts} attempts"
        ) from last_error
