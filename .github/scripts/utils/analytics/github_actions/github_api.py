"""GitHub REST with retry and a rate-limit budget. No YDB imports."""

from __future__ import annotations

import json
import os
import time
from datetime import datetime, timezone
from typing import Any, Dict, Optional
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

RETRYABLE_STATUS = frozenset({429, 502, 503, 504})

# Stop while there is still headroom, so a caller that has to finish a few more
# requests to leave its state consistent can do so.
RATE_LIMIT_RESERVE = 50
RATE_LIMIT_URL = "https://api.github.com/rate_limit"


class RateLimitExhausted(RuntimeError):
    """Raised when the token's remaining request budget hits the reserve.

    Callers must treat this as "stop and keep the watermark", not as a per-request
    failure: continuing would silently export a partial window.
    """

    def __init__(
        self,
        remaining: int,
        reset_at: Optional[int],
        *,
        resource: str = "REST",
        partial_rows: Optional[list] = None,
    ) -> None:
        super().__init__(
            f"GitHub {resource} rate limit budget exhausted "
            f"(remaining={remaining}, reset_at={reset_at})"
        )
        self.remaining = remaining
        self.reset_at = reset_at
        self.resource = resource
        # Rows already collected in the interrupted call; callers may upload them.
        self.partial_rows = list(partial_rows or [])


class NotFound(RuntimeError):
    """GitHub 404: the run or job is gone, not a retryable miss."""


def _int_header(headers: Any, name: str) -> Optional[int]:
    if not headers:
        return None
    raw = headers.get(name)
    try:
        return int(raw)
    except (TypeError, ValueError):
        return None


def _error_snippet(exc: HTTPError) -> str:
    try:
        return exc.read()[:300].decode("utf-8", errors="replace")
    except Exception:  # noqa: BLE001
        return str(exc)


def _is_rate_limited(exc: HTTPError, snippet: str) -> bool:
    """True only for a primary rate limit, where the budget really is zero.

    Secondary (abuse) limits keep a non-zero remaining count and carry
    Retry-After, so they stay on the ordinary retry path.
    """
    if exc.code not in (403, 429):
        return False
    remaining = _int_header(exc.headers, "x-ratelimit-remaining")
    return remaining is not None and remaining <= 0


def _should_retry(exc: HTTPError, snippet: str) -> bool:
    if exc.code in RETRYABLE_STATUS:
        return True
    if exc.code != 403:
        return False
    if "rate limit" in snippet.lower():
        return True
    retry_after = exc.headers.get("Retry-After") if exc.headers else None
    return bool(retry_after)


def _auth_headers(token: str) -> Dict[str, str]:
    return {
        "Authorization": f"Bearer {token}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
    }


def _resolve_token(token: Optional[str] = None) -> str:
    value = token or os.environ.get("GITHUB_TOKEN")
    if not value:
        raise RuntimeError("GITHUB_TOKEN environment variable is required")
    return value


def _check_rest_remaining(headers: Any) -> None:
    remaining = _int_header(headers, "x-ratelimit-remaining")
    if remaining is not None and remaining <= RATE_LIMIT_RESERVE:
        raise RateLimitExhausted(
            remaining, _int_header(headers, "x-ratelimit-reset"), resource="REST"
        )


def github_get(
    url: str,
    params: Optional[Dict[str, Any]] = None,
    *,
    token: Optional[str] = None,
    retries: int = 5,
    timeout: int = 60,
    enforce_reserve: bool = True,
) -> Any:
    token = _resolve_token(token)
    query = urlencode({key: value for key, value in (params or {}).items() if value is not None})
    full = f"{url}?{query}" if query else url
    headers = _auth_headers(token)
    backoff = 2.0
    last_error: Optional[BaseException] = None
    for attempt in range(1, retries + 1):
        try:
            request = Request(full, headers=headers)
            with urlopen(request, timeout=timeout) as response:
                payload = json.loads(response.read().decode("utf-8"))
            if enforce_reserve:
                _check_rest_remaining(response.headers)
            return payload
        except HTTPError as exc:
            last_error = exc
            snippet = _error_snippet(exc)
            if exc.code == 404:
                raise NotFound(f"GitHub API 404 for {url}: {snippet}") from exc
            if _is_rate_limited(exc, snippet):
                raise RateLimitExhausted(
                    _int_header(exc.headers, "x-ratelimit-remaining") or 0,
                    _int_header(exc.headers, "x-ratelimit-reset"),
                    resource="REST",
                ) from exc
            if _should_retry(exc, snippet) and attempt < retries:
                retry_after = exc.headers.get("Retry-After") if exc.headers else None
                sleep_for = float(retry_after) if retry_after and str(retry_after).isdigit() else backoff
                time.sleep(sleep_for)
                backoff = min(backoff * 2, 30)
                continue
            raise RuntimeError(f"GitHub API {exc.code} for {url}: {snippet}") from exc
        except (URLError, TimeoutError, json.JSONDecodeError, OSError) as exc:
            last_error = exc
            if attempt >= retries:
                break
            time.sleep(backoff)
            backoff = min(backoff * 2, 30)
    raise RuntimeError(f"GitHub API request failed for {url}: {last_error}")


def fetch_rate_limit(*, token: Optional[str] = None) -> Dict[str, Any]:
    """REST + GraphQL budgets from GET /rate_limit."""
    payload = github_get(RATE_LIMIT_URL, token=token, enforce_reserve=False) or {}
    resources = payload.get("resources") or {}
    return {
        "core": resources.get("core") or {},
        "graphql": resources.get("graphql") or {},
    }


def _bucket_line(name: str, bucket: Any) -> str:
    bucket = bucket if isinstance(bucket, dict) else {}
    rem, limit, reset = bucket.get("remaining"), bucket.get("limit"), bucket.get("reset")
    reset_s = (
        datetime.fromtimestamp(reset, tz=timezone.utc).strftime("%H:%M:%SZ")
        if isinstance(reset, int)
        else "?"
    )
    return f"{name} remaining={rem}/{limit} reset={reset_s}"


def _delta(before: Any, after: Any) -> Any:
    try:
        return int((before or {}).get("remaining")) - int((after or {}).get("remaining"))
    except (TypeError, ValueError):
        return "?"


def format_rate_limit(snapshot: Dict[str, Any], *, before: Optional[Dict[str, Any]] = None) -> str:
    core = snapshot.get("core") or {}
    gql = snapshot.get("graphql") or {}
    line = f"GitHub rate limit: {_bucket_line('REST', core)}; {_bucket_line('GraphQL', gql)}"
    if before is None:
        return line
    return (
        f"{line}; delta_rest={_delta(before.get('core'), core)} "
        f"delta_graphql={_delta(before.get('graphql'), gql)}"
    )


def print_rate_limit(label: str, snapshot: Dict[str, Any], *, before: Optional[Dict[str, Any]] = None) -> None:
    print(f"{label}: {format_rate_limit(snapshot, before=before)}")
