"""Polite httpx client with per-domain rate limiting, retries, and ETag caching."""

from __future__ import annotations

import json
import logging
import time
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import httpx

logger = logging.getLogger(__name__)

DEFAULT_USER_AGENT = (
    "alpine-lift-tracker/0.1 (+https://github.com/dc185-dev/alpine-lift-tracker)"
)
RETRYABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})


class PoliteHttpClient:
    """Rate-limited, retrying HTTP client with persistent ETag / Last-Modified cache."""

    def __init__(
        self,
        *,
        cache_dir: Path | None = None,
        user_agent: str = DEFAULT_USER_AGENT,
        min_interval_sec: float = 0.5,
        timeout_sec: float = 30.0,
        max_retries: int = 3,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.cache_dir = Path(cache_dir) if cache_dir is not None else None
        self.min_interval_sec = min_interval_sec
        self.max_retries = max_retries
        self._last_request_by_domain: dict[str, float] = {}
        self._etag_cache_path = (
            self.cache_dir / "etags.json" if self.cache_dir is not None else None
        )
        self._etag_cache: dict[str, dict[str, str]] = self._load_etag_cache()
        self._client = httpx.Client(
            follow_redirects=True,
            timeout=timeout_sec,
            headers={"User-Agent": user_agent},
            transport=transport,
        )

    def __enter__(self) -> PoliteHttpClient:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def close(self) -> None:
        self._save_etag_cache()
        self._client.close()

    def _load_etag_cache(self) -> dict[str, dict[str, str]]:
        if self._etag_cache_path is None or not self._etag_cache_path.exists():
            return {}
        try:
            data = json.loads(self._etag_cache_path.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                return data
        except (OSError, json.JSONDecodeError) as exc:
            logger.warning("Ignoring unreadable ETag cache %s: %s", self._etag_cache_path, exc)
        return {}

    def _save_etag_cache(self) -> None:
        if self._etag_cache_path is None:
            return
        self._etag_cache_path.parent.mkdir(parents=True, exist_ok=True)
        self._etag_cache_path.write_text(
            json.dumps(self._etag_cache, indent=2, sort_keys=True),
            encoding="utf-8",
        )

    def _throttle(self, url: str) -> None:
        if self.min_interval_sec <= 0:
            return
        domain = urlparse(url).netloc.lower()
        last_ts = self._last_request_by_domain.get(domain)
        now = time.monotonic()
        if last_ts is not None:
            wait = self.min_interval_sec - (now - last_ts)
            if wait > 0:
                time.sleep(wait)
        self._last_request_by_domain[domain] = time.monotonic()

    def get(
        self,
        url: str,
        *,
        headers: dict[str, str] | None = None,
    ) -> httpx.Response:
        """Perform a polite GET with per-domain throttling and exponential backoff."""
        last_error: Exception | None = None
        for attempt in range(self.max_retries):
            self._throttle(url)
            try:
                resp = self._client.get(url, headers=headers)
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                last_error = exc
                if attempt + 1 < self.max_retries:
                    delay = float(2**attempt)
                    logger.warning(
                        "HTTP transport error for %s (attempt %d/%d): %s; retrying in %.1fs",
                        url,
                        attempt + 1,
                        self.max_retries,
                        exc,
                        delay,
                    )
                    time.sleep(delay)
                    continue
                raise

            if resp.status_code in RETRYABLE_STATUS_CODES and attempt + 1 < self.max_retries:
                delay = float(2**attempt)
                logger.warning(
                    "HTTP %d for %s (attempt %d/%d); retrying in %.1fs",
                    resp.status_code,
                    url,
                    attempt + 1,
                    self.max_retries,
                    delay,
                )
                time.sleep(delay)
                continue

            return resp

        if last_error is not None:
            raise last_error
        raise RuntimeError(f"Failed to fetch {url} after {self.max_retries} attempts")

    def get_conditional(
        self,
        url: str,
        *,
        headers: dict[str, str] | None = None,
    ) -> tuple[int, httpx.Response | None]:
        """GET using stored ETag / Last-Modified headers.

        Returns `(304, None)` when upstream reports content is unchanged.
        """
        req_headers = dict(headers or {})
        cached = self._etag_cache.get(url)
        if cached:
            if cached.get("etag"):
                req_headers["If-None-Match"] = cached["etag"]
            if cached.get("last_modified"):
                req_headers["If-Modified-Since"] = cached["last_modified"]

        resp = self.get(url, headers=req_headers)
        if resp.status_code == 304:
            return 304, None

        if resp.status_code == 200:
            entry: dict[str, str] = {}
            etag = resp.headers.get("etag")
            last_modified = resp.headers.get("last-modified")
            if etag:
                entry["etag"] = etag
            if last_modified:
                entry["last_modified"] = last_modified
            if entry:
                self._etag_cache[url] = entry
                self._save_etag_cache()

        return resp.status_code, resp

    def get_json(
        self,
        url: str,
        *,
        headers: dict[str, str] | None = None,
    ) -> Any:
        """GET and parse JSON, raising for non-2xx responses."""
        resp = self.get(url, headers=headers)
        resp.raise_for_status()
        return resp.json()

    def head_ok(self, url: str) -> bool:
        """Return True if a HEAD (or fallback GET) returns HTTP 200."""
        self._throttle(url)
        resp = self._client.head(url)
        if resp.status_code == 405:
            resp = self.get(url)
        return resp.status_code == 200
