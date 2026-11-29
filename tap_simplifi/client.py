"""HTTP client for the Simpli.fi API (https://app.simpli.fi/api).

Every request carries two keys: X-App-Key (the application's key, issued by Simpli.fi to the
integrator) and X-User-Key (the key of the user the requests act for). Simpli.fi allows 300
requests a minute per application key, shared by every user of that application, so requests are
paced (requests_per_minute, default 240) and a 429 waits and tries again.

Lists are paged: {"<items>": [...], "paging": {"page", "size", "total", "next"?}}. ``pages``
follows ``paging.next`` when given, else asks for the next page number until ``total`` is reached.

Failures log one line, ``REQUEST FAILED {json}``: the stream, HTTP status, organization and the
path without its query. Never a key, a query string or the response's message.
"""

from __future__ import annotations

import json
import logging
import re
import threading
import time
from collections.abc import Callable, Iterator
from typing import Any
from urllib.parse import urlsplit

import requests

TAP_NAME = "tap-simplifi"
DEFAULT_API_URL = "https://app.simpli.fi/api"
DEFAULT_REQUESTS_PER_MINUTE = 240
# 429: Simpli.fi gives no Retry-After; its quota is per minute.
RATE_LIMIT_WAIT = 60.0
SERVER_ERROR_WAITS = (5.0, 15.0, 30.0, 60.0, 120.0)
MAX_RATE_LIMIT_WAITS = 10
TIMEOUT = 120

LOGGER = logging.getLogger(TAP_NAME)
_NUMBERS = re.compile(r"/\d+")


class SimplifiError(RuntimeError):
    """A request that failed for good."""

    def __init__(self, message: str, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status


class SimplifiAuthError(SimplifiError):
    """Simpli.fi refused the keys (401/403): a new user key fixes it."""


def safe_path(url: str) -> str:
    """The request's path with ids as {id} and no query: what a failure line may show."""
    return _NUMBERS.sub("/{id}", urlsplit(url).path)


class SimplifiClient:
    """Paced, retrying requests to the Simpli.fi API."""

    def __init__(
        self,
        app_key: str,
        user_key: str,
        *,
        api_url: str = DEFAULT_API_URL,
        user_agent: str | None = None,
        requests_per_minute: int = DEFAULT_REQUESTS_PER_MINUTE,
        session: requests.Session | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
        logger: logging.Logger = LOGGER,
    ) -> None:
        if not app_key or not user_key:
            raise SimplifiAuthError("the Simpli.fi app key and user key are both required")
        self.api_url = api_url.rstrip("/")
        self.session = session or requests.Session()
        self.session.headers.update(
            {"X-App-Key": app_key, "X-User-Key": user_key, "Content-Type": "application/json", "Accept": "application/json"}
        )
        if user_agent:
            self.session.headers["User-Agent"] = user_agent
        self.interval = 60.0 / max(1, int(requests_per_minute))
        self._sleep = sleep
        self._clock = clock
        self._lock = threading.Lock()
        self._next_at = 0.0
        self.logger = logger
        self.requests = 0

    # --------------------------------------------------------------------------------- basics

    def url(self, path_or_url: str) -> str:
        if path_or_url.startswith(("http://", "https://")):
            return path_or_url
        return f"{self.api_url}/{path_or_url.lstrip('/')}"

    def _pace(self) -> None:
        with self._lock:
            now = self._clock()
            wait = self._next_at - now
            self._next_at = max(now, self._next_at) + self.interval
        if wait > 0:
            self._sleep(wait)

    def request(
        self,
        method: str,
        path_or_url: str,
        *,
        params: dict[str, Any] | None = None,
        body: Any = None,
        stream: str = "",
        organization_id: Any = None,
    ) -> requests.Response:
        """One request, paced, with 429s and server errors tried again. Raises SimplifiError."""
        url = self.url(path_or_url)
        server_errors = 0
        rate_limited = 0
        while True:
            self._pace()
            self.requests += 1
            try:
                response = self.session.request(
                    method, url, params=params, data=None if body is None else json.dumps(body), timeout=TIMEOUT
                )
            except requests.RequestException as exc:
                if server_errors >= len(SERVER_ERROR_WAITS):
                    self._failed(method, url, None, stream, organization_id, type(exc).__name__)
                    raise SimplifiError(f"Simpli.fi didn't answer ({type(exc).__name__})") from None
                self._sleep(SERVER_ERROR_WAITS[server_errors])
                server_errors += 1
                continue
            status = response.status_code
            if status == 429 and rate_limited < MAX_RATE_LIMIT_WAITS:
                rate_limited += 1
                self.logger.warning("Simpli.fi rate limit (429) on %s; waiting %ss", safe_path(url), int(RATE_LIMIT_WAIT))
                self._sleep(RATE_LIMIT_WAIT)
                continue
            if status >= 500 and server_errors < len(SERVER_ERROR_WAITS):
                self._sleep(SERVER_ERROR_WAITS[server_errors])
                server_errors += 1
                continue
            if status >= 400:
                self._failed(method, url, status, stream, organization_id)
                if status in (401, 403):
                    raise SimplifiAuthError(f"Simpli.fi refused the keys (HTTP {status})", status)
                raise SimplifiError(f"Simpli.fi {method} {safe_path(url)} failed: HTTP {status}", status)
            return response

    def _failed(self, method: str, url: str, status: int | None, stream: str, organization_id: Any, error: str = "") -> None:
        line: dict[str, Any] = {"tap": TAP_NAME, "method": method, "path": safe_path(url), "status": status}
        if stream:
            line["stream"] = stream
        if organization_id is not None:
            line["organization_id"] = str(organization_id)
        if error:
            line["error"] = error
        # One line, no traceback: the runner reads the last REQUEST FAILED line.
        self.logger.error("REQUEST FAILED %s", json.dumps(line, sort_keys=True))

    def get_json(self, path_or_url: str, params: dict[str, Any] | None = None, **kw: Any) -> Any:
        return _json(self.request("GET", path_or_url, params=params, **kw))

    def post_json(self, path: str, body: Any, **kw: Any) -> Any:
        return _json(self.request("POST", path, body=body, **kw))

    def put_json(self, path: str, body: Any, **kw: Any) -> Any:
        return _json(self.request("PUT", path, body=body, **kw))

    # --------------------------------------------------------------------------------- paging

    def pages(
        self, path: str, items: str, params: dict[str, Any] | None = None, **kw: Any
    ) -> Iterator[dict[str, Any]]:
        """Every item of a paged list (``items`` names the list in the body)."""
        query = dict(params or {})
        url: str | None = path
        page = int(query.get("page") or 1)
        while url:
            body = self.get_json(url, query, **kw)
            rows = (body or {}).get(items) or []
            yield from (r for r in rows if isinstance(r, dict))
            paging = (body or {}).get("paging") or {}
            nxt = paging.get("next")
            if nxt:
                # The next link carries the whole query already.
                url, query = str(nxt), {}
                continue
            size = int(paging.get("size") or 0)
            total = int(paging.get("total") or 0)
            current = int(paging.get("page") or page)
            if not rows or not size or current * size >= total:
                return
            page = current + 1
            url, query = path, {**(params or {}), "page": page}


def _json(response: requests.Response) -> Any:
    if response.status_code == 204 or not response.content:
        return {}
    try:
        return response.json()
    except ValueError:
        raise SimplifiError(f"Simpli.fi returned no JSON for {safe_path(response.url or '')}", response.status_code) from None
