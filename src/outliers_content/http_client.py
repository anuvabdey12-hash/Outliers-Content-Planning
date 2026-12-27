"""Shared pooled HTTP client with short exponential retries for transient failures."""

from __future__ import annotations

import time
from typing import Any

import httpx

HTTP_CLIENT = httpx.Client(
    limits=httpx.Limits(max_keepalive_connections=10, max_connections=20),
    timeout=httpx.Timeout(connect=5.0, read=15.0, write=15.0, pool=5.0),
)
API_TIMEOUT = httpx.Timeout(connect=5.0, read=15.0, write=15.0, pool=5.0)
LONG_POLL_TIMEOUT = httpx.Timeout(connect=5.0, read=25.0, write=15.0, pool=5.0)
FILE_TIMEOUT = httpx.Timeout(connect=5.0, read=120.0, write=30.0, pool=5.0)


def request_with_retry(
    method: str, url: str, *, timeout: httpx.Timeout | float | None = None,
    attempts: int = 5, **kwargs: Any,
) -> httpx.Response:
    delay = 0.5
    for attempt in range(attempts):
        try:
            if timeout is None:
                response = HTTP_CLIENT.request(method, url, **kwargs)
            else:
                response = HTTP_CLIENT.request(method, url, timeout=timeout, **kwargs)
            if response.status_code != 429 and response.status_code < 500:
                return response
            if attempt == attempts - 1:
                return response
            response.close()
        except httpx.TransportError:
            if attempt == attempts - 1:
                raise
        time.sleep(min(delay, 5.0))
        delay = min(delay * 2, 5.0)
    raise RuntimeError("HTTP request retry loop ended unexpectedly")
