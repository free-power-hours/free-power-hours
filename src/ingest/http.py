"""Shared HTTP helper: one session, retries with back-off, timeouts.

Secrets in query parameters (ENTSO-E's `securityToken`) are passed as `secret_params`:
their values are masked in everything this module prints or raises, because `requests`
puts the full URL (including the query string) into its error messages.
"""
from __future__ import annotations

import time

import requests

from .config import USER_AGENT

_session = requests.Session()
_session.headers.update({"User-Agent": USER_AGENT})


def _redactor(params: dict | None, secret_params: tuple[str, ...]):
    """Return a function that replaces the values of the secret parameters with ***."""
    secrets = [str(params[k]) for k in secret_params if params and params.get(k)]

    def redact(text: str) -> str:
        for s in secrets:
            text = text.replace(s, "***")
        return text

    return redact


def _get(url: str, params: dict | None, retries: int, timeout: int,
         secret_params: tuple[str, ...] = ()) -> requests.Response:
    """GET with retries; returns the successful response.

    Retries on network errors and 5xx with short exponential back-off.
    On HTTP 429 (rate limit, e.g. Open-Meteo's per-minute limit) it waits 65 s.
    Other 4xx are a bug in our request -> fail immediately (with the start of the body,
    which usually explains the problem).
    """
    redact = _redactor(params, secret_params)
    for attempt in range(1, retries + 1):
        try:
            resp = _session.get(url, params=params, timeout=timeout)
        except (requests.ConnectionError, requests.Timeout) as exc:
            if attempt == retries:
                raise type(exc)(redact(str(exc))) from None   # the message contains the URL
            wait = 2 ** attempt
            print(f"  network error ({redact(str(exc))}); retry {attempt}/{retries - 1} in {wait}s")
            time.sleep(wait)
            continue

        if resp.status_code == 429 or resp.status_code >= 500:
            if attempt < retries:
                wait = 65 if resp.status_code == 429 else 2 ** attempt
                print(f"  HTTP {resp.status_code} ({redact(resp.text[:120])}); retry {attempt}/{retries - 1} in {wait}s")
                time.sleep(wait)
                continue
        if resp.status_code >= 400:
            raise requests.HTTPError(f"HTTP {resp.status_code} from {url}: {redact(resp.text[:300])}")
        return resp
    raise AssertionError("unreachable")


def get_json(url: str, params: dict | None = None, retries: int = 4, timeout: int = 120):
    """GET a URL and return the parsed JSON (see `_get` for the retry rules)."""
    return _get(url, params, retries, timeout).json()


def get_text(url: str, params: dict | None = None, retries: int = 4, timeout: int = 300,
             secret_params: tuple[str, ...] = ()) -> str:
    """GET a URL and return the body as text (e.g. XML). `secret_params` are never printed."""
    return _get(url, params, retries, timeout, secret_params).text
