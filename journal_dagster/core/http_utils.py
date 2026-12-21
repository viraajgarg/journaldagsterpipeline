"""HTTP helpers for the government sites: retries, and atomic .tmp -> final file writes."""
from __future__ import annotations

import logging
import os
import time
from pathlib import Path
from typing import Callable

import requests

log = logging.getLogger(__name__)

BROWSER_HEADERS = {
    "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                   "(KHTML, like Gecko) Chrome/131.0 Safari/537.36"),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-IN,en;q=0.9",
}


def new_session() -> requests.Session:
    s = requests.Session()
    s.headers.update(BROWSER_HEADERS)
    return s


def with_retries(fn: Callable[[], requests.Response], *, retries: int, what: str,
                 logger: logging.Logger | None = None, backoff: float = 5.0,
                 retry_on_status: bool = True) -> requests.Response:
    """Call fn() until it succeeds; retry on timeouts/connection errors (and 5xx/429 when asked).

    `retries` is the number of retries after the first attempt. The final exception is logged
    and re-raised.
    """
    logger = logger or log
    last: Exception | None = None
    for attempt in range(retries + 1):
        try:
            r = fn()
            if retry_on_status and (r.status_code >= 500 or r.status_code == 429):
                raise requests.HTTPError(f"HTTP {r.status_code}", response=r)
            r.raise_for_status()
            return r
        except (requests.Timeout, requests.ConnectionError, requests.HTTPError) as exc:
            last = exc
            status = getattr(getattr(exc, "response", None), "status_code", None)
            if isinstance(exc, requests.HTTPError) and status and status < 500 and status != 429:
                break   # 4xx: retrying will not help
            if attempt < retries:
                wait = min(120.0, backoff * (attempt + 1))
                logger.warning("%s: %s (attempt %d/%d), retrying in %.0fs", what, exc, attempt + 1,
                               retries + 1, wait)
                time.sleep(wait)
    logger.error("%s failed after %d attempt(s): %s", what, retries + 1, last, exc_info=last)
    raise last  # type: ignore[misc]


def write_atomic(target: Path, chunks, tmp_suffix: str = ".tmp",
                 validate: Callable[[Path], bool] | None = None) -> Path:
    """Write to {target}{tmp_suffix}, then rename to target once fully written.

    If writing fails or validate(tmp) is False, the .tmp file is removed and an error raised,
    so a half-written file never appears under the final name.
    """
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(target.name + tmp_suffix)
    try:
        with open(tmp, "wb") as fh:
            for chunk in chunks:
                if chunk:
                    fh.write(chunk)
            fh.flush()
            os.fsync(fh.fileno())
        if validate and not validate(tmp):
            raise ValueError(f"{tmp.name} failed validation (not the expected file type)")
        os.replace(tmp, target)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    return target


def looks_like_pdf(path: Path) -> bool:
    with open(path, "rb") as fh:
        return fh.read(5) == b"%PDF-"
