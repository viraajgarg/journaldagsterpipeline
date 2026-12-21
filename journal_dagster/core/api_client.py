"""Client for the local design API (http://localhost:8000/api/v1).

The API authenticates with an access_token cookie that /login sets as a Secure cookie;
a cookie jar will not send that back over plain http://localhost, so the token is read
from Set-Cookie and sent by hand (same approach as pdf2Image/generate_image_sql.py).
Credentials: JOURNAL_API_EMAIL and JOURNAL_API_PASSWORD environment variables.
"""
from __future__ import annotations

import json
import logging
import os
import threading
import time
from datetime import datetime
from pathlib import Path

import requests

from .config import settings, tz

log = logging.getLogger(__name__)


class ApiError(RuntimeError):
    def __init__(self, message: str, status: int | None = None):
        super().__init__(message)
        self.status = status


class DesignApi:
    def __init__(self, base_url: str | None = None):
        cfg = settings()["api"]
        self.base = (base_url or cfg["base_url"]).rstrip("/")
        self.timeout = cfg.get("timeout_seconds", 300)
        self.retries = cfg.get("retries", 3)
        self.email = os.environ.get("JOURNAL_API_EMAIL", "")
        self.password = os.environ.get("JOURNAL_API_PASSWORD", "")
        self._token = ""
        self._lock = threading.Lock()
        self.session = requests.Session()

    # ------------------------------------------------------------------ auth
    def login(self) -> None:
        if not (self.email and self.password):
            log.warning("JOURNAL_API_EMAIL / JOURNAL_API_PASSWORD not set; calling the API without a token")
            return
        with self._lock:
            r = self.session.post(f"{self.base}/login", json={"email": self.email, "password": self.password},
                                  timeout=60)
            if r.status_code >= 400:
                raise ApiError(f"Login failed: HTTP {r.status_code}")
            token = r.cookies.get("access_token") or ""
            if not token:
                for header in r.raw.headers.getlist("Set-Cookie"):
                    name, _, rest = header.partition("=")
                    if name.strip() == "access_token":
                        token = rest.split(";", 1)[0]
            if not token:
                raise ApiError("Login gave no access_token cookie")
            self._token = token

    def _cookies(self) -> dict:
        return {"access_token": self._token} if self._token else {}

    def request(self, method: str, path: str, files_factory=None, **kw) -> requests.Response:
        """Request with re-login on 401/403 and retries on connection errors / 5xx.

        files_factory builds the multipart body again for every attempt (file handles
        and bytes cannot be reused once sent).
        """
        if not self._token and self.email:
            self.login()
        url = f"{self.base}{path}"
        last: Exception | None = None
        relogged = False
        for attempt in range(1, self.retries + 2):
            kwargs = dict(kw)
            if files_factory:
                kwargs["files"] = files_factory()
            try:
                r = self.session.request(method, url, cookies=self._cookies(), timeout=self.timeout, **kwargs)
            except (requests.ConnectionError, requests.Timeout) as exc:
                last = exc
                log.warning("%s %s failed (attempt %d): %s", method, path, attempt, exc)
                time.sleep(min(30, 3 * attempt))
                continue
            if r.status_code in (401, 403) and not relogged and self.email:
                relogged = True
                self.login()
                continue
            if r.status_code >= 500 and attempt <= self.retries:
                last = ApiError(f"HTTP {r.status_code}: {r.text[:300]}")
                log.warning("%s %s -> HTTP %d (attempt %d)", method, path, r.status_code, attempt)
                time.sleep(min(30, 3 * attempt))
                continue
            if r.status_code >= 400:
                raise ApiError(f"{method} {path} -> HTTP {r.status_code}: {r.text[:500]}", r.status_code)
            return r
        raise ApiError(f"{method} {path} failed after retries: {last}")

    # ------------------------------------------------------------------ jobs
    @staticmethod
    def now_iso() -> str:
        return datetime.now(tz()).isoformat(timespec="seconds")

    def create_job(self, job_name: str, journal_num: str, publication_date) -> int | None:
        body = {"job_name": job_name, "start_time": self.now_iso(), "journal_num": journal_num,
                "publication_date": publication_date.isoformat(), "job_status": "STARTED"}
        r = self.request("POST", "/job/journal", json=body)
        data = r.json() if r.content else {}
        return data.get("id")

    def update_job(self, job_id: int, status: str) -> None:
        self.request("PUT", "/job/journal", json={"id": job_id, "job_status": status, "end_time": self.now_iso()})

    # --------------------------------------------------------------- designs
    def design_exists(self, design_num_id: str) -> bool:
        try:
            r = self.request("GET", f"/designs/{design_num_id}")
            return bool(r.content and r.json())
        except ApiError as exc:
            if exc.status in (404, 422):
                return False
            raise

    def create_design(self, data: dict, images: list[Path]) -> dict:
        def files():
            out = [("data", (None, json.dumps(data), "application/json"))]
            for p in images:
                out.append(("images", (p.name, p.read_bytes(), _mime(p))))
            return out
        r = self.request("POST", "/designs", files_factory=files)
        return r.json() if r.content else {}

    def _embedding(self, kind: str, image: Path, name: str, metadata: dict) -> dict:
        def files():
            return [("image", (image.name, image.read_bytes(), _mime(image))),
                    ("name", (None, name)),
                    ("metadata_json", (None, json.dumps(metadata)))]
        r = self.request("POST", f"/embeddings/{kind}", files_factory=files)
        return r.json() if r.content else {}

    def dino_embedding(self, image: Path, name: str, metadata: dict) -> dict:
        return self._embedding("dino", image, name, metadata)          # DinoV3 B16

    def premium_embedding(self, image: Path, name: str, metadata: dict) -> dict:
        return self._embedding("premium", image, name, metadata)       # DinoV3 L16

    def siglip_embedding(self, design_num_id: str) -> dict:
        r = self.request("POST", f"/embeddings/siglip/{design_num_id}")  # SigLIP v2
        return r.json() if r.content else {}


def _mime(p: Path) -> str:
    return {".png": "image/png", ".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".gif": "image/gif",
            ".bmp": "image/bmp", ".webp": "image/webp"}.get(p.suffix.lower(), "application/octet-stream")
