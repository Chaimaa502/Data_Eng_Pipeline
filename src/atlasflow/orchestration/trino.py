"""Minimal, dependency-free Trino REST client.

Trino's protocol is a sequence of ``nextUri`` links: POST a statement, then GET
each ``nextUri`` until the response has no ``nextUri``.  This module implements
exactly that, with retries for transient network errors and structured errors
that include the Trino error name/message.

Environment variables
---------------------
``ATLASFLOW_TRINO_URL``
    Base URL (default ``http://trino:8080`` inside Compose,
    ``http://127.0.0.1:8080`` on the host).
``ATLASFLOW_TRINO_USER``
    Trino user header (default ``admin``).
"""
from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
from typing import Any


class TrinoError(RuntimeError):
    """Raised when Trino rejects a statement or returns a protocol error."""

    def __init__(self, message: str, *, sql: str | None = None, payload: Any = None) -> None:
        self.sql = sql
        self.payload = payload
        super().__init__(message)


def _default_url() -> str:
    return os.environ.get("ATLASFLOW_TRINO_URL", "http://trino:8080").rstrip("/")


class TrinoClient:
    """Execute SQL against Trino and return rows as dictionaries."""

    def __init__(
        self,
        base_url: str | None = None,
        user: str | None = None,
        *,
        timeout: float = 120.0,
        max_attempts: int = 3,
    ) -> None:
        self.base_url = (base_url or _default_url()).rstrip("/")
        self.user = user or os.environ.get("ATLASFLOW_TRINO_USER", "admin")
        self.timeout = timeout
        self.max_attempts = max_attempts

    # ------------------------------------------------------------------ HTTP
    def _request(self, method: str, url: str, body: bytes | None = None) -> dict[str, Any]:
        headers = {
            "X-Trino-User": self.user,
            "Accept": "application/json",
        }
        if body is not None:
            headers["Content-Type"] = "text/plain; charset=utf-8"
        request = urllib.request.Request(url, data=body, headers=headers, method=method)
        with urllib.request.urlopen(request, timeout=self.timeout) as response:
            raw = response.read().decode("utf-8")
        return json.loads(raw) if raw else {}

    def _raise_for_error(self, payload: dict[str, Any], sql: str) -> None:
        error = payload.get("error")
        if not error:
            return
        name = error.get("errorName") or error.get("errorType") or "TRINO_ERROR"
        message = error.get("message") or "unknown Trino error"
        raise TrinoError(f"{name}: {message}", sql=sql, payload=payload)

    # ------------------------------------------------------------------ query
    def query(self, sql: str) -> list[dict[str, Any]]:
        """Run a statement and accumulate every result page."""
        last_error: Exception | None = None
        for attempt in range(1, self.max_attempts + 1):
            try:
                payload = self._request(
                    "POST",
                    f"{self.base_url}/v1/statement",
                    sql.encode("utf-8"),
                )
                columns: list[str] = []
                rows: list[dict[str, Any]] = []
                while True:
                    self._raise_for_error(payload, sql)
                    if not columns:
                        columns = [
                            column.get("name", f"col_{index}")
                            for index, column in enumerate(payload.get("columns") or [])
                        ]
                    for data_row in payload.get("data") or []:
                        rows.append(dict(zip(columns, data_row)))
                    next_uri = payload.get("nextUri")
                    if not next_uri:
                        break
                    payload = self._request("GET", next_uri)
                return rows
            except TrinoError:
                raise
            except (urllib.error.URLError, TimeoutError, ConnectionError) as exc:
                last_error = exc
                if attempt == self.max_attempts:
                    break
                time.sleep(min(2.0 * attempt, 10.0))
        raise TrinoError(f"Trino unreachable at {self.base_url}: {last_error}", sql=sql)

    def execute(self, sql: str) -> None:
        """Run a DDL/DML statement and discard the (empty) result set."""
        self.query(sql)

    def scalar(self, sql: str) -> Any:
        rows = self.query(sql)
        if not rows:
            return None
        return next(iter(rows[0].values()))

    def ping(self) -> bool:
        try:
            return int(self.scalar("SELECT 1") or 0) == 1
        except Exception:
            return False


def trino_client(base_url: str | None = None) -> TrinoClient:
    """Factory used by the DAGs so the URL is resolved at task runtime."""
    return TrinoClient(base_url=base_url)
