"""HTTP clients for the Flink REST API and the Flink SQL Gateway.

The submitter never shells out to ``docker`` or ``flink``: it talks to the same
public REST APIs the Flink Web UI uses.  That keeps job submission observable
and testable from Python (host, Airflow container or the flink-supervisor).
"""
from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote


class FlinkError(RuntimeError):
    """Raised when Flink returns an error instead of silently failing."""


def _request(
    method: str,
    url: str,
    payload: dict[str, Any] | None = None,
    timeout: float = 30.0,
) -> tuple[int, Any]:
    data = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            body = response.read().decode("utf-8")
            return response.status, json.loads(body) if body else None
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        try:
            parsed = json.loads(body) if body else None
        except json.JSONDecodeError:
            parsed = body
        return exc.code, parsed


@dataclass(frozen=True)
class OperationResult:
    handle: str
    status: str
    detail: Any = None

    @property
    def succeeded(self) -> bool:
        return self.status in {"FINISHED", "RUNNING"}


class FlinkRestClient:
    def __init__(self, base_url: str | None = None, timeout: float = 15.0):
        self.base_url = (
            base_url
            or os.environ.get("ATLASFLOW_FLINK_REST", "http://localhost:8081")
        ).rstrip("/")
        self.timeout = timeout

    def _get(self, path: str) -> Any:
        code, body = _request("GET", f"{self.base_url}{path}", timeout=self.timeout)
        if code != 200:
            raise FlinkError(f"Flink REST GET {path} failed ({code}): {body}")
        return body

    def _post(self, path: str) -> Any:
        code, body = _request("POST", f"{self.base_url}{path}", timeout=self.timeout)
        if code not in {200, 202}:
            raise FlinkError(f"Flink REST POST {path} failed ({code}): {body}")
        return body

    def overview(self) -> dict[str, Any]:
        return self._get("/overview")

    def jobs(self) -> list[dict[str, Any]]:
        return list((self._get("/jobs/overview") or {}).get("jobs", []))

    def job(self, job_id: str) -> dict[str, Any]:
        return self._get(f"/jobs/{quote(job_id, safe='')}")

    def cancel(self, job_id: str) -> Any:
        return self._post(f"/jobs/{quote(job_id, safe='')}/cancel")

    def wait(self, job_id: str, timeout: float = 120.0) -> dict[str, Any]:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            job = self.job(job_id)
            state = job.get("state")
            if state in {"FINISHED", "FAILED", "CANCELED", "CANCELLED"}:
                return job
            time.sleep(2)
        raise FlinkError(f"Flink job {job_id} did not finish within {timeout}s")


class FlinkSqlGateway:
    def __init__(self, base_url: str | None = None, timeout: float = 60.0):
        self.base_url = (
            base_url
            or os.environ.get("ATLASFLOW_FLINK_SQL_GATEWAY", "http://localhost:8082")
        ).rstrip("/")
        self.timeout = timeout
        self.sessions: dict[str, str] = {}

    def _call(
        self,
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
        timeout: float | None = None,
    ) -> Any:
        code, body = _request(
            method,
            f"{self.base_url}{path}",
            payload=payload,
            timeout=timeout or self.timeout,
        )
        if code not in {200, 201, 202}:
            raise FlinkError(f"SQL Gateway {method} {path} failed ({code}): {body}")
        return body

    def open_session(self, properties: dict[str, str] | None = None) -> str:
        payload = self._call("POST", "/v1/sessions", {"properties": properties or {}})
        handle = payload.get("sessionHandle") if isinstance(payload, dict) else None
        if not handle:
            raise FlinkError(f"SQL Gateway did not return a session handle: {payload}")
        self.sessions[handle] = handle
        return handle

    def close_session(self, session: str) -> None:
        try:
            self._call("DELETE", f"/v1/sessions/{quote(session, safe='')}")
        finally:
            self.sessions.pop(session, None)

    def submit(self, session: str, statement: str) -> str:
        payload = self._call(
            "POST",
            f"/v1/sessions/{quote(session, safe='')}/statements",
            {"statement": statement},
        )
        handle = payload.get("operationHandle") if isinstance(payload, dict) else None
        if not handle:
            raise FlinkError(f"SQL Gateway did not return an operation handle: {payload}")
        return handle

    def status(self, session: str, handle: str) -> dict[str, Any]:
        return self._call(
            "GET",
            f"/v1/sessions/{quote(session, safe='')}/operations/{quote(handle, safe='')}/status",
        )

    def results(self, session: str, handle: str, token: int = 0) -> Any:
        return self._call(
            "GET",
            f"/v1/sessions/{quote(session, safe='')}/operations/{quote(handle, safe='')}"
            f"/result/{token}?rowFormat=JSON",
        )

    def run(
        self,
        session: str,
        statement: str,
        expect_streaming: bool = False,
        wait_seconds: float = 60.0,
    ) -> OperationResult:
        # In the v1 SQL Gateway the POST on /statements both registers and
        # executes the statement; there is no separate /execute endpoint.
        handle = self.submit(session, statement)
        deadline = time.monotonic() + wait_seconds
        last: dict[str, Any] = {}
        while time.monotonic() < deadline:
            last = self.status(session, handle)
            status = str(last.get("status", "UNKNOWN"))
            if status == "ERROR":
                detail: Any = last
                try:
                    detail = self.results(session, handle)
                except Exception:  # noqa: BLE001 - keep the original status
                    pass
                raise FlinkError(
                    f"Statement failed: {statement[:200]}\n"
                    f"{json.dumps(detail, indent=2, default=str)[:4000]}"
                )
            if expect_streaming and status == "RUNNING":
                return OperationResult(handle=handle, status=status, detail=last)
            if status == "FINISHED":
                return OperationResult(handle=handle, status=status, detail=last)
            time.sleep(1)
        if expect_streaming:
            return OperationResult(handle=handle, status="RUNNING", detail=last)
        raise FlinkError(
            f"Statement did not finish in {wait_seconds}s: {statement[:200]}\n"
            f"{json.dumps(last, indent=2)[:2000]}"
        )

    def run_script(
        self,
        session: str,
        script: str,
        expect_streaming: bool = False,
    ) -> list[OperationResult]:
        from .flink_sql import split_statements

        results: list[OperationResult] = []
        created_catalogs: set[str] = set()
        for statement in split_statements(script):
            joined = statement.strip()
            if not joined:
                continue
            upper = joined.upper()
            is_insert = upper.startswith("INSERT")

            # Several SQL files each begin with CREATE CATALOG. A SQL Gateway
            # session only accepts the declaration once, so later occurrences
            # are skipped (and a catalog that already exists is reused).
            if upper.startswith("CREATE CATALOG"):
                tokens = joined.split()
                name = next(
                    (
                        token
                        for token in tokens[2:]
                        if token.upper() not in {"IF", "NOT", "EXISTS", "WITH"}
                    ),
                    "",
                )
                if name in created_catalogs or self._catalog_exists(session, name):
                    created_catalogs.add(name)
                    results.append(
                        OperationResult(handle="", status="SKIPPED", detail=name)
                    )
                    continue
                try:
                    results.append(
                        self.run(session, joined, wait_seconds=300.0)
                    )
                    created_catalogs.add(name)
                except FlinkError:
                    if self._catalog_exists(session, name):
                        created_catalogs.add(name)
                        results.append(
                            OperationResult(handle="", status="SKIPPED", detail=name)
                        )
                        continue
                    raise
                continue

            streaming_insert = expect_streaming and is_insert
            try:
                results.append(
                    self.run(
                        session,
                        joined,
                        expect_streaming=streaming_insert,
                        wait_seconds=30.0 if streaming_insert else 300.0,
                    )
                )
            except FlinkError as exc:
                # Defence in depth: re-declaring an existing catalog is not an
                # error for an idempotent submission pipeline.
                if "already exists" in str(exc).lower():
                    results.append(
                        OperationResult(handle="", status="SKIPPED", detail=str(exc))
                    )
                    continue
                raise
        return results

    def _catalog_exists(self, session: str, name: str) -> bool:
        if not name:
            return False
        try:
            self.run(session, f"USE CATALOG {name}", wait_seconds=30.0)
            return True
        except FlinkError:
            return False
