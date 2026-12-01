"""Register and inspect the Debezium PostgreSQL connector through its REST API.

The Compose ``debezium-init`` service runs this module after PostgreSQL and
Kafka are healthy, so the CDC connector is never a manual, undocumented step::

    python -m atlasflow.streaming.debezium_client --register \
        --url http://debezium:8083 \
        --config /connectors/debezium/postgres-connector.json
"""
from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any


def _request(
    method: str,
    url: str,
    payload: dict[str, Any] | None = None,
    timeout: float = 15.0,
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


def wait_until_ready(url: str, timeout: float = 180.0) -> None:
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            status, _ = _request("GET", f"{url.rstrip('/')}/connectors", timeout=5)
            if status == 200:
                return
        except Exception as exc:  # noqa: BLE001 - retry loop
            last_error = exc
        time.sleep(2)
    raise RuntimeError(f"Debezium REST API not ready at {url}: {last_error}")


def register(url: str, config_path: str | Path) -> dict[str, Any]:
    """Create the connector, or update its config when it already exists."""
    url = url.rstrip("/")
    payload = json.loads(Path(config_path).read_text(encoding="utf-8"))
    name = payload["name"]
    config = payload["config"]

    wait_until_ready(url)
    status, _ = _request("GET", f"{url}/connectors/{name}")
    if status == 200:
        code, body = _request("PUT", f"{url}/connectors/{name}/config", config)
        action = "updated"
    else:
        code, body = _request("POST", f"{url}/connectors", payload)
        action = "created"
    if code not in {200, 201, 204}:
        raise RuntimeError(f"Debezium rejected the connector ({code}): {body}")

    # Connector startup is asynchronous: wait for RUNNING to make failures loud.
    deadline = time.monotonic() + 120
    last_status: Any = None
    while time.monotonic() < deadline:
        code, last_status = _request("GET", f"{url}/connectors/{name}/status")
        if code == 200 and last_status:
            connector_state = last_status.get("connector", {}).get("state")
            tasks = last_status.get("tasks", [])
            if connector_state == "RUNNING" and all(
                task.get("state") == "RUNNING" for task in tasks
            ):
                return {"action": action, "name": name, "status": last_status}
            if connector_state == "FAILED":
                raise RuntimeError(f"Debezium connector failed: {last_status}")
        time.sleep(2)
    raise RuntimeError(f"Debezium connector did not reach RUNNING: {last_status}")


def connector_status(url: str, name: str = "atlasflow-postgres-connector") -> dict[str, Any]:
    code, body = _request("GET", f"{url.rstrip('/')}/connectors/{name}/status")
    if code != 200:
        raise RuntimeError(f"Connector {name} not found ({code}): {body}")
    return body


def delete(url: str, name: str = "atlasflow-postgres-connector") -> None:
    _request("DELETE", f"{url.rstrip('/')}/connectors/{name}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://localhost:8083")
    parser.add_argument(
        "--config",
        default="connectors/debezium/postgres-connector.json",
    )
    parser.add_argument("--register", action="store_true")
    parser.add_argument("--status", action="store_true")
    parser.add_argument("--delete", action="store_true")
    args = parser.parse_args(argv)

    if args.register:
        result = register(args.url, args.config)
        print(json.dumps(result, indent=2))
    elif args.status:
        print(json.dumps(connector_status(args.url), indent=2))
    elif args.delete:
        delete(args.url)
        print("connector deleted")
    else:
        parser.print_help()
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
