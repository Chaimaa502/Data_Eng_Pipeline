"""Bootstrap Superset with real Trino/Iceberg datasets and a Gold dashboard.

Run inside the ``superset-init`` service (same image as Superset)::

    python -m atlasflow.orchestration.superset

The script authenticates with the Superset REST API, registers the Trino
database, creates physical datasets on the ``gold`` schema, builds four charts
and assembles the "AtlasFlow Control Tower" dashboard.  It is idempotent: an
existing object is reused instead of duplicated.
"""
from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
from typing import Any

SUPERSET_URL = os.environ.get("ATLASFLOW_SUPERSET_URL", "http://superset:8088").rstrip("/")
SUPERSET_USER = os.environ.get("ATLASFLOW_SUPERSET_USER", "admin")
SUPERSET_PASSWORD = os.environ.get("ATLASFLOW_SUPERSET_PASSWORD", "admin")
TRINO_URI = os.environ.get(
    "ATLASFLOW_SUPERSET_TRINO_URI", "trino://admin@trino:8080/iceberg"
)
DATABASE_NAME = "AtlasFlow Trino"
DASHBOARD_TITLE = "AtlasFlow Control Tower"
DASHBOARD_SLUG = "atlasflow-control-tower"


class SupersetError(RuntimeError):
    pass


class SupersetClient:
    def __init__(self, base_url: str = SUPERSET_URL) -> None:
        self.base_url = base_url.rstrip("/")
        self.token: str | None = None

    def _request(
        self,
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
        *,
        auth: bool = True,
        timeout: float = 60.0,
    ) -> Any:
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        headers = {"Content-Type": "application/json", "Accept": "application/json"}
        if auth and self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        request = urllib.request.Request(
            f"{self.base_url}{path}", data=data, headers=headers, method=method
        )
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                body = response.read().decode("utf-8")
                return json.loads(body) if body else {}
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace")
            raise SupersetError(f"{method} {path} -> HTTP {exc.code}: {body}") from exc

    def wait_until_ready(self, timeout: float = 300.0) -> None:
        deadline = time.monotonic() + timeout
        last: Exception | None = None
        while time.monotonic() < deadline:
            try:
                self._request("GET", "/health", auth=False, timeout=10)
                return
            except Exception as exc:  # noqa: BLE001 - retry loop
                last = exc
                time.sleep(5)
        raise SupersetError(f"Superset not ready at {self.base_url}: {last}")

    def login(self) -> None:
        payload = self._request(
            "POST",
            "/api/v1/security/login",
            {
                "username": SUPERSET_USER,
                "password": SUPERSET_PASSWORD,
                "provider": "db",
                "refresh": True,
            },
            auth=False,
        )
        token = payload.get("access_token")
        if not token:
            raise SupersetError(f"Superset login did not return a token: {payload}")
        self.token = token

    def list(self, path: str, column: str = "result") -> list[dict[str, Any]]:
        payload = self._request("GET", path)
        return list(payload.get(column) or [])

    def create_or_get_database(self) -> int:
        for database in self.list("/api/v1/database/?q=(page_size=100)"):
            if database.get("database_name") == DATABASE_NAME:
                return int(database["id"])
        payload = self._request(
            "POST",
            "/api/v1/database/",
            {
                "database_name": DATABASE_NAME,
                "sqlalchemy_uri": TRINO_URI,
                "expose_in_sqllab": True,
                "allow_run_async": False,
                "allow_ctas": False,
                "allow_cvas": False,
                "allow_dml": False,
            },
        )
        return int(payload["id"])

    def create_or_get_dataset(
        self, database_id: int, table_name: str, schema: str = "gold"
    ) -> int:
        query = (
            "/api/v1/dataset/?q=(page_size=100&filters:0:col=table_name"
            f":filters:0:opr=eq:filters:0:value={table_name})"
        )
        for dataset in self.list(query):
            if dataset.get("table_name") == table_name:
                return int(dataset["id"])
        payload = self._request(
            "POST",
            "/api/v1/dataset/",
            {
                "database": database_id,
                "schema": schema,
                "table_name": table_name,
            },
        )
        return int(payload["id"])

    def create_or_get_chart(
        self,
        name: str,
        dataset_id: int,
        viz_type: str,
        params: dict[str, Any],
    ) -> int:
        for chart in self.list("/api/v1/chart/?q=(page_size=100)"):
            if chart.get("slice_name") == name:
                return int(chart["id"])
        body = {
            "slice_name": name,
            "datasource_id": dataset_id,
            "datasource_type": "table",
            "viz_type": viz_type,
            "params": json.dumps(params),
        }
        payload = self._request("POST", "/api/v1/chart/", body)
        return int(payload["id"])

    def create_or_get_dashboard(self) -> int:
        for dashboard in self.list("/api/v1/dashboard/?q=(page_size=100)"):
            if dashboard.get("dashboard_title") == DASHBOARD_TITLE:
                return int(dashboard["id"])
        payload = self._request(
            "POST",
            "/api/v1/dashboard/",
            {"dashboard_title": DASHBOARD_TITLE, "slug": DASHBOARD_SLUG},
        )
        return int(payload["id"])

    def update_dashboard_layout(self, dashboard_id: int, charts: list[dict[str, Any]]) -> None:
        rows: dict[str, Any] = {}
        chart_nodes: dict[str, Any] = {}
        row_ids: list[str] = []
        for index, chart in enumerate(charts):
            row_id = f"ROW-{index // 2 + 1}"
            if row_id not in rows:
                row_ids.append(row_id)
                rows[row_id] = {
                    "type": "ROW",
                    "id": row_id,
                    "children": [],
                    "parents": ["GRID_ID"],
                    "meta": {"background": "BACKGROUND_TRANSPARENT"},
                }
            node_id = f"CHART-{chart['id']}"
            rows[row_id]["children"].append(node_id)
            chart_nodes[node_id] = {
                "type": "CHART",
                "id": node_id,
                "children": [],
                "parents": [row_id],
                "meta": {
                    "chartId": chart["id"],
                    "width": 6,
                    "height": 50,
                    "sliceName": chart["name"],
                },
            }
        position = {
            "DASHBOARD_VERSION_KEY": "v2",
            "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
            "GRID_ID": {
                "type": "GRID",
                "id": "GRID_ID",
                "children": row_ids,
                "parents": ["ROOT_ID"],
            },
            **rows,
            **chart_nodes,
        }
        self._request(
            "PUT",
            f"/api/v1/dashboard/{dashboard_id}",
            {
                "position_json": json.dumps(position),
                "json_metadata": json.dumps({"chart_configuration": {}}),
            },
        )


def _params(dataset_id: int, viz_type: str, **extra: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "datasource": f"{dataset_id}__table",
        "viz_type": viz_type,
        "adhoc_filters": [],
        "row_limit": 100,
    }
    base.update(extra)
    return base


def bootstrap(client: SupersetClient | None = None) -> dict[str, Any]:
    client = client or SupersetClient()
    client.wait_until_ready()
    client.login()
    database_id = client.create_or_get_database()

    fact = client.create_or_get_dataset(database_id, "shipment_control_tower")
    performance = client.create_or_get_dataset(database_id, "delivery_performance")
    predictions = client.create_or_get_dataset(database_id, "ml_predictions")

    charts = [
        {
            "name": "Shipments by risk level",
            "dataset": fact,
            "viz_type": "pie",
            "params": _params(
                fact, "pie", groupby=["risk_level"], metric="count", row_limit=10
            ),
        },
        {
            "name": "Top carriers by late rate",
            "dataset": performance,
            "viz_type": "table",
            "params": _params(
                performance,
                "table",
                all_columns=[
                    "carrier_name",
                    "warehouse_region",
                    "shipments",
                    "late_shipments",
                    "late_rate",
                ],
                order_by=["late_rate", False],
                row_limit=20,
            ),
        },
        {
            "name": "Shipments by region",
            "dataset": performance,
            "viz_type": "bar",
            "params": _params(
                performance,
                "bar",
                groupby=["warehouse_region"],
                metrics=["count"],
                row_limit=20,
            ),
        },
        {
            "name": "Scored shipments",
            "dataset": predictions,
            "viz_type": "big_number",
            "params": _params(predictions, "big_number", metric="count"),
        },
    ]

    created = []
    for chart in charts:
        chart_id = client.create_or_get_chart(
            chart["name"], chart["dataset"], chart["viz_type"], chart["params"]
        )
        created.append({"id": chart_id, "name": chart["name"]})

    dashboard_id = client.create_or_get_dashboard()
    client.update_dashboard_layout(dashboard_id, created)
    return {
        "database_id": database_id,
        "datasets": {"fact": fact, "performance": performance, "predictions": predictions},
        "charts": created,
        "dashboard_id": dashboard_id,
        "url": f"{client.base_url}/superset/dashboard/{DASHBOARD_SLUG}/",
    }


def main() -> int:
    result = bootstrap()
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
