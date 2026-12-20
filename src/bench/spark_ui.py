"""Read the live Spark UI's REST API.

The address is the running application's own (`sc.uiWebUrl`): Spark moves to
4041, 4042, ... when 4040 is taken, and a fixed port would then read another
application's numbers. Call use_app(spark) before the first read;
KK_SPARK_UI_URL overrides it.
"""

from __future__ import annotations

import json
import os
import urllib.request

_ui: dict[str, str] = {}


def use_app(spark) -> str:
    """Point the reads at this Spark application's UI; returns the REST base URL."""
    base = os.environ.get("KK_SPARK_UI_URL") or spark.sparkContext.uiWebUrl
    if not base:
        raise RuntimeError("this Spark application has no UI (spark.ui.enabled=false?)")
    _ui["api"] = f"{base.rstrip('/')}/api/v1"
    return _ui["api"]


def rest(path: str):
    if "api" not in _ui:
        raise RuntimeError("spark_ui.use_app(spark) was not called: no UI address")
    with urllib.request.urlopen(f"{_ui['api']}{path}", timeout=30) as r:
        return json.load(r)


def group_jobs(app_id: str, group: str) -> list[dict]:
    return [j for j in rest(f"/applications/{app_id}/jobs") if j.get("jobGroup") == group]


def group_stages(app_id: str, group: str, status: str | None = None) -> list[dict]:
    ids = {s for j in group_jobs(app_id, group) for s in j["stageIds"]}
    query = f"?status={status}" if status else ""
    return [s for s in rest(f"/applications/{app_id}/stages{query}") if s["stageId"] in ids]
