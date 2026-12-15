"""Read the live Spark UI's REST API (port 4040 inside the container)."""

from __future__ import annotations

import json
import urllib.request

UI = "http://localhost:4040/api/v1"


def rest(path: str):
    with urllib.request.urlopen(f"{UI}{path}", timeout=30) as r:
        return json.load(r)


def group_jobs(app_id: str, group: str) -> list[dict]:
    return [j for j in rest(f"/applications/{app_id}/jobs") if j.get("jobGroup") == group]


def group_stages(app_id: str, group: str, status: str | None = None) -> list[dict]:
    ids = {s for j in group_jobs(app_id, group) for s in j["stageIds"]}
    query = f"?status={status}" if status else ""
    return [s for s in rest(f"/applications/{app_id}/stages{query}") if s["stageId"] in ids]
