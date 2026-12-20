"""Turn a finished Spark application into evidence: time, input, shuffle,
spill and task skew per phase and per stage, read from the history server's
REST API (the same numbers the Spark UI shows).

    python kk.py history-ui                          start the history server
    python kk.py stage-report <app-id> --label tuned-full
    python kk.py stage-report latest
    python kk.py stage-report <app-id> --label L --allow-incomplete   (a killed run)

Runs on the host. Writes evidence/stages/<label>.json (raw) and
evidence/stages/<label>.md (the tables used in docs/runtime_report.md).
Phases come from the job groups the pipeline sets (src/kloudkart/runs.py), so
every stage is tied to the step of the run that caused it.

Skew is max / median task time within a stage. 1.0 is perfectly even; above
about 3, one task holds the stage back.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import os
import urllib.error
import urllib.request
from collections import defaultdict
from datetime import datetime
from http import HTTPStatus
from pathlib import Path

# The history server compose.yml starts (python kk.py history-ui); KK_HISTORY_URL
# points elsewhere, for a server on another host or port.
API = os.environ.get("KK_HISTORY_URL", "http://localhost:18080").rstrip("/") + "/api/v1"
ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
from kloudkart.files import write_json_atomic, write_text_atomic  # noqa: E402  (needs the path above)


class ReportUnavailable(RuntimeError):
    """The history server cannot give a complete report for this application."""


def get(path: str):
    with urllib.request.urlopen(f"{API}{path}", timeout=60) as r:
        return json.load(r)


def mb(b) -> str:
    return f"{(b or 0) / 1e6:,.0f}"


CORES = 4   # local[4]: the Spark container's pinned CPU limit


def wait_until_complete(app_id: str, timeout_s: int = 300, unlisted_s: int = 30,
                        allow_incomplete: bool = False) -> dict:
    """The app as the history server has it, once its event log is complete.

    Right after a job ends, the history server still lists the app as
    incomplete (it re-reads event logs every few seconds): its duration is 0
    and its last stages may be missing. A report written then is wrong, so
    wait, and refuse rather than write one if it never completes. An app the
    server does not list within `unlisted_s` is gone (its event log was
    removed), so stop at once rather than wait the full timeout."""
    start = time.time()
    deadline = start + timeout_s
    while True:
        try:
            app = get(f"/applications/{app_id}")
            if app["attempts"][-1].get("completed") or allow_incomplete:
                # allow_incomplete: a killed run never completes; report the stages
                # its event log recorded before the kill (marked as such)
                return app
        except urllib.error.HTTPError as exc:
            if exc.code != HTTPStatus.NOT_FOUND:
                raise
            if time.time() > start + unlisted_s:
                raise ReportUnavailable(f"{app_id} is not on the history server (event log "
                                        "removed?); no report written.") from None
        if time.time() > deadline:
            raise ReportUnavailable(f"{app_id} is still incomplete on the history server after "
                                    f"{timeout_s} s; no report written. Is the job still running?")
        time.sleep(5)


def stage_rows(base: str, stages: list, stage_group: dict) -> list[dict]:
    """One row of timings and bytes per completed stage."""
    rows = []
    for st in stages:
        if st["status"] != "COMPLETE":
            continue
        sid, att = st["stageId"], st["attemptId"]
        try:
            q = get(f"{base}/stages/{sid}/{att}/taskSummary?quantiles=0.5,0.95,1.0")
            rt = q["executorRunTime"]
            skew = (rt[2] / rt[0]) if rt[0] else None
            p50, pmax = rt[0], rt[2]
        except Exception:
            skew, p50, pmax = None, None, None
        sub, comp = st.get("submissionTime"), st.get("completionTime")
        dur = None
        if sub and comp:
            f = "%Y-%m-%dT%H:%M:%S.%fGMT"
            dur = (datetime.strptime(comp, f) - datetime.strptime(sub, f)).total_seconds()
        rows.append({
            "stage": sid, "phase": stage_group.get(sid, "(no phase)"),
            "name": st["name"][:60], "tasks": st["numTasks"], "seconds": dur,
            "input_bytes": st.get("inputBytes", 0), "input_records": st.get("inputRecords", 0),
            "output_bytes": st.get("outputBytes", 0),
            "shuffle_read_bytes": st.get("shuffleReadBytes", 0),
            "shuffle_write_bytes": st.get("shuffleWriteBytes", 0),
            "spill_memory_bytes": st.get("memoryBytesSpilled", 0),
            "spill_disk_bytes": st.get("diskBytesSpilled", 0),
            "task_p50_ms": p50, "task_max_ms": pmax, "skew_max_over_median": skew,
            # Did the stage wait on stragglers? Sum of task run time over
            # (stage wall time x cores). ~1.0 = every core busy to the end, so the
            # skew ratio cost nothing; well below 1 = cores idled behind slow tasks.
            "task_seconds": st.get("executorRunTime", 0) / 1000,
            "cores_busy": (st.get("executorRunTime", 0) / 1000 / (dur * CORES))
                          if dur and dur >= 1 else None,
        })
    return rows


def report_lines(app: dict, app_id: str, label: str, total_s: float, phases: dict,
                 rows: list[dict], top: int) -> list[str]:
    """Render the per-phase and slowest-stage Markdown tables."""
    lines = [f"### {app['name']} `{app_id}` ({label}): {total_s:,.0f} s wall clock", "",
             "Per phase (stage seconds overlap when stages run in parallel):", "",
             "| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |",
             "|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for name, p in phases.items():
        lines.append(f"| {name} | {p['stages']:.0f} | {p['tasks']:.0f} | {p['seconds']:,.0f} | "
                     f"{mb(p['input_bytes'])} | {mb(p['shuffle_write_bytes'])} | "
                     f"{mb(p['shuffle_read_bytes'])} | {mb(p['spill_memory_bytes'])} | "
                     f"{mb(p['spill_disk_bytes'])} |")
    lines += ["", f"Slowest {top} stages:", "",
              "| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |",
              "|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|"]
    for r in sorted(rows, key=lambda r: -(r["seconds"] or 0))[:top]:
        sk = f"{r['skew_max_over_median']:.1f}" if r["skew_max_over_median"] else "-"
        busy = f"{r['cores_busy']:.2f}" if r["cores_busy"] else "-"
        lines.append(f"| {r['stage']} | {r['phase']} | {r['name']} | {r['tasks']} | "
                     f"{(r['seconds'] or 0):,.0f} | {mb(r['input_bytes'])} | "
                     f"{mb(r['shuffle_write_bytes'])} | {mb(r['shuffle_read_bytes'])} | "
                     f"{mb(r['spill_disk_bytes'])} | {r['task_p50_ms']} / {r['task_max_ms']} | {sk} | {busy} |")
    return lines


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("app_id")
    ap.add_argument("--label")
    ap.add_argument("--top", type=int, default=12)
    ap.add_argument("--allow-incomplete", action="store_true",
                    help="report a killed run, whose event log never completes")
    ns = ap.parse_args()
    app_id = ns.app_id
    if app_id == "latest":
        # Completed apps only: a running app (or one whose event log the history
        # server has not finished reading) would give a partial report.
        app_id = get("/applications?status=completed&limit=1")[0]["id"]
    app = wait_until_complete(app_id, allow_incomplete=ns.allow_incomplete)
    attempt = app["attempts"][-1]
    base = f"/applications/{app_id}"
    jobs = get(f"{base}/jobs")
    stages = get(f"{base}/stages?details=false")
    stage_group = {}
    for j in jobs:
        for sid in j.get("stageIds", []):
            stage_group[sid] = j.get("jobGroup") or "(no phase)"

    rows = stage_rows(base, stages, stage_group)

    phases = defaultdict(lambda: defaultdict(float))
    for r in rows:
        p = phases[r["phase"]]
        for k in ("seconds", "input_bytes", "shuffle_read_bytes", "shuffle_write_bytes",
                  "spill_memory_bytes", "spill_disk_bytes", "output_bytes"):
            p[k] += r[k] or 0
        p["stages"] += 1
        p["tasks"] += r["tasks"]

    label = ns.label or app_id
    out = ROOT / "evidence" / "stages"
    out.mkdir(parents=True, exist_ok=True)
    total_s = attempt.get("duration", 0) / 1000
    incomplete = not attempt.get("completed")   # a killed run (--allow-incomplete)
    doc = {"app_id": app_id, "name": app["name"], "duration_s": total_s,
           "incomplete_event_log": incomplete,
           "phases": phases, "stages": rows}
    write_json_atomic(out / f"{label}.json", doc)

    lines = report_lines(app, app_id, label, total_s, phases, rows, ns.top)
    if incomplete:
        lines = [ln.replace(": 0 s wall clock", ": wall clock unknown (run killed)") for ln in lines]
        lines = ["> **Incomplete event log:** this run was killed, so the history server",
                 "> never saw it finish. The tables cover only the stages that completed",
                 "> before the kill; the run's total duration is not known from Spark.", ""] + lines
    write_text_atomic(out / f"{label}.md", "\n".join(lines) + "\n")
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except ReportUnavailable as exc:
        sys.exit(f"stage_report: {exc}")
