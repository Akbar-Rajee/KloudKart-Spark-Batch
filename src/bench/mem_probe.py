"""Run a command under the container's memory limit and record what it used.

Used for the Pandas baseline (Adwoa's script on the 2 GB / 2 CPU "laptop") and
the DuckDB alternative. It samples the container's cgroup every 250 ms and
reads the kernel's own peak counter at the end, so the figure is what the OOM
killer saw, not an estimate.

    python mem_probe.py --label pandas-0.05 --out results.jsonl -- python script.py ...

Appends one JSON line: label, exit code (137 = killed for memory), wall
seconds, cgroup peak bytes, sampled peak RSS of the child, the memory limit,
and whether the kernel recorded an OOM kill. The child's output passes
through, so its own progress lines show where it died.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

CG = Path("/sys/fs/cgroup")


def _read(name: str) -> str | None:
    try:
        return (CG / name).read_text().strip()
    except OSError:
        return None


def _events() -> dict[str, int]:
    raw = _read("memory.events") or ""
    return {k: int(v) for k, v in (line.split() for line in raw.splitlines())}


def _rss_tree(pid: int) -> int:
    """RSS of a process and its children, bytes."""
    total = 0
    try:
        kids = Path(f"/proc/{pid}/task/{pid}/children").read_text().split()
        total += int(Path(f"/proc/{pid}/statm").read_text().split()[1]) * os.sysconf("SC_PAGE_SIZE")
        for k in kids:
            total += _rss_tree(int(k))
    except OSError:
        pass
    return total


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--label", required=True)
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument("cmd", nargs=argparse.REMAINDER)
    ns = ap.parse_args()
    cmd = ns.cmd[1:] if ns.cmd and ns.cmd[0] == "--" else ns.cmd

    oom_before = _events().get("oom_kill", 0)
    t0 = time.time()
    child = subprocess.Popen(cmd)
    peak_rss, samples, stop = 0, [], threading.Event()

    def sample():
        nonlocal peak_rss
        while not stop.is_set():
            rss = _rss_tree(child.pid)
            peak_rss = max(peak_rss, rss)
            cur = _read("memory.current")
            samples.append((round(time.time() - t0, 2), rss, int(cur) if cur else None))
            time.sleep(0.25)

    th = threading.Thread(target=sample, daemon=True)
    th.start()
    code = child.wait()
    stop.set()
    th.join()
    secs = time.time() - t0
    events = _events()
    rec = {
        "label": ns.label,
        "cmd": cmd,
        "exit_code": 128 + (-code) if code < 0 else code,
        "seconds": round(secs, 1),
        # memory.peak covers the container's whole life: exact for a fresh
        # `run --rm` container, not for the long-lived Spark container, so the
        # peak of memory.current sampled during this run is recorded as well.
        "cgroup_peak_bytes": int(_read("memory.peak") or 0),
        "cgroup_peak_sampled_bytes": max((c for _, _, c in samples if c), default=0),
        "child_peak_rss_bytes": peak_rss,
        "memory_limit_bytes": _read("memory.max"),
        "cpu_limit": _read("cpu.max"),
        "oom_killed": events.get("oom_kill", 0) > oom_before,
        "timeline": samples[:: max(1, len(samples) // 120)],   # ~120 points for a chart
    }
    ns.out.parent.mkdir(parents=True, exist_ok=True)
    with ns.out.open("a") as f:
        f.write(json.dumps(rec) + "\n")
    print(f"\n[mem_probe] {ns.label}: exit={rec['exit_code']} {rec['seconds']}s "
          f"cgroup peak={rec['cgroup_peak_bytes'] / 2**30:.2f} GiB "
          f"(sampled in run {rec['cgroup_peak_sampled_bytes'] / 2**30:.2f} GiB) "
          f"rss peak={peak_rss / 2**30:.2f} GiB oom_killed={rec['oom_killed']}", flush=True)
    return rec["exit_code"]


if __name__ == "__main__":
    sys.exit(main())
