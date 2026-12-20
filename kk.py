"""KloudKart command runner. Every command runs inside the Docker containers
with their fixed limits (Spark 4 CPU / 6 GB, laptop 2 CPU / 2 GB).

Needs only Python 3.10+ and Docker. Works the same on Windows, macOS and Linux.

    python kk.py help                    list the commands
    python kk.py up                      start Jupyter and Spark
    python kk.py generate                full two-year history
    python kk.py rebuild                 full rebuild of the curated tables and marts
    python kk.py month 2025-11           reprocess one month
    python kk.py status                  did the last run finish? what is published?

Two global options go before the command:

    --data NAME   dataset folder under /home/jovyan/data (default: history)
    --env NAME    table environment: prod, dev or bench (default: prod)

    python kk.py --data dev --env dev rebuild     build the 2 % copy into dev_* tables

Anything after a Spark command is passed to the job, for example
`python kk.py rebuild --profile default` or `python kk.py rollback --help`.
"""

from __future__ import annotations

import glob
import json
import os
import shlex
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
OPTION_AND_VALUE = 2   # a global option is followed by its value
DATASET_ARG = 2        # duckdb BOX REPLICAS DATASET: the dataset is the third argument
WORK = "/home/jovyan/work"
DATA = "/home/jovyan/data"

# Commands that run src/main.py through spark-submit (the job reads its own options).
SPARK_JOBS = {
    "rebuild": "full rebuild from the raw exports",
    "month": "reprocess one month: month YYYY-MM",
    "verify-month": "reprocess one month and prove it equals the full rebuild",
    "migrate": "apply pending table migrations",
    "maintain": "compaction, snapshot expiry, orphan file clean-up",
    "iceberg-evidence": "history, schema and partition evolution, time travel, disk (checked)",
    "status": "last runs, published state, checks (--reconciliation for the monthly table)",
    "rollback": "move tables back: --to-run RUN_ID | --tag TAG --tables ...",
    "profile": "measure the data defects on the raw exports",
    "impact": "what each data problem would cost the promotion figures",
    "layout": "file layout tests",
    "partition-evolution": "M006 replayed on a copy: yearly and monthly files side by side",
    "skew": "hot-product skew test",
    "scale": "events phase at N times the volume: --replicas 3 [--scope YYYY-MM]",
}

OTHER = {
    "up": "start Jupyter and Spark",
    "down": "stop the containers (data volumes are kept)",
    "ps": "show the containers",
    "shell": "open a shell in the Spark container",
    "history-ui": "start the Spark history server on http://localhost:18080",
    "generate": "generate data: generate [history | dev | 0.01 0.05 ...]",
    "deps": "install pytest and duckdb into .pylibs (needed by test and duckdb)",
    "clean-scratch": "remove Spark scratch folders a killed job left in /tmp (refuses while Spark runs)",
    "test": "run the unit tests",
    "baseline": "Pandas script on the 2 GB laptop: baseline [datasets...]",
    "duckdb": "DuckDB alternative: duckdb [laptop | spark] [replicas] [dataset] [compacted]",
    "compact": "merge the clickstream's raw files, one per arrival folder: compact [dataset]",
    "tuning": "tuning ladder on the scale_0.1 copy in the bench environment",
    "compare-promo": "DuckDB's promotion table vs Spark's published one: compare-promo CSV",
    "replicate": ("stored N-times copy of a dataset, with manifest and checksums: replicate N [DATASET]"
                  " [--manifest-only]"),
    "stage-report": ("stage timings from the history server: stage-report APP_ID|latest [--label L]"
                     " [--allow-incomplete: a killed run]"),
}

PANDAS_LADDER = ["scale_0.01", "dev", "scale_0.03", "scale_0.05", "scale_0.1", "history"]
CONTAINER_PYTHONPATH = (f"{WORK}/src:{WORK}/.pylibs:$SPARK_HOME/python:"
                        "$(ls $SPARK_HOME/python/lib/py4j-*.zip)")


class Failed(Exception):
    pass


# --------------------------------------------------------------- helpers
def compose(*args: str, check: bool = True) -> int:
    code = subprocess.call(["docker", "compose", *args], cwd=ROOT)
    if check and code != 0:
        raise Failed(f"docker compose {args[0]} exited with {code}")
    return code


def read_env() -> dict[str, str]:
    path = ROOT / ".env"
    if not path.exists():
        raise Failed(".env not found. Copy .env.example to .env and fill in COHORT "
                     "and JUPYTER_TOKEN.")
    values = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            values[key.strip()] = value.strip().strip("'\"")
    return values


def arena_env() -> list[str]:
    """`-e MALLOC_ARENA_MAX=2` for every command that starts Spark.

    glibc otherwise gives each busy thread its own malloc arena, and Java's
    memory outside the heap grows with them until the 6 GB container kills the
    job (runtime report section 5). Applies to the Java driver and the Python
    driver alike; the container limits are unchanged. KK_MALLOC_ARENA_MAX
    overrides it for a measurement only; the memory guard then refuses a
    pipeline run unless --conf spark.kk.memory_guards=off is given.
    """
    return ["-e", f"MALLOC_ARENA_MAX={os.environ.get('KK_MALLOC_ARENA_MAX', '2')}"]


def spark_submit(data: str, env: str, job_args: list[str], check: bool = True) -> int:
    return compose("exec", "-T", *arena_env(),
                   "-e", f"KK_DATA_ROOT={DATA}/{data}", "-e", f"KK_ENV={env}",
                   "spark", "spark-submit", f"{WORK}/src/main.py", *job_args, check=check)


def in_spark(script: str, check: bool = True) -> int:
    """Run a bash line in the Spark container from the project folder."""
    return compose("exec", "-T", *arena_env(), "-w", WORK, "spark", "bash", "-c", script,
                   check=check)


def in_laptop(script: str, check: bool = True) -> int:
    """Run a bash line in the 2 GB / 2 CPU laptop container."""
    return compose("--profile", "baseline", "run", "--rm", "--entrypoint", "bash",
                   "pandas", "-c", script, check=check)


# -------------------------------------------------------------- commands
def cmd_generate(rest: list[str]) -> None:
    """history (default), dev (2 % copy) or one or more scale factors."""
    if not read_env().get("COHORT"):
        raise Failed("COHORT is empty in .env")
    targets = rest or ["history"]
    for t in targets:
        if t == "history":
            name, scale = "history", ""
        elif t == "dev":
            name, scale = "dev", "--scale 0.02"
        else:
            name, scale = f"scale_{t}", f"--scale {t}"
        print(f"=== generate {name}")
        # Same cohort and scale give the same bytes, so an existing copy is kept.
        in_spark(f'test -d {DATA}/{name} || python {WORK}/resources/starter-bundle/generate_history.py '
                 f'--cohort "$COHORT" --out {DATA}/{name} {scale}')


def cmd_clean_scratch(rest: list[str]) -> None:
    """Remove Spark scratch folders a killed job left in the container's /tmp.

    A JVM that exits normally deletes its blockmgr-*/spark-* folders; a killed
    one (SIGKILL, OOM) cannot. They hold shuffle and spill files, gigabytes
    after a kill late in a rebuild. Refuses while any Spark JVM runs (a build,
    or a notebook session), because then the folders may be live."""
    in_spark(
        "if pgrep -f [o]rg.apache.spark.deploy.SparkSubmit >/dev/null; then "
        "echo 'a Spark JVM is running (pgrep -af SparkSubmit): nothing removed'; exit 1; fi; "
        "set -- /tmp/blockmgr-* /tmp/spark-*; [ -e \"$1\" ] || { echo 'nothing to remove'; exit 0; }; "
        "du -sm \"$@\" | awk '{s+=$1; print} END {print s \" MB in total, removing\"}'; "
        "rm -rf \"$@\" && echo removed")


def cmd_deps(rest: list[str]) -> None:
    # Not in the image: installed once into ./.pylibs (ignored by Git).
    # The versions are pinned in requirements.txt, the only place they are set.
    in_spark(f"pip install -q --target {WORK}/.pylibs -r {WORK}/requirements.txt")


def cmd_test(rest: list[str]) -> None:
    in_spark(f"PYTHONPATH={CONTAINER_PYTHONPATH} python -m pytest -q -p no:cacheprovider "
             f"tests {' '.join(rest)}")


def cmd_baseline(rest: list[str]) -> None:
    """Adwoa's Pandas script at growing scales, under the kernel's memory counter."""
    out = f"{WORK}/evidence/baseline"
    for ds in rest or PANDAS_LADDER:
        print(f"=== pandas baseline on {ds}")
        code = in_laptop(
            f"python {WORK}/src/bench/mem_probe.py --label pandas:{ds} --out {out}/pandas.jsonl "
            f"-- python {WORK}/resources/starter-bundle/analyst_promo_report.py --data {DATA}/{ds} "
            f"--out {out}/report_{ds}.csv", check=False)
        print(f"exit code: {code}")


def cmd_duckdb(rest: list[str]) -> None:
    """DuckDB on the laptop limits or the Spark limits. Never run it while a
    Spark job is running: they would share the host's memory."""
    box = rest[0] if rest else "laptop"
    replicas = rest[1] if len(rest) > 1 else "1"
    dataset = rest[DATASET_ARG] if len(rest) > DATASET_ARG else "history"   # e.g. dev, scale_0.25
    compacted = rest[3:4] == ["compacted"]   # read `compact`'s output instead of the raw files
    if box not in ("laptop", "spark") or rest[3:] not in ([], ["compacted"]):
        raise Failed("usage: duckdb [laptop | spark] [replicas] [dataset] [compacted]")
    mem = os.environ.get("KK_DUCKDB_MEM", "1500MB" if box == "laptop" else "5GB")
    threads = 2 if box == "laptop" else 4
    # Cap on DuckDB's spill files: fail rather than fill the disk. The full history
    # needs more than 8 GB (KK_DUCKDB_SPILL=40GB was used on 18 December).
    spill = os.environ.get("KK_DUCKDB_SPILL", "8GB")
    line = (f"PYTHONPATH={CONTAINER_PYTHONPATH} python {WORK}/src/bench/mem_probe.py "
            f"--label duckdb:{box}:{dataset}{':compacted' if compacted else ''}:{replicas}x:{mem} "
            f"--out {WORK}/evidence/baseline/single_machine.jsonl -- "
            f"python {WORK}/src/bench/duckdb_pipeline.py --data {DATA}/{dataset} "
            f"--out {WORK}/scratch/duckdb_{box}_{dataset}_{replicas}x{'_compacted' if compacted else ''} "
            f"--memory-limit {mem} --threads {threads} --replicas {replicas} --max-spill {spill}"
            + (f" --compacted {DATA}/{dataset}_compacted" if compacted else ""))
    code = (in_laptop if box == "laptop" else in_spark)(line, check=False)
    print(f"exit code: {code}")


def cmd_compact(rest: list[str]) -> None:
    """Merge the clickstream's raw files (one per arrival folder) into
    DATASET_compacted, on the Spark box, under the memory probe. Never run it
    while a Spark job is running."""
    dataset = rest[0] if rest else "history"
    line = (f"PYTHONPATH={CONTAINER_PYTHONPATH} python {WORK}/src/bench/mem_probe.py "
            f"--label compact:{dataset} --out {WORK}/evidence/baseline/single_machine.jsonl -- "
            f"python {WORK}/src/bench/compact_raw.py --data {DATA}/{dataset} "
            f"--out {DATA}/{dataset}_compacted --threads 4 --memory-limit 3GB")
    print(f"exit code: {in_spark(line, check=False)}")


def latest_bench_app() -> str | None:
    runs = glob.glob(str(ROOT / "evidence" / "runs" / "bench" / "*.json"))
    if not runs:
        return None
    return json.loads(Path(max(runs, key=os.path.getmtime)).read_text()).get("spark_app_id")


def cmd_tuning(rest: list[str]) -> None:
    """The same full rebuild of the 10 % copy, once per Spark configuration,
    in the isolated bench environment (bench_* tables). About 25 minutes.
    `tuning DATASET write` runs the write-setting ladder instead."""
    data = rest[0] if rest else "scale_0.1"
    (ROOT / "evidence" / "tuning").mkdir(parents=True, exist_ok=True)
    (ROOT / "evidence" / "logs").mkdir(parents=True, exist_ok=True)
    history_up = compose("--profile", "history", "up", "-d", "spark-history", check=False) == 0

    def step(name: str, profile: str, *extra: str) -> None:
        print(f"=== {name} (profile={profile} {' '.join(extra)})")
        log = ROOT / "evidence" / "logs" / f"tuning_{name}.log"
        t0 = time.time()
        with open(log, "w") as f:
            code = subprocess.call(
                ["docker", "compose", "exec", "-T", *arena_env(), "-e", f"KK_DATA_ROOT={DATA}/{data}",
                 "-e", "KK_ENV=bench", "spark", "spark-submit", f"{WORK}/src/main.py",
                 "rebuild", "--profile", profile, *extra],
                cwd=ROOT, stdout=f, stderr=subprocess.STDOUT)
        app = latest_bench_app()
        row = {"step": name, "data": data, "profile": profile, "args": " ".join(extra),
               "exit": code, "wall_s": round(time.time() - t0), "app": app}
        print(json.dumps(row))
        with open(ROOT / "evidence" / "tuning" / "ladder.jsonl", "a") as f:
            f.write(json.dumps(row) + "\n")
        if app and history_up:
            subprocess.call([sys.executable, str(ROOT / "src" / "bench" / "stage_report.py"),
                             app, "--label", f"tuning-{name}"], stdout=subprocess.DEVNULL)

    if len(rest) > 1 and rest[1] == "write":
        # The events write, one setting at a time (Iceberg session settings
        # override the table properties for these runs only). Baseline at
        # both ends, to see the noise between identical runs.
        step("w0-warmup", "tuned")
        step("w1-baseline", "tuned")
        step("w2-distribution-none", "tuned", "--conf", "spark.sql.iceberg.distribution-mode=none")
        step("w3-zstd-level-1", "tuned", "--conf", "spark.sql.iceberg.compression-level=1")
        step("w4-baseline-again", "tuned")
        return
    step("warmup", "tuned")          # creates the bench tables and applies migrations
    step("1-default", "default")
    step("2-no-aqe", "no_aqe")
    step("3-partitions-only", "partitions_only")
    step("4-tuned", "tuned")
    step("5-tuned-window-dedupe", "tuned", "--conf", "spark.kk.dedupe=window")
    spark_submit(data, "bench", ["set-distribution", "range"])
    step("6-tuned-range-write", "tuned")
    spark_submit(data, "bench", ["set-distribution", "hash"])
    step("7-tuned-again", "tuned")


def cmd_compare_promo(rest: list[str]) -> None:
    args = " ".join(shlex.quote(a) for a in rest)
    sys.exit(in_spark(f"PYTHONPATH={CONTAINER_PYTHONPATH} python src/bench/compare_promo.py {args}",
                      check=False))


def cmd_replicate(rest: list[str]) -> None:
    flags = [a for a in rest if a.startswith("--")]
    words = [a for a in rest if not a.startswith("--")]
    if not words or not words[0].isdigit():
        raise Failed("usage: replicate N [DATASET] [--manifest-only]   (e.g. replicate 3 history)")
    replicas, dataset = int(words[0]), (words[1] if len(words) > 1 else "history")
    src, out = f"{DATA}/{dataset}", f"{DATA}/{dataset}_x{replicas}"
    sys.exit(in_spark(f"python src/bench/replicate_history.py --src {shlex.quote(src)} "
                      f"--out {shlex.quote(out)} --replicas {replicas} "
                      + " ".join(shlex.quote(f) for f in flags), check=False))


def cmd_stage_report(rest: list[str]) -> None:
    sys.exit(subprocess.call([sys.executable, str(ROOT / "src" / "bench" / "stage_report.py"),
                              *rest]))


def usage() -> None:
    print(__doc__)
    print("Spark jobs:")
    for name, text in SPARK_JOBS.items():
        print(f"  {name:14s} {text}")
    print("\nOther commands:")
    for name, text in OTHER.items():
        print(f"  {name:14s} {text}")


def cmd_up(rest: list[str]) -> None:
    """Start the stack and show its containers."""
    read_env()
    compose("up", "-d")
    compose("ps")


def cmd_history_ui(rest: list[str]) -> None:
    """Start the Spark history server."""
    compose("--profile", "history", "up", "-d", "spark-history")
    print("Spark history server: http://localhost:18080")


COMMANDS = {
    "up": cmd_up,
    "down": lambda rest: compose("down"),
    "ps": lambda rest: compose("ps"),
    "shell": lambda rest: compose("exec", "spark", "bash"),
    "history-ui": cmd_history_ui,
    "generate": cmd_generate,
    "deps": cmd_deps,
    "clean-scratch": cmd_clean_scratch,
    "test": cmd_test,
    "baseline": cmd_baseline,
    "duckdb": cmd_duckdb,
    "compact": cmd_compact,
    "tuning": cmd_tuning,
    "compare-promo": cmd_compare_promo,
    "replicate": cmd_replicate,
    "stage-report": cmd_stage_report,
}


def parse_globals(argv: list[str]) -> tuple[str, str, list[str]]:
    """Strip leading --data/--env options; return data, env and the remaining args."""
    data, env = "history", "prod"
    while argv and argv[0] in ("--data", "--env"):
        if len(argv) < OPTION_AND_VALUE:
            raise Failed(f"{argv[0]} needs a value")
        if argv[0] == "--data":
            data = argv[1]
        else:
            env = argv[1]
        argv = argv[2:]
    return data, env, argv


def main(argv: list[str]) -> int:
    data, env, argv = parse_globals(argv)
    if not argv or argv[0] in ("help", "-h", "--help"):
        usage()
        return 0
    command, rest = argv[0], argv[1:]

    if command in SPARK_JOBS:
        return spark_submit(data, env, [command, *rest], check=False)
    handler = COMMANDS.get(command)
    if handler is None:
        print(f"kk: unknown command {command!r}. Run `python kk.py help`.", file=sys.stderr)
        return 2
    handler(rest)
    return 0

if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv[1:]))
    except Failed as exc:
        print(f"kk: {exc}", file=sys.stderr)
        sys.exit(1)
    except KeyboardInterrupt:
        sys.exit(130)
