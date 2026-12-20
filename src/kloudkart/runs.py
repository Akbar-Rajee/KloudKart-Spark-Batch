"""Bookkeeping for every job that writes: run id, lock, timings, run log,
and the staging branch that keeps half-finished work out of sight.

    spark, settings, ctx = start_run("rebuild", args)
    with ctx:
        with ctx.phase("events"):
            ...
        ctx.publish(tables)

What a RunContext guarantees:

* One writer at a time. The lock is an OS file lock (flock). If the job is
  killed the kernel releases it, so there is never a stale lock to clear.
* Nobody sees a half-written result. Every write goes to each table's staging
  branch. publish() moves main forward only after every write and every
  quality check has passed. A run that dies leaves main as it was.
* "Did it finish?" has a clear answer. A "running" row goes into audit.runs at
  the start and a "succeeded" or "failed" row at the end. A run with no end row
  was killed. In between, "publishing" says main is about to move and
  "published" that it has moved on every table (from then on the data is live,
  whatever happens to the rest of the run). The same facts, with timings per phase, go to
  evidence/runs/<env>/<run_id>.json for the runtime report.
"""

from __future__ import annotations

import contextlib
import datetime as dt
import fcntl
import json
import os
import shutil
import subprocess
import threading
import time
import traceback
import uuid
from collections.abc import Iterator
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from . import memory_guards
from .config import LAKE_DIR, STAGING_BRANCH, Settings, load_settings
from .files import write_json_atomic
from .session import build_session, parse_overrides
from .tables import ensure_tables


class PipelineLocked(RuntimeError):
    pass


class DataQualityFailure(RuntimeError):
    pass


class DiskSpaceGuard(RuntimeError):
    pass


class InputNotFound(RuntimeError):
    """A named run, tag, snapshot or input file does not exist (exit 65: a person
    must pick another one; a re-run fails the same way)."""


# Exit codes (BSD sysexits), so a scheduler can tell "try again" from "call someone".
EXIT_RETRY_LATER = 75      # EX_TEMPFAIL: the lock is held or the disk is full
EXIT_NEEDS_A_PERSON = 65   # EX_DATAERR: the data failed a check; a re-run fails the same way


# The host disk is shared with everything else on the laptop. A full run needs
# about 5 GB of temporary shuffle space.
MIN_FREE_TO_START_GB = float(os.environ.get("KK_MIN_FREE_TO_START_GB", "12"))
MIN_FREE_WHILE_RUNNING_GB = float(os.environ.get("KK_MIN_FREE_WHILE_RUNNING_GB", "5"))
GUARDED_PATHS = (str(LAKE_DIR), "/tmp")


def code_version() -> dict:
    """The commit the run's code came from, and whether the code differed from it.

    Recorded in every run record so a number can be traced to the code that
    produced it. Never fails a run: without git it says "unknown"."""
    repo = Path(__file__).resolve().parents[2]
    git = ["git", "-c", "safe.directory=*", "-C", str(repo)]
    try:
        commit = subprocess.run([*git, "rev-parse", "--short=12", "HEAD"], check=True,
                                capture_output=True, text=True, timeout=10).stdout.strip()
        changed = subprocess.run([*git, "status", "--porcelain", "--untracked-files=no",
                                  "--", "src", "kk.py", "spark-defaults.conf"], check=True,
                                 capture_output=True, text=True, timeout=10).stdout.split("\n")
        return {"commit": commit,
                "uncommitted_changes": sorted(line[3:] for line in changed if line.strip())}
    except (OSError, subprocess.SubprocessError):
        return {"commit": "unknown", "uncommitted_changes": []}


def free_gb() -> float:
    return min(shutil.disk_usage(p).free for p in GUARDED_PATHS if os.path.exists(p)) / 1e9


_RUNS_SCHEMA = T.StructType([
    T.StructField("ingest_run_id", T.StringType(), False),
    T.StructField("job", T.StringType(), False),
    T.StructField("args", T.StringType()),
    T.StructField("profile", T.StringType()),
    T.StructField("started_at", T.TimestampType(), False),
    T.StructField("finished_at", T.TimestampType()),
    T.StructField("status", T.StringType(), False),
    T.StructField("seconds", T.DoubleType()),
    T.StructField("published_snapshots", T.StringType()),
    T.StructField("spark_app_id", T.StringType()),
    T.StructField("message", T.StringType()),
])


def staging(table: str) -> str:
    """Name that reads or writes the table's staging branch."""
    return f"{table}.branch_{STAGING_BRANCH}"


def snapshot_of(spark: SparkSession, table: str, ref: str = "main") -> int | None:
    # DataFrame filter, not SQL text: the ref is compared as a value. (Spark's SQL
    # parameters are not bound on Iceberg metadata tables such as .refs.)
    row = (spark.table(f"{table}.refs").filter(F.col("name") == ref)
           .select("snapshot_id").first())
    return row[0] if row else None


class RunContext:
    disk_watch_interval = 5.0    # seconds between disk checks while a run is open

    def __init__(self, spark: SparkSession, settings: Settings, job: str,
                 args: dict | None = None, profile: str | None = None,
                 take_lock: bool = True, min_free_to_start_gb: float | None = None):
        self.spark = spark
        self.s = settings
        self.job = job
        self.args = args or {}
        self.profile = profile
        self.take_lock = take_lock
        self.min_free_to_start = (MIN_FREE_TO_START_GB if min_free_to_start_gb is None
                                  else min_free_to_start_gb)
        now = dt.datetime.now(dt.UTC)
        self.run_id = f"{job}-{now:%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:6]}"
        self.started = now
        self.phases: list[dict] = []
        self.facts: dict[str, object] = {}
        self.published: dict[str, int] = {}
        self._lock_fh = None
        # Tags asked for during the run, created only once everything is
        # published (an audit tag must never point at data that failed a check).
        self._pending_tags: list[tuple[str, str, int, int]] = []
        self._t0 = time.time()
        self._watch_stop = threading.Event()
        self._watch_thread: threading.Thread | None = None
        self._disk_tripped = False

    # ------------------------------------------------------------ lifecycle
    def __enter__(self) -> RunContext:
        free = free_gb()
        if free < self.min_free_to_start:
            raise DiskSpaceGuard(
                f"only {free:.1f} GB free on the lake/temp disk; a run needs at least "
                f"{self.min_free_to_start:.0f} GB to start. Free some space (or run "
                "`python kk.py maintain`) and try again. Nothing was written.")
        if self.take_lock:
            self._acquire_lock()
        try:
            # Under the lock: two jobs starting together never race to create
            # the same table, and the run log exists before its first row.
            ensure_tables(self.spark, self.s)
        except BaseException:
            self._release_lock()
            raise
        self._start_disk_watchdog()
        self._log_run("running")
        print(f"[{self.run_id}] started ({self.job}, profile={self.profile}, "
              f"data={self.s.data_root}, env={self.s.env})", flush=True)
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        status = "succeeded" if exc is None else "failed"
        msg = None if exc is None else f"{exc_type.__name__}: {str(exc)[:2000]}"
        if exc is not None:
            traceback.print_exception(exc_type, exc, tb)
            _mark(exc, "kk_reported", True)     # main.py: no second traceback
        self._watch_stop.set()
        if self._disk_tripped and exc is not None:
            msg = (f"DiskSpaceGuard: free disk fell below {MIN_FREE_WHILE_RUNNING_GB:.0f} GB, "
                   f"all Spark jobs were cancelled; main is unchanged. Original error: {msg}")
            _mark(exc, "kk_exit_code", EXIT_RETRY_LATER)
        if exc is not None and self.published:
            msg = (f"main WAS moved on {len(self.published)} table(s) before this error "
                   f"(see the 'published' row). {msg}")
        if exc is None and self.facts.get("tag_errors"):
            errors = self.facts["tag_errors"]
            msg = (f"published, but {len(errors)} audit tag(s) were not created: "
                   + "; ".join(errors))[:2000]
        try:
            self._log_run(status, message=msg)
        finally:
            try:
                self._write_evidence(status, msg)
            except Exception as e:  # e.g. disk full; the table record above stands
                print(f"[{self.run_id}] warning: could not write the evidence file: {e}",
                      flush=True)
            self._release_lock()
        print(f"[{self.run_id}] {status} in {time.time() - self._t0:,.1f}s", flush=True)
        return False   # never swallow the error: the job must exit non-zero

    @contextlib.contextmanager
    def phase(self, name: str) -> Iterator[None]:
        self._raise_if_disk_tripped()
        t = time.time()
        print(f"[{self.run_id}] -> {name}", flush=True)
        # Tag every Spark job with the phase, so the Spark UI, the history
        # server and src/bench/stage_report.py show which step each stage belongs to.
        self.spark.sparkContext.setJobGroup(name, f"{self.job}:{name}")
        try:
            yield
        finally:
            secs = round(time.time() - t, 2)
            self.phases.append({"phase": name, "seconds": secs})
            print(f"[{self.run_id}] <- {name} {secs:,.1f}s", flush=True)

    # ------------------------------------------------------------ disk guard
    def _start_disk_watchdog(self) -> None:
        """Cancel every Spark job if free disk falls below the floor.

        Writes only go to the staging branch, so cancelling in the middle of a
        write is safe: main is untouched and the partial files become orphans
        that maintenance removes.
        """
        self._watch_thread = threading.Thread(target=self._watch_disk, daemon=True,
                                              name="kk-disk-guard")
        self._watch_thread.start()

    def _watch_disk(self) -> None:
        # Once tripped, every tick cancels again: a job the driver starts after
        # the first cancel (the next action of the same phase) must not run on.
        # An error reading the disk is recorded and the watch goes on.
        while not self._watch_stop.wait(self.disk_watch_interval):
            try:
                self._check_disk()
            except Exception as e:
                self.facts["disk_guard_error"] = f"{type(e).__name__}: {e}"[:500]

    def _check_disk(self) -> None:
        try:
            free = free_gb()
            self.facts["min_free_disk_gb"] = round(
                min(free, self.facts.get("min_free_disk_gb", free)), 2)
            if free < MIN_FREE_WHILE_RUNNING_GB and not self._disk_tripped:
                self._disk_tripped = True
                print(f"[{self.run_id}] DISK GUARD: {free:.1f} GB free < "
                      f"{MIN_FREE_WHILE_RUNNING_GB} GB, cancelling all Spark jobs", flush=True)
        finally:
            if self._disk_tripped:
                self.spark.sparkContext.cancelAllJobs()

    # ------------------------------------------------------------ lock
    def _acquire_lock(self) -> None:
        self.s.lock_file.parent.mkdir(parents=True, exist_ok=True)
        # Kept open for the whole run on purpose: the flock lives as long as
        # this handle, and the kernel drops it if the process dies.
        fh = open(self.s.lock_file, "a+")  # noqa: SIM115
        try:
            fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            fh.seek(0)
            holder = fh.read().strip() or "unknown"
            fh.close()
            raise PipelineLocked(
                f"another pipeline run holds {self.s.lock_file} ({holder}). Only one "
                "writer may run at a time; wait for it or check `python kk.py status`."
            ) from None
        fh.seek(0)
        fh.truncate()
        fh.write(f"{self.run_id} pid={os.getpid()} since={self.started:%Y-%m-%dT%H:%M:%SZ}\n")
        fh.flush()
        self._lock_fh = fh

    def _release_lock(self) -> None:
        if self._lock_fh:
            fcntl.flock(self._lock_fh, fcntl.LOCK_UN)
            self._lock_fh.close()
            self._lock_fh = None

    # ------------------------------------------------------------ run log
    def _log_run(self, status: str, message: str | None = None,
                 published: dict | None = None) -> None:
        for attempt in (1, 2):
            try:
                self._append_run_row(status, message, published)
                return
            except Exception as e:  # logging must never hide the real error
                print(f"[{self.run_id}] warning: could not write the run log "
                      f"(attempt {attempt}): {e}", flush=True)

    def _append_run_row(self, status: str, message: str | None,
                        published: dict | None) -> None:
        open_ended = status in ("running", "publishing", "published")
        end = None if open_ended else dt.datetime.now(dt.UTC)
        snapshots = published or self.published
        row = (self.run_id, self.job, json.dumps(self.args, default=str), self.profile,
               self.started.replace(tzinfo=None),
               end.replace(tzinfo=None) if end else None, status,
               None if end is None else round(time.time() - self._t0, 2),
               json.dumps(snapshots) if snapshots else None,
               self.spark.sparkContext.applicationId, message)
        self.spark.createDataFrame([row], _RUNS_SCHEMA).writeTo(self.s.table("runs")).append()

    def _write_evidence(self, status: str, message: str | None) -> None:
        out = self.s.evidence_dir / "runs" / self.s.env
        out.mkdir(parents=True, exist_ok=True)
        conf = {k: v for k, v in self.spark.sparkContext.getConf().getAll()
                if k.startswith(("spark.sql.", "spark.master", "spark.driver.memory"))}
        doc = {
            "run_id": self.run_id, "job": self.job, "status": status, "message": message,
            "args": self.args, "profile": self.profile,
            "data_root": str(self.s.data_root), "env": self.s.env,
            "started_at": self.started.isoformat(),
            "seconds": round(time.time() - self._t0, 2),
            "phases": self.phases, "facts": self.facts, "published": self.published,
            "spark_app_id": self.spark.sparkContext.applicationId, "spark_conf": conf,
            "code": code_version(),
        }
        write_json_atomic(out / f"{self.run_id}.json", doc)

    # ------------------------------------------------------------ branches
    def stage(self, df, table: str):
        """Writer for the table's staging branch, stamped with this run's id.

        The id is stored in the snapshot summary (kk.run_id), so every snapshot
        can be traced to the run that made it.
        """
        return df.writeTo(staging(table)).option("snapshot-property.kk.run_id", self.run_id)

    def open_staging(self, tables: list[str]) -> None:
        """Point every staging branch at main's current snapshot.

        Whatever a failed run left on staging is thrown away here (its files
        become orphans for maintenance). This is what makes every job safe to
        simply run again.
        """
        for t in tables:
            self.spark.sql(f"ALTER TABLE {t} CREATE OR REPLACE BRANCH {STAGING_BRANCH}")

    def staged_snapshot(self, table: str) -> int:
        return snapshot_of(self.spark, table, STAGING_BRANCH)

    def publish(self, tables: list[str]) -> None:
        """Fast-forward main to staging, table by table.

        A fast-forward refuses if main moved since the branch was opened, so a
        concurrent writer can never be overwritten without anyone noticing.
        """
        self._raise_if_disk_tripped()
        # 5: say what is about to be published before the first fast-forward,
        # so a run killed half way through is visible as such in `status`.
        planned = {t: self.staged_snapshot(t) for t in tables}
        self._log_run("publishing", message="publish started", published=planned)
        for t in tables:
            self.spark.sql(f"CALL lake.system.fast_forward('{t}', 'main', '{STAGING_BRANCH}')")
            self.published[t] = self.staged_snapshot(t)
        # Main has moved: on record at once, so nothing after this point (a tag,
        # a kill) can make a published run look unpublished.
        self._log_run("published", message="main moved on every table")
        print(f"[{self.run_id}] published {len(tables)} tables", flush=True)
        self._create_pending_tags()

    def _create_pending_tags(self) -> None:
        """Staged snapshots are now ancestors of main, so the tags can point at them.

        A tag that fails is recorded (facts.tag_errors, the end row's message)
        and the others are still created. It does not fail the run: the data
        is already published, and re-running the job creates the tag."""
        created, errors = [], []
        for table, name, snapshot_id, retain_days in self._pending_tags:
            try:
                self.spark.sql(f"ALTER TABLE {table} CREATE OR REPLACE TAG `{name}` "
                               f"AS OF VERSION {snapshot_id} RETAIN {retain_days} DAYS")
                created.append(name)
            except Exception as e:
                errors.append(f"{table} tag {name}: {type(e).__name__}: {str(e)[:300]}")
        if created:
            self.facts["tags_created"] = created
        if errors:
            self.facts["tag_errors"] = errors
            print(f"[{self.run_id}] WARNING: the data is published, but {len(errors)} audit "
                  "tag(s) were not created:\n  " + "\n  ".join(errors), flush=True)
        self._pending_tags.clear()

    def _raise_if_disk_tripped(self) -> None:
        if self._disk_tripped:
            raise DiskSpaceGuard(
                f"free disk fell below {MIN_FREE_WHILE_RUNNING_GB:.0f} GB during the run; "
                "stopped before the next step, nothing published")

    def tag(self, table: str, name: str, snapshot_id: int, retain_days: int = 3650) -> None:
        """Ask for a tag on a staged snapshot; publish() creates it, after every
        check has passed. A run that fails leaves the existing tags alone."""
        self._pending_tags.append((table, name, snapshot_id, retain_days))


def _mark(exc: BaseException, name: str, value) -> None:
    with contextlib.suppress(AttributeError, TypeError):
        setattr(exc, name, value)


def start_run(job: str, args, take_lock: bool = True,
              min_free_to_start_gb: float | None = None):
    """Build the session and open a RunContext (which creates any missing
    table once it holds the lock)."""
    settings = load_settings()
    spark = build_session(f"kk-{job}", args.profile, parse_overrides(args.conf))
    guards = memory_guards.check(spark)      # before any table is touched
    plain_args = {k: v for k, v in vars(args).items() if not callable(v)}
    ctx = RunContext(spark, settings, job=job, args=plain_args, profile=args.profile,
                     take_lock=take_lock, min_free_to_start_gb=min_free_to_start_gb)
    ctx.facts["memory_guards"] = guards
    return spark, settings, ctx
