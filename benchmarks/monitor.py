# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
monitor.py: measure one run and write <run_dir>/run_metrics.json. Needs the `bench` extra.

    with BenchRun(run_dir, store="anchorkey-out") as b:
        con = b.connect()                         # DuckDB with the guardrails and JSON profiling on
        with b.stage("silver_write") as s:
            con.execute(...)
            s.add_rows(n)

The file is written on every exit, including an exception (which is re-raised), so a run that died
still leaves its peaks.

HOW TO READ THE NUMBERS
  * null means NOT MEASURED; 0 means measured and zero. A stage that did not run has null seconds,
    and no invariant is ever 0 until something has checked it.
  * Peaks are samples, one every `interval` seconds: a spike shorter than that can be missed.
    `os_peak_rss_bytes` (Windows only) is the operating system's own high-water mark for the whole
    process, so it misses nothing but also covers anything the process did before this run.
  * DuckDB's memory_limit bounds DuckDB only, not Python objects in the same process.
  * DuckDB rewrites duckdb_profile.json at every statement, so the file holds the LAST statement
    run on the connection. Run the query you want profiled last.
"""

from __future__ import annotations

import contextlib
import datetime as dt
import json
import os
import platform
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path

import psutil

__all__ = ["BenchRun", "DuckConfig", "INVARIANTS", "STAGES", "path_bytes"]

STAGES = ("raw_ingest", "bronze_normalize", "spine_update", "silver_write")
INVARIANTS = ("overlapping_valid_intervals", "overlapping_system_intervals", "silent_valid_time_gaps",
              "idempotency_hash_match", "quarantine_count", "auto_matched_count")
ENV = "ANCHORKEY_BENCH_"
METRICS, PROFILE = "run_metrics.json", "duckdb_profile.json"


def path_bytes(path: str | Path) -> int | None:
    """Bytes on disk of a file, or of every file under a directory; None if it does not exist.
    A file deleted while we look (a DuckDB spill) counts as gone, not as an error."""
    path = Path(path)
    if path.is_file():
        return path.stat().st_size
    if not path.is_dir():
        return None
    total = 0
    for folder, _, names in os.walk(path):
        for n in names:
            with contextlib.suppress(OSError):
                total += os.stat(os.path.join(folder, n)).st_size
    return total


@dataclass
class DuckConfig:
    memory_limit: str
    threads: int
    temp_directory: Path | None                    # None: <run_dir>/duckdb_tmp
    preserve_insertion_order: bool

    @classmethod
    def resolve(cls, *, memory_limit: str | None = None, threads: int | None = None,
                temp_directory: str | Path | None = None,
                preserve_insertion_order: bool | None = None, env=os.environ) -> "DuckConfig":
        """An argument wins over ANCHORKEY_BENCH_<NAME>, which wins over the default. Defaults:
        12GB (half the RAM on a host under 24 GB), 8 threads (fewer if the host has fewer)."""
        ram = psutil.virtual_memory().total
        memory_limit = memory_limit or env.get(ENV + "MEMORY_LIMIT") or (
            "12GB" if ram >= 24e9 else f"{int(ram / 2 / 1e6)}MB")
        threads = int(threads or env.get(ENV + "THREADS") or min(8, os.cpu_count() or 8))
        if threads < 1:
            raise ValueError("threads must be at least 1")
        temp = temp_directory or env.get(ENV + "TEMP_DIRECTORY")
        if preserve_insertion_order is None:
            text = env.get(ENV + "PRESERVE_INSERTION_ORDER", "false").strip().lower()
            if text not in ("true", "false"):
                raise ValueError(f"{ENV}PRESERVE_INSERTION_ORDER must be true or false, not {text!r}")
            preserve_insertion_order = text == "true"
        return cls(memory_limit, threads, Path(temp) if temp else None, preserve_insertion_order)


@dataclass
class Stage:
    seconds: float = 0.0
    calls: int = 0
    rows: int | None = None

    def add_rows(self, n: int) -> None:
        self.rows = (self.rows or 0) + n

    def as_dict(self) -> dict:
        if not self.calls:
            return {"status": "not_run", "calls": 0, "seconds": None, "rows_processed": None, "rows_per_sec": None}
        rate = round(self.rows / self.seconds, 1) if self.rows is not None and self.seconds > 0 else None
        return {"status": "ran", "calls": self.calls, "seconds": round(self.seconds, 6),
                "rows_processed": self.rows, "rows_per_sec": rate}


@dataclass
class _Sampler:
    """The background thread. `temp` is looked up each time: DuckDB creates and removes it."""
    temp: Path
    interval: float
    peak_rss: int = 0
    peak_temp: int = 0
    peak_cpu: float = 0.0
    samples: int = 0
    error: str | None = None
    _stop: threading.Event = field(default_factory=threading.Event)

    def start(self) -> None:
        self._proc = psutil.Process()
        psutil.cpu_percent(None)                   # the first call only sets the baseline
        self.sample(cpu=False)
        self.thread = threading.Thread(target=self._loop, name="bench-monitor", daemon=True)
        self.thread.start()

    def sample(self, cpu: bool = True) -> None:
        self.peak_rss = max(self.peak_rss, self._proc.memory_info().rss)
        self.peak_temp = max(self.peak_temp, path_bytes(self.temp) or 0)
        if cpu:
            self.peak_cpu = max(self.peak_cpu, psutil.cpu_percent(None))
        self.samples += 1

    def _loop(self) -> None:
        while not self._stop.wait(self.interval):
            try:
                self.sample()
            except Exception as exc:               # a broken monitor must not look like a low peak
                self.error = f"{type(exc).__name__}: {exc}"
                return

    def stop(self) -> None:
        self._stop.set()
        self.thread.join(timeout=30)
        if self.thread.is_alive():
            self.error = self.error or "the monitor thread did not stop"
        elif self.error is None:
            self.sample()                          # a run shorter than one interval still has numbers


class BenchRun:
    def __init__(self, run_dir: str | Path, *, store: str | Path | None = None,
                 config: DuckConfig | None = None, interval: float = 0.5, command: list[str] | None = None):
        self.run_dir = Path(run_dir).resolve()
        self.store = Path(store).resolve() if store is not None else None
        if self.store is not None and self.run_dir.is_relative_to(self.store):
            raise ValueError("run_dir must be outside the store: the store holds data only")
        if (self.run_dir / METRICS).exists():
            raise FileExistsError(f"{self.run_dir / METRICS} exists: use a new run_dir for each run")
        self.config = config or DuckConfig.resolve()
        # A folder of this run's own, so its size is this run's spill and nothing else.
        self.temp = (self.config.temp_directory.resolve() / f"bench-{self.run_dir.name}"
                     if self.config.temp_directory else self.run_dir / "duckdb_tmp")
        self.interval, self.command = interval, command
        self.stages = {n: Stage() for n in STAGES}
        self.invariants: dict = dict.fromkeys(INVARIANTS)
        self.exit_code: int | None = None
        self.active: str | None = None
        self._con = None
        self._pragmas: dict | None = None

    # -- the run -------------------------------------------------------------- #
    def __enter__(self) -> "BenchRun":
        self.run_dir.mkdir(parents=True, exist_ok=True)
        self._before = self._sizes()
        self._started = dt.datetime.now(dt.timezone.utc)
        self._sampler = _Sampler(self.temp, self.interval)
        self._sampler.start()
        self._t0 = time.perf_counter()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        wall = time.perf_counter() - self._t0
        self._sampler.stop()                       # before closing DuckDB, which deletes its spill
        if self._con is not None:
            self._con.close()
            with contextlib.suppress(OSError):
                self.temp.rmdir()                  # only if empty
        failed = exc_type is not None and not (exc_type is SystemExit and exc.code in (None, 0))
        doc = self._document(wall, f"{exc_type.__name__}: {exc}" if failed else None)
        tmp = self.run_dir / (METRICS + ".tmp")
        tmp.write_text(json.dumps(doc, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        os.replace(tmp, self.run_dir / METRICS)

    @contextlib.contextmanager
    def stage(self, name: str):
        """Time a stage; entering the same one again adds to it. Stages do not nest: time inside
        both would be counted twice."""
        if self.active is not None:
            raise RuntimeError(f"stage {name!r} opened inside {self.active!r}: stages do not nest")
        s = self.stages.setdefault(name, Stage())
        self.active = name
        t = time.perf_counter()
        try:
            yield s
        finally:
            s.seconds += time.perf_counter() - t
            s.calls += 1
            self.active = None

    def connect(self, database: str = ":memory:"):
        """This run's one DuckDB connection, with the guardrails set, read back, and then profiled."""
        if self._con is not None:
            return self._con
        import duckdb

        q = lambda v: "'" + str(v).replace("'", "''") + "'"
        c = self.config
        self.temp.parent.mkdir(parents=True, exist_ok=True)
        self._con = con = duckdb.connect(database)
        con.execute(f"SET memory_limit = {q(c.memory_limit)}")
        con.execute(f"SET threads = {int(c.threads)}")
        con.execute(f"SET temp_directory = {q(self.temp.as_posix())}")
        con.execute(f"SET preserve_insertion_order = {str(c.preserve_insertion_order).lower()}")
        names = ("memory_limit", "threads", "temp_directory", "preserve_insertion_order")
        got = dict(con.execute(f"SELECT name, value FROM duckdb_settings() WHERE name IN {names}").fetchall())
        # What DuckDB says is in force. Read before profiling starts: this SELECT would otherwise
        # be the statement left in the profile.
        self._pragmas = {**{n: got[n] for n in names}, "enable_profiling": "json", "profiling_mode": "detailed",
                         "profiling_output": (self.run_dir / PROFILE).as_posix()}
        con.execute("PRAGMA enable_profiling = 'json'")
        con.execute("PRAGMA profiling_mode = 'detailed'")
        con.execute(f"PRAGMA profiling_output = {q(self._pragmas['profiling_output'])}")
        return con

    # -- the file --------------------------------------------------------------- #
    def _sizes(self) -> dict:
        if self.store is None:
            return dict.fromkeys(("raw", "bronze", "silver"))
        bronze = [path_bytes(self.store / d) for d in ("readings", "identity")]
        return {"raw": path_bytes(self.store / "captures"),
                "bronze": None if bronze == [None, None] else sum(b or 0 for b in bronze),
                "silver": path_bytes(self.store / "silver")}

    def _document(self, wall: float, error: str | None) -> dict:
        s, after = self._sampler, self._sizes()
        ratio = lambda a, b: round(after[a] / after[b], 3) if after[a] and after[b] else None
        try:
            import duckdb
            duck_version = duckdb.__version__
        except ImportError:
            duck_version = None
        staged = sum(x.seconds for x in self.stages.values())
        return {
            "metrics_version": 1,
            "status": "failed" if error or self.exit_code else "ok",
            "error": error,
            "exit_code": self.exit_code,
            "command": self.command,
            "started_at_local_clock_utc": self._started.isoformat(timespec="seconds"),
            "host": {"os": platform.platform(), "python_version": platform.python_version(),
                     "duckdb_version": duck_version, "total_ram_bytes": psutil.virtual_memory().total,
                     "cpu_count": os.cpu_count()},
            "duckdb_pragmas": self._pragmas,       # null: this run opened no DuckDB connection
            "resources": {
                "peak_rss_bytes": s.peak_rss,
                "os_peak_rss_bytes": getattr(psutil.Process().memory_info(), "peak_wset", None),
                "peak_temp_dir_bytes": s.peak_temp if self._con is not None else None,
                "host_cpu_percent_peak": s.peak_cpu,
                "sample_interval_seconds": self.interval, "samples": s.samples, "monitor_error": s.error},
            "timing": {"wall_seconds": round(wall, 6), "in_stages_seconds": round(staged, 6),
                       "outside_stages_seconds": round(wall - staged, 6)},
            "stages": {n: x.as_dict() for n, x in self.stages.items()},
            "disk": {
                **{f"{k}_bytes": v for k, v in after.items()},
                **{f"{k}_bytes_added": None if v is None else v - (self._before[k] or 0) for k, v in after.items()},
                "raw_to_bronze_ratio": ratio("raw", "bronze"), "bronze_to_silver_ratio": ratio("bronze", "silver")},
            "invariants": self.invariants,
        }
