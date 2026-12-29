# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
Tests for benchmarks/ (the `bench` extra; skipped without it).

Promises:
  * MEASURING CHANGES NOTHING: a store written under the benchmark is byte for byte the store
    written without it, and every wrapped function is put back.
  * A RUN THAT DIES STILL LEAVES ITS METRICS, and the monitor thread always stops.
  * NOT MEASURED IS null, never 0.
"""

from __future__ import annotations

import datetime as dt
import json
import sys
import threading
from pathlib import Path

import pytest

duckdb = pytest.importorskip("duckdb")
psutil = pytest.importorskip("psutil")

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "tests")]

from benchmarks import run_bench  # noqa: E402
from benchmarks.monitor import INVARIANTS, STAGES, BenchRun, DuckConfig, path_bytes  # noqa: E402
from test_run import T0, FakeSource, series  # noqa: E402

from anchorkey import cli  # noqa: E402
from anchorkey.pipeline import check  # noqa: E402
from anchorkey.pipeline.transport import HttpTransport  # noqa: E402


def metrics(run_dir) -> dict:
    return json.loads((Path(run_dir) / "run_metrics.json").read_text(encoding="utf-8"))


def monitor_threads() -> list:
    return [t for t in threading.enumerate() if t.name == "bench-monitor"]


def test_smoke_a_small_query_leaves_both_files(tmp_path):
    with BenchRun(tmp_path / "r", interval=0.05) as b:
        with b.stage("silver_write") as s:
            n = b.connect().execute("SELECT count(*) FROM (SELECT range % 1000 AS k, sum(range) FROM range(3000000) "
                                    "GROUP BY k)").fetchone()[0]
            s.add_rows(n)
    m = metrics(tmp_path / "r")
    assert m["status"] == "ok" and m["error"] is None and monitor_threads() == []
    r = m["resources"]
    assert r["peak_rss_bytes"] > 1_000_000 and r["samples"] >= 2 and r["monitor_error"] is None
    s = m["stages"]["silver_write"]
    assert s["rows_processed"] == 1000 and s["seconds"] > 0 and s["rows_per_sec"] > 0
    assert m["timing"]["wall_seconds"] >= s["seconds"]
    p = m["duckdb_pragmas"]
    assert p["preserve_insertion_order"] == "false" and int(p["threads"]) >= 1 and p["enable_profiling"] == "json"
    assert m["host"]["duckdb_version"] == duckdb.__version__ and m["host"]["total_ram_bytes"] > 0
    profile = (tmp_path / "r" / "duckdb_profile.json").read_text(encoding="utf-8")
    assert json.loads(profile) and "3000000" in profile          # the query, not our own settings check


def test_what_was_not_measured_is_null(tmp_path):
    with BenchRun(tmp_path / "r", store=tmp_path / "store"):
        pass
    m = metrics(tmp_path / "r")
    assert tuple(m["stages"]) == STAGES and tuple(m["invariants"]) == INVARIANTS
    assert all(s["status"] == "not_run" and s["seconds"] is None for s in m["stages"].values())
    assert set(m["invariants"].values()) == {None} and set(m["disk"].values()) == {None}
    assert m["duckdb_pragmas"] is None and m["resources"]["peak_temp_dir_bytes"] is None


@pytest.mark.parametrize("exc", [ValueError, KeyboardInterrupt])
def test_a_run_that_dies_still_writes_metrics_and_stops_the_thread(tmp_path, exc):
    with pytest.raises(exc):
        with BenchRun(tmp_path / "r", interval=0.01) as b:
            b.connect()
            with b.stage("silver_write"):
                raise exc("boom")
    m = metrics(tmp_path / "r")
    assert m["status"] == "failed" and m["error"] == f"{exc.__name__}: boom"
    assert m["stages"]["silver_write"]["status"] == "ran" and monitor_threads() == []


def test_a_broken_monitor_is_reported_not_hidden(tmp_path, monkeypatch):
    with BenchRun(tmp_path / "r", interval=0.01) as b:
        monkeypatch.setattr(b._sampler, "sample", lambda cpu=True: 1 / 0)
        b._sampler.thread.join(5)
    assert metrics(tmp_path / "r")["resources"]["monitor_error"].startswith("ZeroDivisionError")


def test_a_spill_is_seen_before_duckdb_deletes_it(tmp_path):
    cfg = DuckConfig.resolve(memory_limit="80MB", threads=2, temp_directory=tmp_path / "spill")
    with BenchRun(tmp_path / "r", config=cfg, interval=0.01) as b:
        b.connect().execute("CREATE TABLE t AS SELECT hash(range) AS h, range AS r FROM range(6000000)")
        b.connect().execute("SELECT max(n) FROM (SELECT row_number() OVER (ORDER BY h) AS n FROM t)").fetchall()
    assert metrics(tmp_path / "r")["resources"]["peak_temp_dir_bytes"] > 1_000_000


def test_settings_argument_then_environment_then_default():
    env = {"ANCHORKEY_BENCH_MEMORY_LIMIT": "2GB", "ANCHORKEY_BENCH_THREADS": "3",
           "ANCHORKEY_BENCH_PRESERVE_INSERTION_ORDER": "true"}
    c = DuckConfig.resolve(memory_limit="1GB", env=env)
    assert (c.memory_limit, c.threads, c.preserve_insertion_order, c.temp_directory) == ("1GB", 3, True, None)
    d = DuckConfig.resolve(env={})
    assert d.threads <= 8 and d.preserve_insertion_order is False
    for bad in ({"ANCHORKEY_BENCH_THREADS": "-1"}, {"ANCHORKEY_BENCH_PRESERVE_INSERTION_ORDER": "maybe"}):
        with pytest.raises(ValueError):
            DuckConfig.resolve(env=bad)


def test_refusals(tmp_path):
    with pytest.raises(ValueError, match="outside the store"):
        BenchRun(tmp_path / "store" / "bench", store=tmp_path / "store")
    with BenchRun(tmp_path / "r") as b:
        with pytest.raises(RuntimeError, match="do not nest"):
            with b.stage("raw_ingest"), b.stage("silver_write"):
                pass
    with pytest.raises(FileExistsError):
        BenchRun(tmp_path / "r")


def test_path_bytes(tmp_path):
    (tmp_path / "d" / "e").mkdir(parents=True)
    (tmp_path / "d" / "a").write_bytes(b"123")
    (tmp_path / "d" / "e" / "b").write_bytes(b"4567")
    assert path_bytes(tmp_path / "d") == 7 and path_bytes(tmp_path / "d" / "a") == 3
    assert path_bytes(tmp_path / "missing") is None


# --------------------------------------------------------------------------- #
# Around the real command, with a simulated source in place of the network.
# --------------------------------------------------------------------------- #
@pytest.fixture
def source(monkeypatch):
    src = FakeSource({"b1": {"s1": series(T0 - dt.timedelta(hours=30), T0), "s2": series(T0 - dt.timedelta(hours=2), T0)}})
    src.now = T0
    monkeypatch.setattr(HttpTransport, "__init__", lambda self, rules, root: setattr(self, "root", Path(root)))
    monkeypatch.setattr(HttpTransport, "fetch", lambda self, path, purpose: src.fetch(path, purpose))
    monkeypatch.setattr(HttpTransport, "now", lambda self: src.now)
    monkeypatch.setattr(HttpTransport, "run_id", "run-1")
    monkeypatch.setattr(HttpTransport, "last_capture", lambda self: {
        "seq": 1, "stored_sha256": "0" * 64, "headers": {"date": "Tue, 01 Dec 2026 00:30:00 GMT"}})
    monkeypatch.setattr(HttpTransport, "close", lambda self: self.root / "run-1")
    return src


def command(tmp_path, out) -> list[str]:
    (tmp_path / "boxes.txt").write_text("b1\n", encoding="utf-8")
    return ["run", "--source", "opensensemap", "--entities", str(tmp_path / "boxes.txt"), "--out", str(out)]


def tree(root: Path) -> dict:
    return {p.relative_to(root).as_posix(): p.read_bytes() for p in sorted(root.rglob("*"))
            if p.is_file() and p.name != "anchorkey.lock"}


def test_measuring_changes_nothing_and_every_stage_is_filled(tmp_path, source, capsys):
    plain, benched = tmp_path / "plain", tmp_path / "benched"
    assert cli.main(command(tmp_path, plain)) == 0
    before = [getattr(o, n) for o, n, _ in run_bench.PROBES]
    assert run_bench.main(["--run-dir", str(tmp_path / "r"), "--readback", "--", *command(tmp_path, benched)]) == 0
    assert [getattr(o, n) for o, n, _ in run_bench.PROBES] == before
    assert tree(plain) == tree(benched) and len(tree(plain)) > 3

    m = metrics(tmp_path / "r")
    st = m["stages"]
    reports = [json.loads(l) for l in capsys.readouterr().out.splitlines() if l.startswith("{")]
    offered = reports[-1]["added"] + reports[-1]["duplicates"]
    assert st["raw_ingest"]["calls"] == sum(reports[-1]["requests"].values())
    assert st["bronze_normalize"]["rows_processed"] == st["raw_ingest"]["rows_processed"] == offered > 0
    assert st["spine_update"]["rows_processed"] > 0 and st["silver_write"]["status"] == "not_run"
    assert st["duckdb_readback"]["rows_processed"] == reports[-1]["added"]
    assert m["disk"]["bronze_bytes"] == m["disk"]["bronze_bytes_added"] > 0
    assert m["timing"]["in_stages_seconds"] <= m["timing"]["wall_seconds"] and m["exit_code"] == 0


def test_a_silver_build_is_timed_and_its_invariants_checked(tmp_path, source, monkeypatch, capsys):
    from anchorkey import labels
    monkeypatch.setattr("anchorkey.pipeline.transport.check_clock", lambda url, ua: {"verdict": "local_ok", "_offset": 0.0})
    store_, led = tmp_path / "s", tmp_path / "ledger.jsonl"
    assert cli.main(command(tmp_path, store_)) == 0
    labels.append(led, {"source": "opensensemap", "action": "is_entity", "regime": "user_typed", "key": "sds011",
                        "entity_id": "b1", "sensor_id": "s1", "evidence": "e"}, recorded_at="2026-12-01T00:00:00Z")
    cmd = ["silver", "--source", "opensensemap", "--out", str(store_), "--ledger", str(led)]
    assert run_bench.main(["--run-dir", str(tmp_path / "r"), "--check-silver", "--", *cmd]) == 0
    m = metrics(tmp_path / "r")
    built = m["stages"]["silver_write"]
    inv = m["invariants"]
    assert built["calls"] == 1 and built["rows_processed"] > inv["quarantine_count"] > 0
    assert inv["idempotency_hash_match"] is True and inv["overlapping_valid_intervals"] == 0
    assert inv["overlapping_system_intervals"] == 0 and inv["silent_valid_time_gaps"] == 0
    assert inv["auto_matched_count"] is None and m["disk"]["silver_bytes"] > 0
    assert not list((tmp_path / "r").glob("replay-*"))
    with pytest.raises(SystemExit):
        run_bench.main(["--check-silver", "--", *command(tmp_path, store_)])
    with pytest.raises(SystemExit):
        run_bench.main(["--", *cmd, "--check-silver"])


def verdicts(*specs) -> list:
    """Entries straight from their fields, past the ledger's own checks: (target, recorded day, valid
    from day, valid to day), or (retracts, recorded day)."""
    from anchorkey.labels import Entry
    day = lambda d: None if d is None else dt.datetime(2026, 12, d, tzinfo=dt.timezone.utc)
    out = []
    for seq, s in enumerate(specs, start=1):
        if isinstance(s[0], int):
            out.append(Entry(seq, day(s[1]), "x", "retract", retracts=s[0]))
        else:
            out.append(Entry(seq, day(s[1]), "x", "is_entity", key="k", sensor_id=s[0], entity_id="b",
                             valid_from=day(s[2]), valid_to=day(s[3])))
    return out


@pytest.mark.parametrize("specs, holes", [
    ([("c1", 1, None, 5), ("c1", 1, 7, None)], [(5, 7)]),
    ([("c1", 1, 7, None), ("c1", 1, None, 5)], [(5, 7)]),                       # in any order
    ([("c1", 1, None, 5), ("c1", 1, 5, None)], []),                             # they touch
    ([("c1", 1, None, 5), ("c2", 1, 7, None)], []),                             # two targets
    ([("c1", 1, 3, 5)], []),                                                    # an edge is not a hole
    ([("c1", 1, 1, 9), ("c1", 1, 2, 3), ("c1", 1, 11, 12)], [(9, 11)]),
    ([("c1", 1, None, 3), ("c1", 1, 4, 6), ("c1", 1, 8, None)], [(3, 4), (6, 8)]),
])
def test_holes_between_the_verdicts_on_one_target(specs, holes):
    assert [(a.day, z.day) for _, a, z in check.valid_gaps(verdicts(*specs))] == holes


@pytest.mark.parametrize("specs, valid, system", [
    ([("c1", 1, None, None), ("c1", 2, None, None)], 1, 1),
    ([("c1", 1, None, 5), ("c1", 2, 5, None)], 0, 0),                           # valid times only touch
    ([("c1", 1, None, None), (1, 3), ("c1", 3, None, None)], 0, 0),             # corrected in one batch
    ([("c1", 1, None, None), ("c1", 2, None, None), (1, 3)], 0, 1),             # overlapped once, not now
    ([("c1", 1, None, None), ("c2", 1, None, None)], 0, 0),
])
def test_overlaps_now_and_at_any_time_in_the_ledgers_history(specs, valid, system):
    entries = verdicts(*specs)
    gone = {e.retracts for e in entries if e.action == "retract"}
    assert check.valid_overlaps([e for e in entries if e.seq not in gone]) == valid
    assert check.system_overlaps(entries) == system


def test_a_gap_that_a_broader_verdict_hides_is_counted_and_named(tmp_path, source, monkeypatch, capsys):
    from anchorkey import labels
    monkeypatch.setattr("anchorkey.pipeline.transport.check_clock", lambda url, ua: {"verdict": "local_ok", "_offset": 0.0})
    store_, led = tmp_path / "s", tmp_path / "ledger.jsonl"
    assert cli.main(command(tmp_path, store_)) == 0
    base = {"source": "opensensemap", "regime": "user_typed", "key": "sds011", "evidence": "e"}
    fix = {**base, "action": "same_as", "canonical": "pms7003", "entity_id": "b1", "sensor_id": "s1"}
    labels.append_batch(led, [{**base, "action": "is_entity"}, {**fix, "valid_to": "2026-11-30T06:00:00Z"},
                              {**fix, "valid_from": "2026-11-30T12:00:00Z"}], recorded_at="2026-12-01T00:00:00Z")
    cmd = ["silver", "--source", "opensensemap", "--out", str(store_), "--ledger", str(led)]
    assert run_bench.main(["--run-dir", str(tmp_path / "r"), "--check-silver", "--", *cmd]) == 0
    inv = metrics(tmp_path / "r")["invariants"]
    assert inv["silent_valid_time_gaps"] == 1 and inv["quarantine_count"] == 0       # nothing else shows it
    assert "GAP: no verdict on" in (err := capsys.readouterr().err) and "2026-11-30T06:00:00Z" in err


def test_a_crash_in_the_command_puts_the_functions_back(tmp_path, source, monkeypatch):
    def broken(self, path, purpose):
        raise RuntimeError("cable out")
    monkeypatch.setattr(HttpTransport, "fetch", broken)
    with pytest.raises(RuntimeError, match="cable out"):
        run_bench.main(["--run-dir", str(tmp_path / "r"), "--", *command(tmp_path, tmp_path / "s")])
    assert HttpTransport.fetch is broken
    assert metrics(tmp_path / "r")["status"] == "failed" and monitor_threads() == []


def test_a_command_that_exits_nonzero_is_a_failed_run(tmp_path, capsys):
    (tmp_path / "boxes.txt").write_text("# none\n", encoding="utf-8")
    args = ["run", "--source", "opensensemap", "--entities", str(tmp_path / "boxes.txt"), "--out", str(tmp_path / "s")]
    assert run_bench.main(["--", *args]) == 1
    found = list((tmp_path / "s-bench").glob("*/run_metrics.json"))
    assert len(found) == 1 and metrics(found[0].parent)["status"] == "failed"
