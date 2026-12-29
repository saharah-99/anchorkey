# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
Tests for the local store's logs, lock, crash marker and repair (pipeline.store, pipeline.run).

The pass is driven against the simulated openSenseMap of test_run, wrapped in a recorder that
writes real capture folders (anchorkey.manifest) with an HTTP Date per response, so repair and
rebuild work from the same files a live run leaves.

Promises:
  * LINEAGE: every stored reading names its capture; server_time is the response's Date.
  * CHANGE INDEX: one line per partition a pass added rows to; a re-pull adds none.
  * EVERY FETCHED ROW IS ACCOUNTED FOR: added + duplicates + conflicts + skipped (by reason).
  * IDENTITY TIMELINE: a line per change, A -> B -> A gives three, with the right
    prev_confirmed_at; a capture without a Date never erases a confirmation.
  * ONE WRITER: the lock is held during a pass only, and a killed process never leaves it held.
  * CRASHES: a crashed pass leaves its marker; repair restores exactly what the run should have
    logged (equal to a rebuild from bronze and captures), never changes an existing line, and
    removes the marker. A rebuild reproduces the live logs and keeps the files it replaces.
"""

from __future__ import annotations

import datetime as dt
import email.utils
import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from anchorkey.manifest import Attempt, Recorder
from anchorkey.pipeline import load_source
from anchorkey.pipeline import store
from anchorkey.pipeline.adapter import redact
from anchorkey.pipeline.checkpoint import Checkpoint
from anchorkey.pipeline.run import run_pass
from anchorkey.pipeline.sink import read_readings

from test_run import RULES, T0, FakeSource, series

UTC = dt.timezone.utc
H = dt.timedelta(hours=1)


class Crash(Exception):
    """Stands for the process dying mid-pass."""


class Recording:
    """FakeSource behind a recorder: each pass is a run folder with real capture lines."""

    def __init__(self, src: FakeSource, root: Path):
        self.src, self.root, self.n, self.local = src, root, 0, 1_700_000_000.0
        self.rec = None
        self.crash_after: int | None = None      # crash on the request after this many
        self.date_shift = {}                     # request number in the pass -> seconds added to Date
        self.calls = 0

    def new_run(self) -> str:
        self.n += 1
        self.calls = 0
        self.rec = Recorder(self.root / "captures", "run-opensensemap", pace=0.0, run_id=f"run{self.n:03d}",
                            source={"id": "opensensemap"}, tool={}, clock=lambda: self.local)
        return self.rec.run_id

    def fetch(self, path, purpose):
        self.calls += 1
        if self.crash_after is not None and self.calls > self.crash_after:
            raise Crash(f"killed before request {self.calls}")
        status, body = self.src.fetch(path, purpose)
        server = self.src.now + dt.timedelta(seconds=self.calls + self.date_shift.get(self.calls, 0))
        sent = self.local
        self.local += 0.5
        stored, applied = (redact(body, RULES) if purpose == "detail" and status == 200 else (body, []))
        hdrs = {"Date": email.utils.format_datetime(server, usegmt=True)}
        self.last = self.rec.record(RULES.base_url + path, purpose, [Attempt(sent, self.local, status, hdrs, body)],
                                    stored_body=stored, redaction=applied)
        return status, stored

    def last_capture(self):
        return self.last

    def pass_(self, entities, at, *, close=True):
        self.src.now = at
        run = self.new_run()
        try:
            return run_pass(RULES, entities, self.root, self.fetch, lambda: at,
                            capture=self.last_capture, run_id=run)
        finally:
            if close:
                self.rec.checkpoint()


def logs(root: Path) -> tuple[bytes, bytes]:
    return tuple((root / n).read_bytes() if (root / n).exists() else b"" for n in (store.CHANGES, store.TIMELINE))


def two_boxes():
    return FakeSource({"b1": {"s1": series(T0 - dt.timedelta(days=1), T0 + 30 * H),
                              "s2": series(T0 - dt.timedelta(days=1), T0 + 30 * H)},
                       "b2": {"s9": series(T0 - dt.timedelta(days=1), T0 + 30 * H, every=300)}})


# --------------------------------------------------------------------------- #
# Lineage, the change index, skipped rows.
# --------------------------------------------------------------------------- #
def test_stored_readings_name_their_capture_and_its_server_time(tmp_path):
    r = Recording(two_boxes(), tmp_path)
    r.pass_(["b1"], T0)
    rows = read_readings(tmp_path, "opensensemap", "b1", "s1")
    caps = {c["seq"]: c for c in map(json.loads, (tmp_path / "captures/run001/captures.jsonl").read_text().splitlines())}
    for row in rows:
        c = caps[row["capture_seq"]]
        assert row["capture_run"] == "run001" and row["capture_sha256"] == c["stored_sha256"]
        assert row["server_time"] == store.server_time(c["headers"]["date"])
        assert row["server_time"].endswith(".000Z")


def test_server_time_comes_from_the_date_header_not_the_local_clock(tmp_path):
    a, b = Recording(two_boxes(), tmp_path / "a"), Recording(two_boxes(), tmp_path / "b")
    b.local += 12 * 3600                                  # this machine's clock is 12 hours fast
    a.pass_(["b1"], T0)
    b.pass_(["b1"], T0)
    strip = lambda rows: [(x["observed_at"], x["server_time"], x["capture_seq"]) for x in rows]
    assert strip(read_readings(tmp_path / "a", "opensensemap", "b1", "s1")) == \
        strip(read_readings(tmp_path / "b", "opensensemap", "b1", "s1"))
    assert logs(tmp_path / "a")[0] == logs(tmp_path / "b")[0].replace(b"run001", b"run001")


def test_the_change_index_counts_each_partition_and_a_re_pull_adds_no_line(tmp_path):
    r = Recording(two_boxes(), tmp_path)
    rep = r.pass_(["b1", "b2"], T0)
    lines = store.read_log(tmp_path / store.CHANGES)
    assert rep.change_lines == len(lines) > 0
    for l in lines:
        day = tmp_path / "readings" / l["source"] / l["entity_id"] / l["sensor_id"] / f"{l['day']}.jsonl"
        assert l["rows_added"] == sum(1 for x in day.read_text().splitlines() if json.loads(x)["capture_run"] == "run001")
    assert sum(l["rows_added"] for l in lines) == rep.added
    before = logs(tmp_path)[0]
    r.src.now = T0                                        # the same pass again: only duplicates
    run = r.new_run()
    run_pass(RULES, ["b1", "b2"], tmp_path, r.fetch, lambda: T0 + dt.timedelta(minutes=1),
             capture=r.last_capture, run_id=run)
    assert logs(tmp_path)[0] == before


def test_every_fetched_row_is_added_a_duplicate_a_conflict_or_skipped(tmp_path):
    def fetch(path, purpose):
        if purpose == "detail":
            return 200, json.dumps({"_id": "b1", "sensors": [
                {"_id": "s1", "sensorType": "HDC1080", "unit": "°", "title": "Wind",
                 "lastMeasurement": {"createdAt": "2026-12-01T00:20:00.000Z", "value": None}}]}).encode()
        return 200, json.dumps([{"createdAt": "2026-12-01T00:10:00.000Z", "value": "1"},
                                {"createdAt": "2026-12-01T00:11:00.000Z", "value": None},
                                {"value": "3"}, "not an object"]).encode()
    rep = run_pass(RULES, ["b1"], tmp_path, fetch, lambda: T0)
    assert rep.skipped == {"null_value": 2, "missing_field": 1}
    fetched = 1 + 3                                       # 1 detail reading + 3 row objects
    assert rep.added + rep.duplicates + rep.conflicts + sum(rep.skipped.values()) == fetched


def test_a_conflict_names_the_capture_that_disagreed(tmp_path):
    src = two_boxes()
    r = Recording(src, tmp_path)
    r.pass_(["b1"], T0)
    i = (86400 - 600) // 150                              # the reading at T0 - 10 min, stored by pass 1
    t, v, up = src.boxes["b1"]["s1"][i]
    assert t == T0 - dt.timedelta(minutes=10)
    src.boxes["b1"]["s1"][i] = (t, v + 1, up)             # the source revises it
    r.pass_(["b1"], T0 + 24 * H)                          # the daily re-check fetches it again
    [c] = store.read_log(tmp_path / "conflicts.jsonl")
    assert c["capture_run"] == "run002" and c["capture_seq"] >= 1 and len(c["capture_sha256"]) == 64
    [row] = [x for x in read_readings(tmp_path, "opensensemap", "b1", "s1") if x["record_key"] == c["record_key"]]
    assert row["capture_run"] == "run001"                 # bronze keeps the first value and its lineage


# --------------------------------------------------------------------------- #
# The identity timeline.
# --------------------------------------------------------------------------- #
def ident(model, title="PM10", unit="µg/m³"):
    obs = [{"source": "opensensemap", "entity_id": "b1", "sensor_id": "s1", "field": "sensor_model",
            "raw": model, "key": model.lower(), "label": title},
           {"source": "opensensemap", "entity_id": "b1", "sensor_id": "s1", "field": "unit",
            "raw": unit, "key": unit, "label": None}]
    return store.identities(obs)


def lin(seq, at):
    return {"run": "r1", "seq": seq, "sha256": "a" * 64, "server_time": at}


def test_a_change_and_a_change_back_give_three_lines_with_the_right_confirmations():
    cp, last, out = Checkpoint("opensensemap"), {}, []
    for seq, (model, at) in enumerate([("SDS011", "2026-12-01T00:00:00.000Z"), ("SDS011", "2026-12-02T00:00:00.000Z"),
                                       ("PMS7003", "2026-12-03T00:00:00.000Z"), ("PMS7003", "2026-12-04T00:00:00.000Z"),
                                       ("SDS011", "2026-12-05T00:00:00.000Z")], start=1):
        found = ident(model)
        out += store.identity_lines(found, last, cp, lin(seq, at))
        store.confirm(cp, found, lin(seq, at))
    assert [(l["observed"]["sensor_model"], l["seen_at"][:10], l["prev_confirmed_at"] and l["prev_confirmed_at"][:10])
            for l in out] == [("SDS011", "2026-12-01", None), ("PMS7003", "2026-12-03", "2026-12-02"),
                              ("SDS011", "2026-12-05", "2026-12-04")]
    assert out[1]["labels"] == {"sensor_model": "PM10"} and out[1]["natural_keys"]["sensor_model"] == "pms7003"


def test_a_title_change_is_an_identity_change_too():
    cp, last = Checkpoint("opensensemap"), {}
    assert len(store.identity_lines(ident("SDS011", "PM10"), last, cp, lin(1, "2026-12-01T00:00:00.000Z"))) == 1
    assert len(store.identity_lines(ident("SDS011", "PM2.5"), last, cp, lin(2, "2026-12-02T00:00:00.000Z"))) == 1


def test_a_capture_without_a_date_never_erases_or_moves_a_confirmation():
    cp = Checkpoint("opensensemap")
    store.confirm(cp, ident("SDS011"), lin(1, "2026-12-02T00:00:00.000Z"))
    store.confirm(cp, ident("SDS011"), lin(2, None))
    assert cp.sensors["b1/s1"]["identity_confirmed_at"] == "2026-12-02T00:00:00.000Z"
    [line] = store.identity_lines(ident("PMS7003"), {("opensensemap", "b1", "s1"): ident("SDS011")[("opensensemap", "b1", "s1")]},
                                  cp, lin(3, None))
    assert line["seen_at"] is None and line["prev_confirmed_at"] == "2026-12-02T00:00:00.000Z"


def test_the_pass_logs_first_sight_and_saves_the_confirmation_with_it(tmp_path):
    r = Recording(two_boxes(), tmp_path)
    r.pass_(["b1"], T0)
    lines = store.read_log(tmp_path / store.TIMELINE)
    assert {(l["entity_id"], l["sensor_id"]) for l in lines} == {("b1", "s1"), ("b1", "s2")}
    assert all(l["prev_confirmed_at"] is None and l["capture_run"] == "run001" for l in lines)
    cp = Checkpoint.load(tmp_path, "opensensemap")
    assert cp.sensors["b1/s1"]["identity_confirmed_at"] == lines[0]["seen_at"]


# --------------------------------------------------------------------------- #
# The lock and the marker.
# --------------------------------------------------------------------------- #
def test_the_lock_excludes_a_second_writer_and_is_free_after_a_pass(tmp_path):
    with store.StoreLock(tmp_path):
        with pytest.raises(store.StoreBusy):
            with store.StoreLock(tmp_path, timeout=0.2, poll=0.05):
                pass
        with pytest.raises(store.StoreBusy):
            run_pass(RULES, ["b1"], tmp_path, two_boxes().fetch, lambda: T0, lock_timeout=0.2)
    run_pass(RULES, ["b1"], tmp_path, two_boxes().fetch, lambda: T0)
    with store.StoreLock(tmp_path, timeout=0.2):                  # released when the pass ended
        pass
    assert store.read_marker(tmp_path) is None


def test_a_killed_process_does_not_leave_the_lock_held(tmp_path):
    code = ("import os, sys; from anchorkey.pipeline.store import StoreLock; "
            "l = StoreLock(sys.argv[1]).__enter__(); print('held', flush=True); os._exit(9)")
    p = subprocess.run([sys.executable, "-c", code, str(tmp_path)], capture_output=True, text=True, timeout=60)
    assert p.stdout.strip() == "held" and p.returncode == 9
    with store.StoreLock(tmp_path, timeout=1.0):
        pass


# --------------------------------------------------------------------------- #
# Crashes and repair.
# --------------------------------------------------------------------------- #
def rebuilt(root: Path, tmp: Path) -> tuple[bytes, bytes]:
    copy = tmp / "rebuilt"
    shutil.copytree(root, copy)
    store.rebuild(RULES, copy)
    return logs(copy)


def test_a_crashed_pass_leaves_its_marker_and_repair_restores_what_it_should_have_logged(tmp_path):
    root = tmp_path / "store"
    r = Recording(two_boxes(), root)
    r.pass_(["b1", "b2"], T0)
    r.crash_after = 2                                     # killed after b1's two requests, before b2's
    with pytest.raises(Crash):
        r.pass_(["b1", "b2"], T0 + 2 * H, close=False)    # no manifest.json: captures.jsonl left unclosed
    assert store.read_marker(root) == {"run": "run002"}
    assert not (root / "captures/run002/manifest.json").exists()
    assert any(x.get("capture_run") == "run002" for x in read_readings(root, "opensensemap", "b1", "s1"))
    assert all(l["run"] == "run001" for l in store.read_log(root / store.CHANGES))
    before = logs(root)
    with store.StoreLock(root):
        result = store.repair_run(RULES, root, "run002")
    assert result["change_lines"] > 0 and store.read_marker(root) is None
    after = logs(root)
    assert after[0].startswith(before[0]) and after[1].startswith(before[1])   # nothing rewritten
    assert after == rebuilt(root, tmp_path)                                  # exactly what bronze says
    with store.StoreLock(root):                                              # a second repair adds nothing
        assert store.repair_run(RULES, root, "run002") == {"change_lines": 0, "identity_lines": 0}


def test_the_next_pull_repairs_a_leftover_marker_first(tmp_path):
    r = Recording(two_boxes(), tmp_path)
    r.crash_after = 2                                     # detail and one chunk done, one chunk not
    with pytest.raises(Crash):
        r.pass_(["b1"], T0, close=False)
    r.crash_after = None
    rep = r.pass_(["b1"], T0 + H)
    assert rep.repaired == "run001" and store.read_marker(tmp_path) is None
    assert {l["run"] for l in store.read_log(tmp_path / store.CHANGES)} == {"run001", "run002"}


def test_a_crash_between_the_detail_request_and_the_checkpoint_save_is_repaired(tmp_path, monkeypatch):
    root = tmp_path / "store"
    r = Recording(two_boxes(), root)

    def die(*a, **k):
        raise Crash("killed after the identity lines, before the confirmation was saved")
    monkeypatch.setattr(store, "confirm", die)
    with pytest.raises(Crash):
        r.pass_(["b1"], T0, close=False)
    monkeypatch.undo()
    assert len(store.read_log(root / store.TIMELINE)) == 2
    assert "identity_confirmed_at" not in Checkpoint.load(root, "opensensemap").sensors.get("b1/s1", {})
    with store.StoreLock(root):
        store.repair_run(RULES, root, "run001")
    cp = Checkpoint.load(root, "opensensemap")
    assert cp.sensors["b1/s1"]["identity_confirmed_at"] == store.read_log(root / store.TIMELINE)[0]["seen_at"]
    assert logs(root) == rebuilt(root, tmp_path)


def test_a_dormant_style_detail_only_crash_is_indexed_by_repair(tmp_path):
    # The first request of a box is a detail request; it stores each channel's newest reading.
    # Killed right after it, the run has bronze rows and no data capture at all.
    r = Recording(two_boxes(), tmp_path)
    r.crash_after = 1
    with pytest.raises(Crash):
        r.pass_(["b1"], T0, close=False)
    caps = store.read_log(tmp_path / "captures/run001/captures.jsonl")
    assert [c["purpose"] for c in caps] == ["detail"]
    with store.StoreLock(tmp_path):
        store.repair_run(RULES, tmp_path, "run001")
    lines = store.read_log(tmp_path / store.CHANGES)
    assert {(l["sensor_id"], l["rows_added"]) for l in lines} == {("s1", 1), ("s2", 1)}


def test_torn_last_lines_are_trimmed_and_not_counted(tmp_path):
    r = Recording(two_boxes(), tmp_path)
    r.pass_(["b1"], T0)
    (tmp_path / "captures/run001/captures.jsonl").open("ab").write(b'{"seq": 99, "purp')
    (tmp_path / store.CHANGES).open("ab").write(b'{"run": "run001", "sour')
    n = len(store.read_log(tmp_path / store.CHANGES))
    with store.StoreLock(tmp_path):
        assert store.repair_run(RULES, tmp_path, "run001")["change_lines"] == 0
    assert len(store.read_log(tmp_path / store.CHANGES)) == n
    assert (tmp_path / store.CHANGES).read_bytes().endswith(b"\n")


def test_rebuild_reproduces_the_live_logs_and_keeps_what_it_replaces(tmp_path):
    root = tmp_path / "store"
    r = Recording(two_boxes(), root)
    for h in (0, 1, 2, 24):                               # hourly, then the next day's re-check
        r.pass_(["b1", "b2"], T0 + h * H)
    live = logs(root)
    with store.StoreLock(root):
        result = store.rebuild(RULES, root)
    assert logs(root) == live
    assert sorted(result["kept"]) == ["changes.jsonl.replaced-1", "identity_timeline.jsonl.replaced-1"]
    assert (root / "changes.jsonl.replaced-1").read_bytes() == live[0]
    with store.StoreLock(root):
        store.rebuild(RULES, root)
    assert (root / "changes.jsonl.replaced-2").exists()   # never overwritten either


def test_rebuild_orders_captures_by_seq_even_when_the_date_steps_back(tmp_path):
    src = two_boxes()
    r = Recording(src, tmp_path)
    # Requests: b1 detail (1), b1 chunks (2, 3), b2 detail (4), b2 chunk (5). b2's detail gets a
    # Date 10 s BEFORE b1's: ordering captures by Date would put b2's identity lines first.
    r.date_shift = {4: -10}
    r.pass_(["b1", "b2"], T0)
    live = logs(tmp_path)
    assert [l["entity_id"] for l in store.read_log(tmp_path / store.TIMELINE)] == ["b1", "b1", "b2"]
    assert store.read_log(tmp_path / store.TIMELINE)[2]["seen_at"] < store.read_log(tmp_path / store.TIMELINE)[0]["seen_at"]
    with store.StoreLock(tmp_path):
        store.rebuild(RULES, tmp_path)
    assert logs(tmp_path) == live


def test_runs_are_ordered_by_earliest_date_then_start_then_id(tmp_path):
    for name, date, started in [("zz-late", "Tue, 01 Dec 2026 02:00:00 GMT", None),
                                ("aa-first", "Tue, 01 Dec 2026 01:00:00 GMT", None),
                                ("mm-nodate", None, None),
                                ("bb-tie", "Tue, 01 Dec 2026 02:00:00 GMT", "2026-12-01T01:59:00.000Z")]:
        d = tmp_path / "captures" / name
        d.mkdir(parents=True)
        hdr = {"date": date} if date else {}
        (d / "captures.jsonl").write_text(json.dumps({"seq": 1, "headers": hdr}) + "\n", encoding="utf-8")
        if started:
            (d / "manifest.json").write_text(json.dumps({"started_at_utc": started}), encoding="utf-8")
    assert store._run_order(tmp_path) == ["aa-first", "bb-tie", "zz-late", "mm-nodate"]
