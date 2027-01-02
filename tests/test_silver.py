# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
Tests for the silver builder (pipeline.silver), over stores written by real passes.

Promises:
  * INCREMENTAL EQUALS FULL, byte for byte, after any sequence of pulls, crashes, repairs, ledger edits
    and identity changes. `World.build` checks it on every build it makes, against both a full
    build of a copy of the store and a replay.
  * EVERY ROW IS RIGHT: `check_rows` works each row out again the slow, obvious way, from the public
    ledger API and the timeline, and compares.
  * ANY PAST BUILD CAN BE MADE AGAIN, or is refused with the reason.
  * BRONZE AND THE LOGS ARE NEVER WRITTEN.
"""

from __future__ import annotations

import datetime as dt
import itertools
import json
import random
import shutil
from pathlib import Path

import pytest

from anchorkey import cli, labels
from anchorkey.pipeline import silver, store
from anchorkey.pipeline.silver import SilverRefused, build, read_builds, replay

from test_run import RULES, T0, FakeSource, iso, series
from test_store import Crash, Recording

H, S = dt.timedelta(hours=1), dt.timedelta(seconds=1)
ts = lambda t: t.strftime("%Y-%m-%dT%H:%M:%SZ")
_tmp = itertools.count()


class Source(FakeSource):
    """FakeSource whose channels have a (model, unit, title) that can change."""

    def __init__(self, boxes, idents=None):
        super().__init__(boxes)
        self.idents = {**{(b, s): ("SDS011", "µg/m³", "PM10") for b in boxes for s in boxes[b]}, **(idents or {})}

    def fetch(self, path, purpose):
        status, body = super().fetch(path, purpose)
        if status == 200 and purpose == "detail":
            doc = json.loads(body)
            for s in doc["sensors"]:
                s["sensorType"], s["unit"], s["title"] = self.idents[(doc["_id"], s["_id"])]
            body = json.dumps(doc).encode()
        elif status == 200:
            body = json.dumps([{**r, "value": self.typed(r["value"])} for r in json.loads(body)]).encode()
        return status, body

    @staticmethod
    def typed(v):
        """The data endpoint sends numbers; the detail endpoint strings (S8)."""
        try:
            return float(v)
        except ValueError:
            return v


def tree(root: Path, *skip) -> dict:
    return {p.relative_to(root).as_posix(): p.read_bytes() for p in sorted(root.rglob("*"))
            if p.is_file() and p.name not in skip}


def silver_files(base: Path) -> dict:
    return tree(base, "manifest.json", "builds.jsonl")


def rows(base: Path, box=None, sensor=None) -> list[dict]:
    out = [json.loads(l) for p in sorted((base / "readings").rglob("*.jsonl"))
           for l in p.read_text(encoding="utf-8").split("\n") if l]
    return [r for r in out if box in (None, r["entity_id"]) and sensor in (None, r["sensor_id"])]


class World:
    def __init__(self, tmp: Path, boxes, idents=None):
        self.tmp, self.root, self.ledger = tmp, tmp / "store", tmp / "ledger.jsonl"
        self.src = Source(boxes, idents)
        self.rec = Recording(self.src, self.root)
        self.boxes = list(boxes)
        self.now = T0

    def pull(self, hours=1, crash_after=None):
        self.now += hours * H
        self.rec.crash_after = crash_after
        try:
            return self.rec.pass_(self.boxes, self.now)
        finally:
            self.rec.crash_after = None

    def say(self, *records, at=None):
        """Record one decision (a batch) a minute later, or at `at`."""
        if at is None:
            self.now += 60 * S
            at = self.now
        recs = [{"source": "opensensemap", "regime": "user_typed", "evidence": "a datasheet", **r}
                if r["action"] != "retract" else {"source": "opensensemap", "reason": "wrong", **r} for r in records]
        return labels.append_batch(self.ledger, recs, recorded_at=ts(at))

    def fresh(self) -> Path:
        return self.tmp / f"x{next(_tmp)}"

    def build(self, *, now=None, check=True, **kw) -> dict:
        if now is None:
            self.now += 60 * S
            now = self.now
        ledger = self.ledger if self.ledger.exists() else None
        before = tree(self.root)
        m = build(RULES, self.root, ledger, now=now, **kw)
        after = tree(self.root)
        outside = lambda t: {k: v for k, v in t.items() if not k.startswith("silver/") and k != "state/building"}
        assert outside(before) == outside(after)                      # bronze, logs, checkpoint untouched
        assert store.read_marker(self.root, "building") is None
        if check:
            self.check(m, ledger, now)
        return m

    def check(self, m, ledger, now):
        live = silver_files(self.root / "silver")
        copy = self.fresh()
        shutil.copytree(self.root, copy, ignore=shutil.ignore_patterns("silver", "captures"))
        assert build(RULES, copy, ledger, now=now)["mode"] == "full"
        assert silver_files(copy / "silver") == live
        dest = self.fresh()
        replay(RULES, self.root, ledger, m, dest)
        assert silver_files(dest) == live
        check_rows(self, m)
        shutil.rmtree(copy)
        shutil.rmtree(dest)


def check_rows(w: World, m: dict) -> None:
    """Each row against the inputs, worked out the obvious way."""
    p = lambda s: dt.datetime.fromisoformat(s.replace("Z", "+00:00"))
    led = labels.load(w.ledger) if w.ledger.exists() else labels.Ledger.from_lines([])
    captures = {l["stored_sha256"] for f in (w.root / "captures").rglob("captures.jsonl") for l in store.read_log(f)}
    timeline: dict = {}
    for l in store.read_log(w.root / store.TIMELINE):
        timeline.setdefault((l["entity_id"], l["sensor_id"]), []).append(l)
    bronze = {r["record_key"]: r for f in (w.root / "readings").rglob("*.jsonl")
              for r in map(json.loads, f.read_text(encoding="utf-8").splitlines())}
    chans: dict = {}
    got = rows(w.root / "silver")
    assert len(got) == len(bronze) == len({r["record_key"] for r in got})
    for r in got:
        chans.setdefault((r["entity_id"], r["sensor_id"]), []).append(r)
    for c, rs in chans.items():
        rs.sort(key=lambda r: p(r["observed_at"]))
        last = pair = None
        for r in rs:
            t, b, hist = p(r["observed_at"]), bronze[r["record_key"]], timeline[c]
            assert all(r[f] == b.get(f) for f in ("source", "observed_at", "server_time", "capture_sha256"))
            assert r["capture_sha256"] in captures and r["identity_capture_sha256"] in captures
            # identity in force
            cur, flag = hist[0], False
            for l in hist[1:]:
                if l["seen_at"] and t >= p(l["seen_at"]):
                    cur, flag = l, False
                elif l["seen_at"] and l["prev_confirmed_at"] and p(l["prev_confirmed_at"]) < t < p(l["seen_at"]):
                    flag = True
            key = cur["natural_keys"]["sensor_model"]
            assert (r["typed_name"], r["unit"], r["natural_key"], r["title"]) == \
                (cur["observed"]["sensor_model"], cur["observed"]["unit"], key, cur["labels"].get("sensor_model"))
            assert r["identity_bracketed"] == flag and r["identity_capture_sha256"] == cur["capture_sha256"]
            # verdict
            e = led.resolve(key, valid_at=t, as_of=m["as_of"], label=r["title"], entity_id=c[0], sensor_id=c[1]) \
                if key else None
            if e is None:
                assert (r["resolution"], r["evidence_grade"]) == \
                    (("unresolved", "Unresolved") if key else ("missing_key", None))
                assert r["anchor_id"] is None and r["verdict_seq"] is None
                anchor = None
            else:
                anchor = {"is_entity": e.key, "same_as": e.canonical, "not_an_entity": None}[e.action]
                assert (r["resolution"], r["verdict_seq"], r["evidence_grade"], r["anchor_id"]) == \
                    (e.action, e.seq, e.evidence_grade, anchor)
                assert e.covers(t) and ts(e.recorded_at) <= m["as_of"]
            # noise
            bound = RULES.noise_bound({**cur["natural_keys"], "sensor_model": anchor}) if anchor else None
            if pair is None or pair != (anchor, bound):
                last, pair = None, (anchor, bound)
            try:
                v = float(b["value"])
            except ValueError:
                assert (r["value"], r["deadband_status"], r["deadband_kept"], r["pinned"]) == \
                    (b["value"], "not_numeric", None, None)
                continue
            assert r["value"] == v and type(r["value"]) is float
            if bound is None:
                assert r["deadband_status"] == ("no_bound" if e else "no_verdict")
                assert r["deadband_kept"] is None and r["pinned"] is None
                continue
            assert r["deadband_status"] == "filtered"
            assert r["deadband_kept"] == (last is None or abs(v - last) > bound.bound)
            assert r["pinned"] == (bound.range_max is not None and v >= bound.range_max)
            if r["deadband_kept"]:
                last = v


def built_days(w: World, before: dict) -> set[str]:
    """Partitions whose bytes changed since `before`."""
    now = silver_files(w.root / "silver")
    return {k.removeprefix("readings/opensensemap/") for k in now
            if k.startswith("readings/") and now[k] != before.get(k)}


DAY1 = T0 - 24 * H                                     # the first reading: 2026-11-30T00:30
is_sds = {"action": "is_entity", "key": "sds011", "evidence_grade": "High"}


def two_boxes(tmp_path, hours=60, **kw) -> World:
    s = lambda every: series(DAY1, T0 + hours * H, every=every)
    return World(tmp_path, {"b1": {"s1": s(900), "s2": s(900)}, "b2": {"s9": s(1800)}}, **kw)


# --------------------------------------------------------------------------- #
# Incremental builds.
# --------------------------------------------------------------------------- #
def test_new_readings_a_build_with_nothing_new_and_what_each_rebuilds(tmp_path):
    w = two_boxes(tmp_path)
    w.say(is_sds)
    w.pull()
    first = w.build()
    assert (first["mode"], first["full_because"], first["build"]) == ("full", "no earlier build", 1)
    again = w.build()
    assert (again["mode"], again["partitions_built"]) == ("incremental", 0)
    w.pull()
    m = w.build()
    assert m["mode"] == "incremental" and m["partitions_built"] == 3        # today, once per channel
    assert [b["build"] for b in read_builds(w.root)] == [1, 2, 3]
    assert {r["deadband_status"] for r in rows(w.root / "silver")} == {"filtered"}


def test_a_late_reading_in_a_built_day_is_filled_in_and_corrects_what_follows(tmp_path):
    hole = (T0 + 20 * H, T0 + 23.4 * H)                    # the end of 2026-12-01, uploaded days later
    vals = [(t, 5.0 if t < hole[0] else 90.0 if t < hole[1] else 5.1, up)
            for t, _, up in series(DAY1, T0 + 200 * H, every=900, late={hole: T0 + 100 * H})]
    w = World(tmp_path, {"b1": {"s1": vals}})
    w.say(is_sds)
    for h in (1, 24, 24, 24, 24):
        w.pull(h)
        w.build()
    before = silver_files(w.root / "silver")
    kept = lambda: [r["observed_at"][:10] for r in rows(w.root / "silver") if r["deadband_kept"]]
    assert kept() == ["2026-11-30"]                        # flat so far
    while not (w.root / "late_arrivals.jsonl").is_file():  # the weekly sweep finds them
        w.pull(24)
    assert w.build()["mode"] == "incremental"
    assert kept() == ["2026-11-30", "2026-12-01", "2026-12-02"]     # 90 is a move; so is 5.1 after it
    changed = built_days(w, before)
    assert {"b1/s1/2026-12-01.jsonl", "b1/s1/2026-12-02.jsonl"} <= changed
    assert "b1/s1/2026-12-03.jsonl" not in changed


@pytest.mark.parametrize("scope, touched", [
    ({"entity_id": "b1", "sensor_id": "s1"}, {"b1/s1"}),
    ({"entity_id": "b1"}, {"b1/s1", "b1/s2"}),
    ({"entity_id": "b1", "label": "PM2.5"}, {"b1/s2"}),
    ({"label": "PM2.5"}, {"b1/s2"}),
    ({}, {"b1/s1", "b1/s2", "b2/s9"}),
])
def test_a_scoped_verdict_and_its_retract_touch_only_their_scope(tmp_path, scope, touched):
    w = two_boxes(tmp_path, idents={("b1", "s2"): ("SDS011", "µg/m³", "PM2.5")})
    w.pull()
    w.build()
    start = silver_files(w.root / "silver")
    e = w.say({**is_sds, **scope})[0]
    m = w.build()
    assert m["mode"] == "incremental"
    assert {"/".join(k.split("/")[:2]) for k in built_days(w, start)} == touched
    w.say({"action": "retract", "retracts": e.seq})
    assert w.build()["mode"] == "incremental"
    assert silver_files(w.root / "silver") == start


def test_a_bounded_verdict_rebuilds_the_days_it_covers_then_stops(tmp_path):
    w = two_boxes(tmp_path, hours=100)
    w.say({"action": "is_entity", "key": "sds011", "entity_id": "b1"})
    for h in (1, 24, 24, 24):
        w.pull(h)
    w.build()
    before = silver_files(w.root / "silver")
    a, z = T0 + 10 * H, T0 + 14 * H
    w.say({"action": "not_an_entity", "key": "sds011", "entity_id": "b1", "sensor_id": "s1",
           "valid_from": ts(a), "valid_to": ts(z)})
    m = w.build()
    assert "b1/s1/2026-12-01.jsonl" in built_days(w, before)
    # The filter meets the old build's state again long before the last day.
    assert m["partitions_built"] < sum(1 for k in before if k.startswith("readings/opensensemap/b1/s1"))
    got = [r for r in rows(w.root / "silver", "b1", "s1") if r["resolution"] == "not_an_entity"]
    assert got and all(iso(a) <= r["observed_at"] < iso(z) and r["deadband_status"] == "no_bound" for r in got)


def test_an_identity_that_changes_and_changes_back(tmp_path):
    w = two_boxes(tmp_path, hours=120)
    w.say(is_sds)
    w.say({"action": "same_as", "key": "sds01l", "canonical": "sds011"})
    for ident in ("SDS011", "DHT22", "SDS011", "SDS011"):
        w.src.idents[("b1", "s1")] = (ident, "µg/m³", "PM10")
        w.pull(24)
        w.build()
    lines = [l for l in store.read_log(w.root / store.TIMELINE) if l["sensor_id"] == "s1"]
    assert [l["observed"]["sensor_model"] for l in lines] == ["SDS011", "DHT22", "SDS011"]
    got = rows(w.root / "silver", "b1", "s1")
    assert {r["typed_name"] for r in got} == {"SDS011", "DHT22"} and any(r["identity_bracketed"] for r in got)
    # A verdict on the old identity reaches exactly the days it was in force, bracketed ones included.
    before = silver_files(w.root / "silver")
    w.say({"action": "is_entity", "key": "dht22"})
    assert w.build()["mode"] == "incremental"
    assert built_days(w, before) and all(k.startswith("b1/s1/") for k in built_days(w, before))
    old = [r for r in rows(w.root / "silver", "b1", "s1") if r["natural_key"] == "dht22"]
    assert {r["anchor_id"] for r in old} == {"dht22"} and any(r["identity_bracketed"] for r in old)


def test_a_new_identity_flags_the_bracket_on_a_day_that_gained_no_reading(tmp_path):
    vals = [r for r in series(DAY1, T0 + 60 * H, every=900) if not T0 + 22 * H <= r[0] < T0 + 24 * H]
    w = World(tmp_path, {"b1": {"s1": vals}})
    w.say(is_sds)
    w.pull(1)
    w.pull(22)                                             # 2026-12-01 23:30, everything of that day is in
    w.build()
    before = silver_files(w.root / "silver")
    w.src.idents[("b1", "s1")] = ("DHT22", "%", "air")
    w.pull(3)                                              # the next day's re-check sees the new identity
    assert w.build()["mode"] == "incremental"
    assert "b1/s1/2026-12-01.jsonl" in built_days(w, before)
    day = [r for r in rows(w.root / "silver") if r["observed_at"].startswith("2026-12-01")]
    assert not day[0]["identity_bracketed"] and day[-1]["identity_bracketed"]


def test_a_day_with_every_reading_dropped_carries_the_state_into_a_new_process(tmp_path):
    flat = [(DAY1 + i * 900 * S, 5.0, DAY1 + i * 900 * S + 10 * S) for i in range(3 * 96 - 4)]
    flat += [(T0 + 80 * H + i * 900 * S, 5.1 + i, T0 + 80 * H + i * 900 * S) for i in range(4)]     # a gap of days
    w = World(tmp_path, {"b1": {"s1": flat}})
    w.say(is_sds)
    for h in (1, 24, 24, 24, 12):
        w.pull(h)
        assert w.build()["build"]
    by_day: dict = {}
    for r in rows(w.root / "silver"):
        by_day.setdefault(r["observed_at"][:10], []).append(r["deadband_kept"])
    assert by_day["2026-12-01"] and not any(by_day["2026-12-01"]) and not any(by_day["2026-12-02"])
    assert "2026-12-03" not in by_day
    last_day = sorted(by_day)[-1]
    assert by_day[last_day] == [False, True, True, True]      # 5.1 is still compared with day one's 5.0


def test_a_unit_change_restarts_the_filter_though_both_bounds_are_the_same(tmp_path):
    w = World(tmp_path, {"b1": {"s1": [(t, 100.0, up) for t, _, up in series(DAY1, T0 + 60 * H, every=900)]}},
              {("b1", "s1"): ("HDC1080", "%", "air")})
    w.say({"action": "is_entity", "key": "hdc1080"})
    w.pull()
    w.build()
    w.src.idents[("b1", "s1")] = ("HDC1080", "°C", "air")
    w.pull(24)
    w.pull(24)
    assert w.build()["mode"] == "incremental"
    got = rows(w.root / "silver")
    kept = [r for r in got if r["deadband_kept"]]
    assert [r["unit"] for r in kept] == ["%", "°C"]
    assert all(r["pinned"] == (r["unit"] == "%") for r in got)


# --------------------------------------------------------------------------- #
# Time.
# --------------------------------------------------------------------------- #
def test_a_verdict_from_the_second_the_build_starts_waits_for_the_next_build(tmp_path):
    w = two_boxes(tmp_path)
    w.pull()
    at = w.now + 100 * S
    w.say(is_sds, at=at)
    m = w.build(now=at + dt.timedelta(milliseconds=700))
    assert m["ledger"]["seq"] == 0 and {r["resolution"] for r in rows(w.root / "silver")} == {"unresolved"}
    m = w.build(now=at + 1 * S)
    assert (m["mode"], m["ledger"]["seq"]) == ("incremental", 1)
    assert {r["resolution"] for r in rows(w.root / "silver")} == {"is_entity"}


@pytest.mark.parametrize("skew", [60, -60])
def test_a_local_clock_off_by_a_minute_loses_no_row(tmp_path, skew):
    w = two_boxes(tmp_path)
    for _ in range(3):
        w.pull()
        w.build(now=w.now + skew * S)
    w.pull(0.01)
    w.build(now=w.now + skew * S)


# --------------------------------------------------------------------------- #
# Crashes, repairs, changed inputs.
# --------------------------------------------------------------------------- #
def test_a_crashed_pass_is_refused_until_repaired(tmp_path):
    w = two_boxes(tmp_path)
    w.pull()
    w.build()
    with pytest.raises(Crash):
        w.pull(1, crash_after=2)
    before = tree(w.root)
    with pytest.raises(SilverRefused, match="run002.*repair --run run002"):
        w.build(check=False)
    assert tree(w.root) == before
    store.repair_run(RULES, w.root, "run002")
    assert w.build()["mode"] == "incremental"


def test_a_killed_build_leaves_its_marker_and_the_next_is_full_however_often_it_dies(tmp_path, monkeypatch):
    w = two_boxes(tmp_path)
    w.pull()
    w.build()
    w.say(is_sds)
    real, calls = silver._put, itertools.count()

    def dies(path, text):
        if next(calls) == 3:
            raise Crash("killed")
        real(path, text)

    for _ in range(2):                                    # the build, then its recovery
        calls = itertools.count()
        monkeypatch.setattr(silver, "_put", dies)
        with pytest.raises(Crash):
            build(RULES, w.root, w.ledger, now=w.now + 60 * S)
        assert store.read_marker(w.root, "building") is not None
    monkeypatch.setattr(silver, "_put", real)
    m = w.build()
    assert (m["mode"], m["full_because"]) == ("full", "an earlier build was interrupted")


def test_a_changed_input_forces_a_full_build_and_says_which(tmp_path):
    w = two_boxes(tmp_path)
    w.say({**is_sds, "note": "first"})
    w.pull()
    w.build()
    w.ledger.write_text(w.ledger.read_text(encoding="utf-8").replace("first", "other"), encoding="utf-8")
    assert "the ledger" in w.build()["full_because"]
    log = w.root / store.CHANGES
    lines = log.read_text(encoding="utf-8").splitlines(keepends=True)
    log.write_text("".join(lines[::-1]), encoding="utf-8", newline="\n")
    assert store.CHANGES in w.build()["full_because"]
    assert w.build(full=True)["full_because"] == "asked for"


def test_who_decided_is_in_the_ledger_and_not_in_silver(tmp_path):
    w, named = two_boxes(tmp_path / "a"), two_boxes(tmp_path / "b")
    for x, by in ((w, {}), (named, {"decided_by": "R.S."})):
        x.say({**is_sds, **by})
        x.pull()
        x.build()
    assert silver_files(w.root / "silver") == silver_files(named.root / "silver")
    assert w.ledger.read_bytes() != named.ledger.read_bytes()


def test_a_torn_last_log_line_is_not_counted_and_not_cut(tmp_path):
    w = two_boxes(tmp_path)
    w.pull()
    whole = w.build()
    with open(w.root / store.CHANGES, "ab") as f:
        f.write(b'{"run": "ru')
    m = w.build()
    assert m["changes"] == whole["changes"] and m["mode"] == "incremental"


def test_a_partition_the_index_does_not_explain_stops_the_build(tmp_path):
    w = two_boxes(tmp_path)
    w.pull()
    day = next((w.root / "readings").rglob("2026-12-01.jsonl"))
    lines = day.read_text(encoding="utf-8").splitlines(keepends=True)
    day.write_text("".join(lines[1:]), encoding="utf-8", newline="\n")
    with pytest.raises(SilverRefused, match="disagree on .*run001 left"):
        build(RULES, w.root, None, now=w.now)
    store.rebuild(RULES, w.root)
    assert w.build()["mode"] == "full"


def test_readings_that_name_no_capture_are_refused(tmp_path):
    w = two_boxes(tmp_path)
    w.pull()
    day = next((w.root / "readings").rglob("2026-12-01.jsonl"))
    old = [{k: v for k, v in json.loads(l).items() if not k.startswith("capture_")}
           for l in day.read_text(encoding="utf-8").splitlines()]
    day.write_text("".join(store._dumps(r) for r in old), encoding="utf-8", newline="\n")
    with pytest.raises(SilverRefused, match="name no capture"):
        build(RULES, w.root, None, now=w.now)


def test_a_partition_no_input_explains_is_removed_by_a_full_build(tmp_path):
    w = two_boxes(tmp_path)
    w.pull()
    w.build()
    stray = w.root / "silver" / "readings" / "opensensemap" / "b1" / "s1" / "2020-01-01.jsonl"
    stray.write_text("{}\n", encoding="utf-8")
    w.build(full=True)
    assert not stray.exists()


# --------------------------------------------------------------------------- #
# Replay.
# --------------------------------------------------------------------------- #
def test_every_past_build_replays_after_later_passes_verdicts_and_a_log_rebuild(tmp_path):
    w = two_boxes(tmp_path)
    kept = {}
    for i in range(4):
        w.pull()
        if i == 1:
            w.say(is_sds)
        if i == 2:
            w.say({"action": "retract", "retracts": 1}, {"action": "not_an_entity", "key": "sds011"})
        m = w.build()
        kept[m["build"]] = silver_files(w.root / "silver")
    store.rebuild(RULES, w.root)
    w.pull()
    w.build()
    for m in read_builds(w.root)[:4]:
        dest = w.fresh()
        replay(RULES, w.root, w.ledger, m, dest)
        assert silver_files(dest) == kept[m["build"]]


@pytest.mark.parametrize("what", ["rules_sha256", "ledger", "changes", "timeline"])
def test_replay_refuses_a_changed_input_by_name(tmp_path, what):
    w = two_boxes(tmp_path)
    w.say(is_sds)
    w.pull()
    m = w.build()
    bad = {**m, what: "0" * 64} if what == "rules_sha256" else {**m, what: {**m[what], "sha256": "0" * 64}}
    name = {"rules_sha256": "rules file", "ledger": "ledger", "changes": store.CHANGES, "timeline": store.TIMELINE}[what]
    dest = w.fresh()
    with pytest.raises(SilverRefused, match=name):
        replay(RULES, w.root, w.ledger, bad, dest)
    assert not dest.exists()


def test_replay_wants_an_empty_folder_outside_the_store(tmp_path):
    w = two_boxes(tmp_path)
    w.pull()
    m = w.build()
    with pytest.raises(SilverRefused, match="outside"):
        replay(RULES, w.root, None, m, w.root / "again")
    with pytest.raises(SilverRefused, match="not empty"):
        replay(RULES, w.root, None, m, tmp_path)


# --------------------------------------------------------------------------- #
# Row edges.
# --------------------------------------------------------------------------- #
def timeline_store(tmp_path, lines) -> World:
    """A store whose one channel has exactly these timeline edits: (model, prev_confirmed_at, seen_at)."""
    w = World(tmp_path, {"b1": {"s1": series(DAY1, T0, every=600)}})
    w.pull()
    base = store.read_log(w.root / store.TIMELINE)[0]
    out = [base] + [{**base, "observed": {**base["observed"], "sensor_model": m},
                     "natural_keys": {**base["natural_keys"], "sensor_model": m.lower()},
                     "prev_confirmed_at": c and iso(c), "seen_at": s and iso(s)} for m, c, s in lines]
    (w.root / store.TIMELINE).write_text("".join(store._dumps(l) for l in out), encoding="utf-8", newline="\n")
    return w


def names(w: World) -> dict:
    return {r["observed_at"]: (r["typed_name"], r["identity_bracketed"]) for r in rows(w.root / "silver")}


def test_the_bracket_is_strict_on_both_sides(tmp_path):
    a, b = DAY1 + 60 * 600 * S, DAY1 + 70 * 600 * S
    w = timeline_store(tmp_path, [("A", a, b)])
    w.build()
    n = names(w)
    assert n[iso(a)] == ("SDS011", False) and n[iso(a + 600 * S)] == ("SDS011", True)
    assert n[iso(b - 600 * S)] == ("SDS011", True) and n[iso(b)] == ("A", False)


def test_two_identities_seen_in_one_second_and_ones_with_no_time(tmp_path):
    t = DAY1 + 60 * 600 * S
    w = timeline_store(tmp_path, [("A", DAY1, t), ("B", t, t), ("C", t, None), ("D", None, t + 6000 * S)])
    m = w.build()
    n = names(w)
    assert m["identity_lines_without_time"] == 1
    assert n[iso(t)] == n[iso(t + 5400 * S)] == ("B", False)       # A's stretch is empty; C has no time to start
    assert n[iso(t + 6000 * S)] == ("D", False)                    # and D no bracket
    assert {v[0] for v in n.values()} == {"SDS011", "B", "D"}


def test_strings_and_numbers_become_one_type_and_a_word_passes_through(tmp_path):
    w = World(tmp_path, {"b1": {"s1": series(DAY1, T0, every=600)}}, {("b1", "s1"): ("BME280", "%", "Feuchte")})
    w.say({"action": "is_entity", "key": "bme280"})
    w.pull()
    day = sorted((w.root / "readings").rglob("*.jsonl"))[0]
    got = [json.loads(l) for l in day.read_text(encoding="utf-8").splitlines()]
    for r, v in zip(got, ("100", 100, 100.4, "off\u2028line", "1e999", True)):
        r["value"] = v
    day.write_text("".join(store._dumps(r) for r in got), encoding="utf-8", newline="\n")
    build(RULES, w.root, w.ledger, now=w.now + 120 * S)
    out = rows(w.root / "silver")[:6]
    assert [r["value"] for r in out] == [100.0, 100.0, 100.4, "off\u2028line", "1e999", True]
    assert [type(r["value"]) for r in out[:3]] == [float] * 3
    assert [r["deadband_kept"] for r in out] == [True, False, True, None, None, None]
    assert [r["deadband_status"] for r in out] == ["filtered"] * 3 + ["not_numeric"] * 3
    assert [r["pinned"] for r in out] == [True] * 3 + [None] * 3


def test_a_name_with_no_key_and_a_name_with_no_verdict(tmp_path):
    w = two_boxes(tmp_path, idents={("b1", "s1"): ("-", "µg/m³", "PM10"), ("b2", "s9"): ("XYZ", "lux", "Light")})
    w.say(is_sds)
    w.pull()
    w.build()
    one = {(r["sensor_id"], r["resolution"], r["evidence_grade"], r["deadband_status"]) for r in rows(w.root / "silver")}
    assert one == {("s1", "missing_key", None, "no_verdict"), ("s2", "is_entity", "High", "filtered"),
                   ("s9", "unresolved", "Unresolved", "no_verdict")}


@pytest.mark.parametrize("ch", ["\u2028", "\u2029", "\x85"])
def test_a_line_separator_in_a_name_or_a_title_stops_nothing(tmp_path, ch):
    """Characters str.splitlines cuts at and JSON does not escape. The first pull wrote them and every
    later one died reading them back."""
    from anchorkey.pipeline.queue import build_queue
    w = two_boxes(tmp_path, idents={("b1", "s1"): (f"SDS{ch}011", "µg/m³", "PM10"),
                                    ("b1", "s2"): ("SDS011", "µg/m³", f"PM{ch}10")})
    w.say(is_sds)
    w.pull()
    w.build()
    with pytest.raises(Crash):
        w.pull(24, crash_after=4)
    store.repair_run(RULES, w.root, "run002")
    w.pull()
    assert w.build()["mode"] == "incremental"
    assert store.rebuild(RULES, w.root)["identity_lines"] == 3
    w.pull()
    w.build()
    assert f"SDS{ch}011" in {r["typed_name"] for r in rows(w.root / "silver", "b1", "s1")}
    with_log = build_queue(RULES, w.root)
    (w.root / store.TIMELINE).unlink()                     # a store from before the timeline: identity rows
    assert [i["keys"] for i in build_queue(RULES, w.root)["items"]] == [i["keys"] for i in with_log["items"]]


def test_wrong_source_is_refused(tmp_path):
    w = two_boxes(tmp_path)
    w.pull()
    labels.append(w.ledger, {"source": "smartcitizen", "action": "is_entity", "regime": "curated", "key": "x",
                             "evidence": "e"}, recorded_at=ts(w.now))
    with pytest.raises(SilverRefused, match="smartcitizen"):
        build(RULES, w.root, w.ledger, now=w.now)


# --------------------------------------------------------------------------- #
# Any sequence at all.
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("seed", range(12))
def test_any_sequence_of_events_leaves_what_a_full_build_would(tmp_path, seed):
    rnd = random.Random(seed)
    late = {(T0 + 5 * H, T0 + 9 * H): T0 + 30 * H, (DAY1 + 3 * H, DAY1 + 5 * H): T0 + 26 * H}
    mk = lambda every: [(t, 50 + rnd.choice((0, 0.05, 0.2, 5, 50)), up)
                        for t, _, up in series(DAY1, T0 + 200 * H, every=every, late=late)]
    idents = [("SDS011", "µg/m³", "PM10"), ("SDS011", "µg/m³", "PM2.5"), ("HDC1080", "%", "air"),
              ("HDC1080", "°C", "air"), ("BME280", "%", "air"), ("-", "%", None), ("HHDC1080", "%", "PM10")]
    w = World(tmp_path, {"b1": {"s1": mk(1800), "s2": mk(3600)}, "b2": {"s9": mk(2700)}},
              {c: rnd.choice(idents) for c in (("b1", "s1"), ("b1", "s2"), ("b2", "s9"))})
    modes = []

    def verdict():
        key = rnd.choice(["sds011", "hdc1080", "bme280", "hhdc1080"])
        act = rnd.choice(["is_entity", "not_an_entity", "same_as"])
        scope = rnd.choice([{}, {"entity_id": "b1"}, {"entity_id": "b1", "sensor_id": "s1"}, {"label": "PM10"},
                            {"entity_id": "b2", "label": "air"}])
        span = sorted(rnd.sample(range(-24, 120), 2))
        when = rnd.choice([{}, {"valid_from": ts(T0 + span[0] * H)},
                           {"valid_from": ts(T0 + span[0] * H), "valid_to": ts(T0 + span[1] * H)}])
        r = {"action": act, "key": key, **scope, **when}
        if act == "same_as":
            r["canonical"] = rnd.choice([k for k in ("sds011", "hdc1080", "bme280") if k != key])
        w.say(r)

    w.pull()
    w.build()
    for _ in range(14):
        what = rnd.choice(["pull", "pull", "pull", "verdict", "verdict", "retract", "ident", "crash", "rebuild"])
        try:
            if what == "pull":
                w.pull(rnd.choice([1, 6, 24, 30]))
            elif what == "verdict":
                verdict()
            elif what == "retract" and w.ledger.exists():
                w.say({"action": "retract", "retracts": rnd.randint(1, len(labels.load(w.ledger)))})
            elif what == "ident":
                w.src.idents[rnd.choice(list(w.src.idents))] = rnd.choice(idents)
                w.pull(24)
            elif what == "crash":
                w.pull(rnd.choice([1, 24]), crash_after=rnd.randint(1, 5))
            elif what == "rebuild" and rnd.random() < 0.3:
                store.rebuild(RULES, w.root)
        except labels.LedgerError:
            pass                                          # a verdict the ledger refuses changes nothing
        except Crash:
            store.repair_run(RULES, w.root, w.rec.rec.run_id)
        if rnd.random() < 0.7:
            modes.append(w.build()["mode"])
    modes.append(w.build()["mode"])
    assert "incremental" in modes


# --------------------------------------------------------------------------- #
# The command.
# --------------------------------------------------------------------------- #
def test_the_command_builds_replays_and_refuses(tmp_path, monkeypatch, capsys):
    from anchorkey.pipeline import transport
    monkeypatch.setattr(transport, "check_clock", lambda url, ua: {"verdict": "local_ok", "_offset": 0.0})
    w = two_boxes(tmp_path)
    w.say(is_sds)
    w.pull()
    cmd = ["silver", "--source", "opensensemap", "--out", str(w.root), "--ledger", str(w.ledger)]
    assert cli.main(cmd) == 0
    assert json.loads(capsys.readouterr().out)["mode"] == "full"
    assert cli.main([*cmd, "--replay", "1", "--to", str(tmp_path / "again")]) == 0
    assert silver_files(tmp_path / "again") == silver_files(w.root / "silver")
    assert cli.main([*cmd, "--replay", "9", "--to", str(tmp_path / "no")]) == 1
    assert cli.main([*cmd, "--replay", "1"]) == 1
    assert cli.main([*cmd[:-1], str(tmp_path / "typo.jsonl")]) == 1
    assert "no ledger at" in capsys.readouterr().err
    monkeypatch.setattr(transport, "check_clock", lambda url, ua: {"verdict": "clock_unresolved", "_offset": None})
    assert cli.main(cmd) == 2


def test_the_command_says_when_a_verdict_was_too_recent_to_use(tmp_path, monkeypatch, capsys):
    """A build cannot see the second it starts in, or a line stamped by a clock that runs ahead. The
    build stays as it is; the note names the time from which one uses the line, and that time works."""
    from anchorkey.pipeline import transport
    w = two_boxes(tmp_path)
    w.say(is_sds)
    w.pull()
    cmd = ["silver", "--source", "opensensemap", "--out", str(w.root), "--ledger", str(w.ledger)]
    ahead = lambda s: monkeypatch.setattr(transport, "check_clock", lambda url, ua: {"verdict": "local_ok", "_offset": s})
    ahead(0.0)
    assert cli.main(cmd) == 0
    assert "NOTE" not in capsys.readouterr().err                      # every line used: nothing to say

    recorded = dt.datetime.now(dt.timezone.utc).replace(microsecond=0) + 90 * S
    labels.append(w.ledger, {"source": "opensensemap", "action": "is_entity", "regime": "user_typed",
                             "key": "bme280", "evidence": "https://example.org/bme280"}, recorded_at=ts(recorded))
    assert cli.main(cmd) == 0
    out, err = capsys.readouterr()
    assert json.loads(out)["ledger"]["seq"] == 1                      # stdout is still one JSON object
    assert "NOTE: 1 ledger line(s) not used" in err and ts(recorded + S) in err

    ahead((recorded + S - dt.datetime.now(dt.timezone.utc)).total_seconds())      # build at the named time
    assert cli.main(cmd) == 0
    out, err = capsys.readouterr()
    assert json.loads(out)["ledger"]["seq"] == 2 and "NOTE" not in err
    assert cli.main([*cmd, "--replay", "2", "--to", str(tmp_path / "again")]) == 0
    assert "NOTE" not in capsys.readouterr().err                      # a replay leaves later lines out on purpose


def test_check_silver_passes_a_good_build_and_fails_a_damaged_one(tmp_path, monkeypatch, capsys):
    from anchorkey.pipeline import transport
    monkeypatch.setattr(transport, "check_clock", lambda url, ua: {"verdict": "local_ok", "_offset": 0.0})
    w = two_boxes(tmp_path)
    w.say(is_sds)
    w.pull()
    cmd = ["silver", "--source", "opensensemap", "--out", str(w.root), "--ledger", str(w.ledger), "--check-silver"]
    assert cli.main(cmd) == 0
    out, err = capsys.readouterr()
    inv = json.loads(out)["invariants"]                               # stdout is still one JSON object
    assert inv["idempotency_hash_match"] is True and inv["quarantine_count"] == 0
    assert "CHECK PASSED" in err and "invariants" not in read_builds(w.root)[-1]

    damaged = next((w.root / "silver" / "readings").rglob("*.jsonl"))
    damaged.write_bytes(damaged.read_bytes().replace(b'"sds011"', b'"pms7003"', 1))
    assert cli.main(cmd) == 1                                         # nothing changed, so the build leaves it
    out, err = capsys.readouterr()
    assert json.loads(out)["invariants"]["idempotency_hash_match"] is False
    assert "CHECK FAILED: idempotency_hash_match" in err
    assert cli.main([*cmd, "--replay", "1", "--to", str(tmp_path / "x")]) == 1


def test_a_check_that_another_build_ran_into_is_refused(tmp_path, monkeypatch):
    from anchorkey.pipeline import check
    w = two_boxes(tmp_path)
    w.say(is_sds)
    w.pull()
    w.build()
    real = silver.replay

    def replay_then_build(*a, **kw):
        out = real(*a, **kw)
        w.build()
        return out
    monkeypatch.setattr(silver, "replay", replay_then_build)
    with pytest.raises(SilverRefused, match="another build ran"):
        check.check(RULES, w.root, w.ledger)
