# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
Tests for `anchorkey run` (pipeline.run) against a simulated openSenseMap.

Each simulated reading has a time and an UPLOAD time, so the source can deliver readings late,
as a buffering device or a platform outage does. The run is driven pass by pass with a controlled
clock, using the bundled openSenseMap rules (hourly range-catchup, per-box dormant probes every 6 h,
daily re-check of the previous day, 7-day sweep).

Promises:
  * NOTHING ON TIME IS LOST, and repeating a pass changes nothing.
  * LATE DATA IS CAUGHT: hours late by the daily re-check, days late by the sweep, and every late
    reading found is logged with when it was found.
  * A DORMANT BOX COSTS ONLY ITS PROBES, and its backlog is fetched when it wakes.
  * A FAILED REQUEST LOSES NOTHING: the checkpoint stays at the last success.
"""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import pytest

from anchorkey.pipeline import load_source
from anchorkey.pipeline.run import run_pass
from anchorkey.pipeline.sink import read_readings

UTC = dt.timezone.utc
T0 = dt.datetime(2026, 12, 1, 0, 30, tzinfo=UTC)
RULES = load_source("opensensemap")


def iso(t: dt.datetime) -> str:
    return t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


class FakeSource:
    """boxes: {box: {sensor: [(time, value, uploaded_at)]}}; serves what was uploaded by `now`."""

    def __init__(self, boxes, new_format=False):
        self.boxes, self.new_format, self.now = boxes, new_format, T0
        self.log: list[tuple[str, str]] = []
        self.fail: set[str] = set()                    # path prefixes that answer 500
        self.fail_purposes: set[str] = set()           # request purposes that answer 500

    def visible(self, box, sensor):
        return sorted((t, v) for t, v, up in self.boxes[box][sensor] if up <= self.now)

    def fetch(self, path: str, purpose: str):
        self.log.append((purpose, path))
        if any(path.startswith(f) for f in self.fail) or purpose in self.fail_purposes:
            return 500, b"Under Maintenance"
        u = urlparse(path)
        parts = u.path.strip("/").split("/")
        box = parts[1]
        if len(parts) == 2:                             # detail
            sensors = []
            for s in self.boxes[box]:
                vis = self.visible(box, s)
                lm = {"createdAt": iso(vis[-1][0]), "value": f"{vis[-1][1]:.2f}"} if vis else None
                sensors.append({"_id": s, "sensorType": "SDS011", "unit": "µg/m³", "title": "PM10",
                                **({"lastMeasurement": lm} if lm else {})})
            return 200, json.dumps({"_id": box, "userId": "secret-account", "sensors": sensors}).encode()
        sensor = parts[3]
        q = parse_qs(u.query)
        a = dt.datetime.fromisoformat(q["from-date"][0].replace("Z", "+00:00"))
        b = dt.datetime.fromisoformat(q["to-date"][0].replace("Z", "+00:00"))
        rows = [r for r in self.visible(box, sensor) if a <= r[0] <= b]
        if self.new_format:
            body = [{"time": r[0].strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] + "+00", "value": r[1]} for r in rows]
        else:
            body = [{"createdAt": iso(r[0]), "value": f"{r[1]:.2f}"} for r in rows]
        return 200, json.dumps(body[::-1]).encode()     # the API returns newest first

    def requests(self, purpose=None):
        return sum(1 for p, _ in self.log if purpose is None or p == purpose)


def series(start, end, every=150, late=None):
    """Readings every `every` s in [start, end); uploaded 10 s after their time unless `late` maps
    a (lo, hi) time range to its upload time."""
    out, t, i = [], start, 0
    while t < end:
        up = t + dt.timedelta(seconds=10)
        for (lo, hi), when in (late or {}).items():
            if lo <= t < hi:
                up = when
        out.append((t, float(i % 97), up))
        t += dt.timedelta(seconds=every)
        i += 1
    return out


def drive(src, root, hours, entities, start=T0):
    reports = []
    for h in range(hours):
        src.now = start + dt.timedelta(hours=h)
        reports.append(run_pass(RULES, entities, root, src.fetch, lambda: src.now))
    return reports


def stored_times(root, box, sensor):
    return [dt.datetime.fromisoformat(r["observed_at"].replace("Z", "+00:00"))
            for r in read_readings(root, "opensensemap", box, sensor)]


def expected(src, box, sensor, before):
    return sorted(t for t, _, up in src.boxes[box][sensor] if t < before)


# --------------------------------------------------------------------------- #
def test_on_time_readings_are_all_stored_and_requests_are_hourly(tmp_path):
    src = FakeSource({"b1": {"s1": series(T0 - dt.timedelta(days=1), T0 + dt.timedelta(hours=12)),
                             "s2": series(T0 - dt.timedelta(days=1), T0 + dt.timedelta(hours=12))}})
    drive(src, tmp_path, 12, ["b1"])
    end = T0 + dt.timedelta(hours=11)
    for s in ("s1", "s2"):
        got = [t for t in stored_times(tmp_path, "b1", s) if t <= end]
        assert got == [t for t in expected(src, "b1", s, end) if t >= T0 - dt.timedelta(days=1)]
    # first pass: 1 detail + 2 sensors x 1 lookback chunk; then 2 range requests per hour
    assert src.requests("data_chunk") == 2 + 2 * 11
    assert src.requests("detail") == 1          # first sight only: an active box is never probed
    assert not (tmp_path / "late_arrivals.jsonl").exists()


def test_repeating_a_pass_changes_nothing(tmp_path):
    src = FakeSource({"b1": {"s1": series(T0 - dt.timedelta(hours=3), T0)}})
    run_pass(RULES, ["b1"], tmp_path, src.fetch, lambda: src.now)
    before = {p: p.read_bytes() for p in (tmp_path / "readings").rglob("*.jsonl")}
    rep = run_pass(RULES, ["b1"], tmp_path, src.fetch, lambda: src.now)
    assert rep.added == 0
    assert {p: p.read_bytes() for p in (tmp_path / "readings").rglob("*.jsonl")} == before


def test_detail_responses_are_redacted_before_storage(tmp_path):
    src = FakeSource({"b1": {"s1": series(T0 - dt.timedelta(hours=1), T0)}})
    run_pass(RULES, ["b1"], tmp_path, src.fetch, lambda: src.now)
    for p in tmp_path.rglob("*"):
        if p.is_file():
            assert b"secret-account" not in p.read_bytes()


def test_hours_late_readings_are_caught_by_the_daily_recheck(tmp_path):
    day = dt.datetime(2026, 12, 1, tzinfo=UTC)
    gap = (day + dt.timedelta(hours=3), day + dt.timedelta(hours=5))
    uploaded = day + dt.timedelta(hours=21)                        # buffered, sent 16-18 h late
    src = FakeSource({"b1": {"s1": series(day - dt.timedelta(days=1), day + dt.timedelta(days=2),
                                          late={gap: uploaded})}})
    drive(src, tmp_path, 30, ["b1"])                               # through 12-02 05:30
    got = set(stored_times(tmp_path, "b1", "s1"))
    late = {t for t, _, up in src.boxes["b1"]["s1"] if up == uploaded}
    assert late and late <= got                                     # every late reading is stored
    log = [json.loads(l) for l in (tmp_path / "late_arrivals.jsonl").read_text(encoding="utf-8").splitlines()]
    assert {dt.datetime.fromisoformat(r["observed_at"].replace("Z", "+00:00")) for r in log} == late
    assert {r["found_by"] for r in log} == {"recheck"}


def test_interleaved_late_readings_are_caught_too(tmp_path):
    """One missing reading inside an hour that otherwise arrived: no visible gap to look for."""
    day = dt.datetime(2026, 12, 1, tzinfo=UTC)
    one = (day + dt.timedelta(hours=4, minutes=5), day + dt.timedelta(hours=4, minutes=7))
    src = FakeSource({"b1": {"s1": series(day - dt.timedelta(days=1), day + dt.timedelta(days=2),
                                          late={one: day + dt.timedelta(hours=12)})}})
    drive(src, tmp_path, 30, ["b1"])
    late = {t for t, _, up in src.boxes["b1"]["s1"] if up == day + dt.timedelta(hours=12)}
    assert len(late) == 1 and late <= set(stored_times(tmp_path, "b1", "s1"))


def test_days_late_readings_are_caught_by_the_sweep(tmp_path):
    day = dt.datetime(2026, 12, 1, tzinfo=UTC)
    window = (day + dt.timedelta(hours=2), day + dt.timedelta(hours=3))
    uploaded = day + dt.timedelta(days=3, hours=6)                 # 3 days late: past the recheck
    src = FakeSource({"b1": {"s1": series(day - dt.timedelta(days=1), day + dt.timedelta(days=9),
                                          late={window: uploaded})}})
    drive(src, tmp_path, 24 * 8 + 2, ["b1"])
    late = {t for t, _, up in src.boxes["b1"]["s1"] if up == uploaded}
    assert late <= set(stored_times(tmp_path, "b1", "s1"))
    log = [json.loads(l) for l in (tmp_path / "late_arrivals.jsonl").read_text(encoding="utf-8").splitlines()]
    assert {r["found_by"] for r in log} == {"sweep"}


def test_dormant_box_costs_only_probes_and_its_backlog_is_fetched_on_wake(tmp_path):
    silent_from, wake = T0 + dt.timedelta(hours=1), T0 + dt.timedelta(hours=20)
    buffered = series(silent_from, wake, late={(silent_from, wake): wake})   # uploaded on wake
    src = FakeSource({"b1": {"s1": series(T0 - dt.timedelta(hours=2), silent_from) + buffered
                             + series(wake, T0 + dt.timedelta(hours=30))}})
    reports = drive(src, tmp_path, 30, ["b1"])
    dormant_hours = [r for r in reports[3:19]]
    assert sum(r.boxes_dormant_probed for r in dormant_hours) <= 3    # every 6 h, not every hour
    assert sum(r.requests.get("data_chunk", 0) for r in dormant_hours) == 0
    assert any(r.boxes_woken for r in reports)
    assert set(t for t, _, _ in buffered) <= set(stored_times(tmp_path, "b1", "s1"))


def test_a_failed_request_loses_nothing(tmp_path):
    src = FakeSource({"b1": {"s1": series(T0 - dt.timedelta(days=1), T0 + dt.timedelta(hours=6))}})
    drive(src, tmp_path, 2, ["b1"])
    src.fail = {"/boxes/b1/data/"}
    drive(src, tmp_path, 2, ["b1"], start=T0 + dt.timedelta(hours=2))      # two hours of 500s
    src.fail = set()
    drive(src, tmp_path, 2, ["b1"], start=T0 + dt.timedelta(hours=4))
    end = T0 + dt.timedelta(hours=5)
    got = [t for t in stored_times(tmp_path, "b1", "s1") if t <= end]
    assert got == [t for t in expected(src, "b1", "s1", end) if t >= T0 - dt.timedelta(days=1)]


def test_both_openSenseMap_formats_store_the_same(tmp_path):
    data = {"b1": {"s1": series(T0 - dt.timedelta(hours=2), T0)}}
    a, b = FakeSource(data), FakeSource(data, new_format=True)
    run_pass(RULES, ["b1"], tmp_path / "a", a.fetch, lambda: a.now)
    run_pass(RULES, ["b1"], tmp_path / "b", b.fetch, lambda: b.now)
    assert stored_times(tmp_path / "a", "b1", "s1") == stored_times(tmp_path / "b", "b1", "s1")


def test_run_needs_server_time_and_the_right_tables(tmp_path):
    src = FakeSource({"b1": {"s1": series(T0 - dt.timedelta(hours=1), T0)}})
    with pytest.raises(ValueError, match="timezone-aware"):
        run_pass(RULES, ["b1"], tmp_path, src.fetch, lambda: dt.datetime(2026, 12, 1))
    with pytest.raises(ValueError, match="need \\[cadence\\] and \\[requests\\]"):
        run_pass(load_source("smartcitizen"), ["b1"], tmp_path, src.fetch, lambda: src.now)


def test_the_run_polls_when_cadence_replay_says(tmp_path):
    """The schedule has one definition: the run acts on a box (catch-up, or a probe while dormant)
    at exactly the poll times pipeline.cadence.replay computes for the same timeline. Passes fall
    on whole hours and both intervals are whole hours, so the two must coincide exactly."""
    from anchorkey.pipeline.cadence import replay
    on = series(T0 - dt.timedelta(hours=2), T0 + dt.timedelta(hours=3))
    data = on + series(T0 + dt.timedelta(hours=17), T0 + dt.timedelta(hours=40))
    src = FakeSource({"b1": {"s1": data}})
    hours = 40
    acted = []
    for h in range(1, hours):
        src.now = T0 + dt.timedelta(hours=h)
        if h == 1:                                       # first sight happens at T0
            src.now = T0
            run_pass(RULES, ["b1"], tmp_path, src.fetch, lambda: src.now)
            src.now = T0 + dt.timedelta(hours=1)
        rep = run_pass(RULES, ["b1"], tmp_path, src.fetch, lambda: src.now)
        if rep.boxes_active or rep.boxes_dormant_probed:
            acted.append(src.now.timestamp())
    polls = replay(RULES.cadence, [t.timestamp() for t, _, _ in data], T0.timestamp(),
                   (T0 + dt.timedelta(hours=hours)).timestamp())
    assert acted == polls
    assert 21600 in {b - a for a, b in zip(polls, polls[1:])}    # the silence really went dormant


# --------------------------------------------------------------------------- #
# Fixes after the v0.3.0 build review (D-054).
# --------------------------------------------------------------------------- #
def late_log(root):
    p = root / "late_arrivals.jsonl"
    return [json.loads(l) for l in p.read_text(encoding="utf-8").splitlines()] if p.exists() else []


def test_a_failed_recheck_is_retried_not_marked_done(tmp_path):
    """The review's main finding: a re-check that fails must not count as done."""
    day = dt.datetime(2026, 12, 1, tzinfo=UTC)
    gap = (day + dt.timedelta(hours=3), day + dt.timedelta(hours=4))
    uploaded = day + dt.timedelta(hours=20)
    src = FakeSource({"b1": {"s1": series(day - dt.timedelta(days=1), day + dt.timedelta(days=3),
                                          late={gap: uploaded})}})
    drive(src, tmp_path, 23, ["b1"])                                # through 12-01 22:30
    src.fail_purposes = {"data_window"}                            # every re-check fails at first
    drive(src, tmp_path, 3, ["b1"], start=T0 + dt.timedelta(hours=23))
    src.fail_purposes = set()
    drive(src, tmp_path, 3, ["b1"], start=T0 + dt.timedelta(hours=26))
    late = {t for t, _, up in src.boxes["b1"]["s1"] if up == uploaded}
    assert late <= set(stored_times(tmp_path, "b1", "s1"))
    assert {r["found_by"] for r in late_log(tmp_path)} == {"recheck"}


def test_days_missed_while_offline_are_rechecked_on_return(tmp_path):
    day = dt.datetime(2026, 12, 1, tzinfo=UTC)
    gap = (day + dt.timedelta(hours=6), day + dt.timedelta(hours=7))
    uploaded = day + dt.timedelta(days=1, hours=12)                # arrives while the host is off
    src = FakeSource({"b1": {"s1": series(day - dt.timedelta(days=1), day + dt.timedelta(days=5),
                                          late={gap: uploaded})}})
    drive(src, tmp_path, 23, ["b1"])                                # 12-01, then the host goes off
    back = day + dt.timedelta(days=3, minutes=30)                  # back on 12-04 00:30
    drive(src, tmp_path, 2, ["b1"], start=back)
    late = {t for t, _, up in src.boxes["b1"]["s1"] if up == uploaded}
    assert late <= set(stored_times(tmp_path, "b1", "s1"))         # caught by the re-check, not a sweep
    assert {r["found_by"] for r in late_log(tmp_path)} == {"recheck"}


def test_per_sensor_dormant_probe_uses_each_sensors_catch_up(tmp_path):
    from anchorkey.rules import parse_rules
    text = (Path(__file__).resolve().parents[1] / "src" / "anchorkey" / "pipeline" / "sources"
            / "opensensemap.toml").read_text(encoding="utf-8").replace('dormant_probe = "per_box"',
                                                                       'dormant_probe = "per_sensor"')
    rules = parse_rules(text)
    silent_from = T0 + dt.timedelta(hours=1)
    src = FakeSource({"b1": {"s1": series(T0 - dt.timedelta(hours=2), silent_from),
                             "s2": series(T0 - dt.timedelta(hours=2), silent_from)}})
    reports = []
    for h in range(20):
        src.now = T0 + dt.timedelta(hours=h)
        n = len(src.log)
        reports.append((run_pass(rules, ["b1"], tmp_path, src.fetch, lambda: src.now), src.log[n:]))
    probes = [(r, log) for r, log in reports[3:] if r.boxes_dormant_probed]
    assert probes and all({p for p, _ in log} <= {"data_chunk"} and len(log) == 2 for _, log in probes)
    assert 2 <= len(probes) <= 3                                   # every 6 h, not every hour


def test_a_buffered_reading_older_than_the_checkpoint_is_logged_as_late(tmp_path):
    stop = T0 + dt.timedelta(minutes=50)                           # last on-time reading 00:50
    buffered = [(T0 + dt.timedelta(hours=1, minutes=20), 7.0, T0 + dt.timedelta(hours=4))]
    src = FakeSource({"b1": {"s1": series(T0 - dt.timedelta(hours=2), stop) + buffered}})
    drive(src, tmp_path, 12, ["b1"])
    log = late_log(tmp_path)
    assert [r["observed_at"] for r in log] == [iso(buffered[0][0])]
    assert log[0]["found_by"] in {"detail", "recheck"}


def test_readings_nobody_had_asked_for_yet_are_not_late(tmp_path):
    """A dormant box wakes between two probes and midnight's re-check fetches its new readings first.
    One 200-box day logged 875 of these as late, and one reading that was. Here one
    reading is really late: taken as the box went quiet, sent hours later."""
    quiet, wake = T0 + dt.timedelta(hours=18, minutes=40), T0 + dt.timedelta(hours=21, minutes=40)
    late = T0 + dt.timedelta(hours=18, minutes=45)
    s = series(T0 - dt.timedelta(hours=2), quiet) + [(late, 7.0, T0 + dt.timedelta(hours=21))] \
        + series(wake, T0 + dt.timedelta(hours=30))
    src = FakeSource({"b1": {"s1": s}})
    drive(src, tmp_path, 25, ["b1"])                               # through the re-check after midnight
    got = set(stored_times(tmp_path, "b1", "s1"))
    assert late in got and wake in got
    assert [r["observed_at"] for r in late_log(tmp_path)] == [iso(late)]


# --------------------------------------------------------------------------- #
# Fixes after the v0.3.0 fix review (D-061): the sweep looks back 2N days every N days.
# --------------------------------------------------------------------------- #
D = lambda day, hour=0: dt.datetime(2026, 12, day, hour, tzinfo=UTC)
MICRO = [0, 123456]           # the live clock carries microseconds; checkpoints keep milliseconds (D-067)


def _drive_until(src, root, end, entities=("b1",)):
    hours = int((end - T0).total_seconds() // 3600)
    return drive(src, root, hours, list(entities))


@pytest.mark.parametrize("taken, sent", [
    (D(7, 23), D(8, 1)),             # 2 h late, sent just after the sweep of 12-08 00:30
    (D(7, 10), D(8, 12)),            # 26 h late, same sweep day
    (D(7, 10), D(14, 0)),            # 6.6 days late: still inside the 7-day guarantee
])
def test_a_reading_late_across_a_sweep_day_is_still_caught(tmp_path, taken, sent):
    """The fix review's main finding: with an N-day look-back every N days, a reading taken just
    before a sweep and sent just after it fell outside every later window."""
    s = [x for x in series(T0 - dt.timedelta(days=1), D(18)) if x[0] != taken] + [(taken, 42.0, sent)]
    src = FakeSource({"b1": {"s1": s}})
    _drive_until(src, tmp_path, D(16, 2))
    assert taken in set(stored_times(tmp_path, "b1", "s1"))
    assert [r["found_by"] for r in late_log(tmp_path) if r["observed_at"] == iso(taken)] == ["sweep"]


def test_a_reading_more_than_sweep_days_late_is_not_promised(tmp_path):
    """The guarantee is N days, not more: 8 days late is past every window (documented limit)."""
    taken, sent = D(7, 10), D(15, 12)
    s = [x for x in series(T0 - dt.timedelta(days=1), D(25)) if x[0] != taken] + [(taken, 42.0, sent)]
    src = FakeSource({"b1": {"s1": s}})
    _drive_until(src, tmp_path, D(23, 2))
    assert taken not in set(stored_times(tmp_path, "b1", "s1"))


def test_a_box_that_wakes_and_then_sends_yesterday_loses_nothing(tmp_path):
    """The review's second trace: a silent box wakes on a sweep day with live readings and sends
    the previous day's buffer hours later, after that day was already re-checked."""
    buffered = series(D(7), D(8), late={(D(7), D(8)): D(8, 12)})
    src = FakeSource({"b1": {"s1": series(T0 - dt.timedelta(days=1), D(5, 12)) + buffered
                             + series(D(8, 6), D(18))}})
    _drive_until(src, tmp_path, D(16, 2))
    assert {t for t, _, _ in buffered} <= set(stored_times(tmp_path, "b1", "s1"))


@pytest.mark.parametrize("first", [T0, dt.datetime(2026, 12, 1, 15, 0, tzinfo=UTC)])
def test_rechecks_never_reach_before_the_first_lookback(tmp_path, first):
    """A 2N-day sweep must not pull a new box's history from before it was first seen, to the
    second: an on-time reading from before the first lookback is out of scope, not late (D-064;
    a date-only scope logged 12 such readings as late for a 00:30 first sight, 360 for 15:00)."""
    src = FakeSource({"b1": {"s1": series(first - dt.timedelta(days=20), D(18))}})
    hours = int((D(16, 2) - first).total_seconds() // 3600)
    drive(src, tmp_path, hours, ["b1"], start=first)
    scope = first - dt.timedelta(seconds=RULES.requests.initial_lookback_seconds)
    starts = [dt.datetime.fromisoformat(parse_qs(urlparse(p).query)["from-date"][0].replace("Z", "+00:00"))
              for purpose, p in src.log if purpose == "data_window"]
    assert starts and min(starts) == scope              # reaches the scope, never before it
    assert late_log(tmp_path) == []                     # every reading was on time


def test_a_late_sweep_looks_further_back(tmp_path):
    """G + P with the ACTUAL gap: the host is off the day the sweep is due, the sweep runs a day
    late, and a reading 6 d 21 h late (inside the 7-day guarantee) is still caught (D-064)."""
    taken, sent = D(1, 23), D(8, 20)
    s = [x for x in series(T0 - dt.timedelta(days=1), D(20)) if x[0] != taken] + [(taken, 42.0, sent)]
    src = FakeSource({"b1": {"s1": s}})
    for k in range(int((D(17, 2) - T0).total_seconds() // 3600)):
        t = T0 + dt.timedelta(hours=k)
        if D(15) <= t < D(16):
            continue                                    # host off all of 12-15
        src.now = t
        run_pass(RULES, ["b1"], tmp_path, src.fetch, lambda: src.now)
    assert taken in set(stored_times(tmp_path, "b1", "s1"))


def _rules_with(**cadence):
    from anchorkey.rules import parse_rules
    text = (Path(__file__).resolve().parents[1] / "src" / "anchorkey" / "pipeline" / "sources"
            / "opensensemap.toml").read_text(encoding="utf-8")
    for k, v in cadence.items():
        line = next(l for l in text.splitlines() if l.startswith(f"{k} ="))
        text = text.replace(line, f"{k} = {v}")
    return parse_rules(text)


@pytest.mark.parametrize("us", MICRO)
def test_an_early_pass_does_not_start_the_silence_clock_early(tmp_path, us):
    """New data seen by an early pass counts at the pass's scheduled time, as in replay: with a
    30-min interval and 30.5 min to dormancy, a pass 40 s early must not make the box dormant one
    interval sooner (D-064), on a clock with microseconds too (D-067: whole-second test clocks hid
    that the first fix never ran on a real one)."""
    from anchorkey.pipeline.cadence import is_dormant
    from anchorkey.pipeline.checkpoint import Checkpoint
    rules = _rules_with(interval_seconds=1800, dormant_after_seconds=1830)
    src = FakeSource({"b1": {"s1": series(D(1) - dt.timedelta(hours=2), D(1, 0) + dt.timedelta(minutes=29))}})
    for t in (D(1), D(1) + dt.timedelta(minutes=29, seconds=20), D(1, 1)):
        src.now = t + dt.timedelta(microseconds=us)
        run_pass(rules, ["b1"], tmp_path, src.fetch, lambda: src.now)
    replay_says = is_dormant(rules.cadence, D(1, 1).timestamp(), (D(1) + dt.timedelta(minutes=30)).timestamp())
    assert Checkpoint.load(tmp_path, "opensensemap").boxes["b1"]["dormant"] is replay_says is False


def test_a_failed_early_pass_keeps_the_schedule(tmp_path):
    """A pass 30 s early that fails retries one interval after its SCHEDULED time, not after the
    early clock time, so failures do not walk the schedule earlier (D-064)."""
    from anchorkey.pipeline.checkpoint import Checkpoint
    src = FakeSource({"b1": {"s1": series(T0 - dt.timedelta(hours=2), T0 + dt.timedelta(hours=6))}})
    run_pass(RULES, ["b1"], tmp_path, src.fetch, lambda: src.now)          # first sight at T0
    src.fail = {"/boxes/b1/data/"}
    src.now = T0 + dt.timedelta(hours=1) - dt.timedelta(seconds=30)
    run_pass(RULES, ["b1"], tmp_path, src.fetch, lambda: src.now)
    assert Checkpoint.load(tmp_path, "opensensemap").boxes["b1"]["next_due"] == iso(T0 + dt.timedelta(hours=2))


@pytest.mark.parametrize("us", MICRO)
def test_a_slightly_early_pass_goes_dormant_when_replay_does(tmp_path, us):
    """Passes may run up to DUE_TOLERANCE early; dormancy is decided for the scheduled time, so the
    run still acts at replay's poll times (rounded to the hour it was scheduled for)."""
    from anchorkey.pipeline.cadence import replay
    data = series(T0 - dt.timedelta(hours=2), T0 + dt.timedelta(hours=3)) \
        + series(T0 + dt.timedelta(hours=17), T0 + dt.timedelta(hours=40))
    src = FakeSource({"b1": {"s1": data}})
    acted = []
    for h in range(40):
        src.now = T0 + dt.timedelta(hours=h, microseconds=us) - (dt.timedelta(seconds=30) if h and h % 2 == 0 else dt.timedelta(0))
        rep = run_pass(RULES, ["b1"], tmp_path, src.fetch, lambda: src.now)
        if h and (rep.boxes_active or rep.boxes_dormant_probed):
            acted.append((T0 + dt.timedelta(hours=h)).timestamp())
    polls = replay(RULES.cadence, [t.timestamp() for t, _, _ in data], T0.timestamp(),
                   (T0 + dt.timedelta(hours=40)).timestamp())
    assert acted == polls


# --------------------------------------------------------------------------- #
# D-067.
# --------------------------------------------------------------------------- #
def test_a_pass_repeated_at_one_instant_invents_no_new_data(tmp_path):
    """With a 30 s interval the early-pass tolerance is capped at 15 s, and only a pass that SAW new
    data moves the box's last-new time: repeating a pass changes nothing."""
    from anchorkey.pipeline.checkpoint import Checkpoint
    rules = _rules_with(interval_seconds=30, dormant_after_seconds=30)
    src = FakeSource({"b1": {"s1": series(D(1) - dt.timedelta(hours=1), D(1) - dt.timedelta(minutes=1))}})
    src.now = D(1)
    states = []
    for _ in range(3):
        run_pass(rules, ["b1"], tmp_path, src.fetch, lambda: src.now)
        b = Checkpoint.load(tmp_path, "opensensemap").boxes["b1"]
        states.append((b.get("last_new_at"), b["next_due"]))
    assert states[0] == states[1] == states[2]


def test_days_just_caught_up_after_an_outage_are_not_fetched_twice(tmp_path):
    """Back after 10 days off: catch-up fetches the 10 days, and the late checks of the same pass do
    not fetch them again (they count as checked). A reading from inside the outage that is sent
    after the return, still within 7 days, is caught by the next sweep."""
    taken, sent = D(5, 23), D(11, 1)                     # 5 d 2 h late, sent after the return
    s = [x for x in series(T0 - dt.timedelta(days=1), D(20)) if x[0] != taken] + [(taken, 42.0, sent)]
    src = FakeSource({"b1": {"s1": s}})
    run_pass(RULES, ["b1"], tmp_path, src.fetch, lambda: src.now)        # first sight 12-01 00:30
    back = T0 + dt.timedelta(days=10)                                   # 12-11 00:30
    n0 = len(src.log)
    src.now = back
    run_pass(RULES, ["b1"], tmp_path, src.fetch, lambda: src.now)
    windows = [p for purpose, p in src.log[n0:] if purpose == "data_window"]
    assert len(windows) <= 2                             # only the days the old checkpoint split
    drive(src, tmp_path, 24 * 8, ["b1"], start=back + dt.timedelta(hours=1))
    assert taken in set(stored_times(tmp_path, "b1", "s1"))


def test_a_check_date_in_the_future_does_not_suppress_the_checks(tmp_path):
    """A swept_on written by a wrong clock must not silence the sweep until that date."""
    from anchorkey.pipeline.checkpoint import Checkpoint
    taken, sent = D(2, 10), D(2, 20)                     # 10 h late: the daily re-check's job
    s = [x for x in series(T0 - dt.timedelta(days=1), D(12)) if x[0] != taken] + [(taken, 42.0, sent)]
    src = FakeSource({"b1": {"s1": s}})
    run_pass(RULES, ["b1"], tmp_path, src.fetch, lambda: src.now)
    cp = Checkpoint.load(tmp_path, "opensensemap")
    cp.boxes["b1"]["swept_on"] = "2027-01-15"
    cp.boxes["b1"]["rechecked_through"] = "2027-01-14"
    cp.save(tmp_path)
    reports = drive(src, tmp_path, 24 * 4, ["b1"], start=T0 + dt.timedelta(hours=1))
    assert taken in set(stored_times(tmp_path, "b1", "s1"))
    reset = [m for r in reports for m in r.marks_reset]
    assert {k for m in reset for k in m} == {"entity_id", "rechecked_through", "swept_on"}   # both dates
