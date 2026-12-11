# anchorkey: research/educational reference implementation for a technical paper series.
# Provided as-is under Apache-2.0 (no warranty); a personal learning project, not a commercial product.
"""
One pass of the reference pipeline over a list of boxes (entities), driven by a rules file.

    report = run_pass(rules, entities, root, fetch, now)

`fetch(path, purpose) -> (status, body)` makes one request (a path under the rules' base_url) and
`now()` returns the current SERVER time; both are passed in, so a pass can be tested against a
simulated source and the network lives in one place (pipeline.transport). A pass is safe to repeat
and safe to interrupt: readings go to the idempotent sink first and the checkpoint advances
second.

WHAT A PASS DOES FOR EACH BOX (rules: [cadence] range_catchup, dormant_probe = "per_box")
  first sight  one detail request (its sensors, their newest readings), then every sensor caught up
               from now - initial_lookback_seconds.
  active       each sensor caught up from its checkpoint, at most once per interval_seconds, in
               requests of at most range_max_seconds.
  dormant      (nothing new for dormant_after_seconds) one detail request per box every
               dormant_interval_seconds. If a sensor shows a reading newer than its checkpoint the
               box is awake again and every sensor is caught up from its checkpoint, which also
               fetches readings uploaded late with old timestamps.
  late data    catch-up starts from each sensor's checkpoint, so it never sees a reading whose time
               is BEFORE the checkpoint but which reached the source later (a device uploading a
               buffer, a platform outage). recheck_previous_day fetches the whole previous UTC day
               again once a day, and sweep_days = N fetches the previous N days again every N days,
               for every sensor whose newest reading is on or after the window (one detail request
               per box decides that; sensors silent through the window are skipped). Readings a
               re-check adds are written to the sink and logged to late_arrivals.jsonl with when
               they were found. Lateness is caught up to the sweep window; beyond it, not.
"""

from __future__ import annotations

import datetime as dt
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable
from urllib.parse import quote

from ..rules import Rules
from .adapter import extract, redact, resolve
from .cadence import is_dormant, next_interval
from .checkpoint import Checkpoint
from .sink import normalize_time, write_identity, write_readings

__all__ = ["PassReport", "run_pass"]

Fetch = Callable[[str, str], tuple[int, bytes]]
UTC = dt.timezone.utc
DUE_TOLERANCE = 60.0        # a pass up to a minute early still counts (passes are scheduled hourly)


@dataclass
class PassReport:
    at: str = ""
    requests: dict = field(default_factory=dict)       # purpose -> count
    added: int = 0
    duplicates: int = 0
    conflicts: int = 0
    boxes_active: int = 0
    boxes_dormant_probed: int = 0
    boxes_dormant_skipped: int = 0
    boxes_not_due: int = 0
    boxes_woken: int = 0
    rechecked_sensors: int = 0
    late_arrivals: int = 0
    failures: list = field(default_factory=list)

    def count(self, purpose: str) -> None:
        self.requests[purpose] = self.requests.get(purpose, 0) + 1


def _iso(t: dt.datetime) -> str:
    return t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def _t(s: str) -> dt.datetime:
    return dt.datetime.fromisoformat(normalize_time(s).replace("Z", "+00:00"))


class _Pass:
    def __init__(self, rules: Rules, root: Path, fetch: Fetch, now: dt.datetime):
        if rules.cadence is None or rules.requests is None:
            raise ValueError("the rules need [cadence] and [requests] tables to run")
        if rules.cadence.mode != "range_catchup":
            raise ValueError("this reference run implements range_catchup only")
        self.rules, self.root, self.fetch, self.now = rules, root, fetch, now
        self.c, self.q = rules.cadence, rules.requests
        self.cp = Checkpoint.load(root, rules.source_id, rules.sha256)
        self.report = PassReport(at=_iso(now))

    # -- requests ----------------------------------------------------------- #
    def _get(self, path: str, purpose: str) -> bytes | None:
        self.report.count(purpose)
        status, body = self.fetch(path, purpose)
        if status != 200:
            self.report.failures.append({"path": path, "status": status})
            return None
        return body

    def _sink(self, readings: list[dict]) -> int:
        res = write_readings(self.root, readings)
        self.report.added += res.added
        self.report.duplicates += res.duplicates
        self.report.conflicts += res.conflicts
        return res.added

    def detail(self, box: str, purpose: str = "detail") -> dict[str, dt.datetime | None] | None:
        """One detail request: store each sensor's newest reading; return {sensor_id: its time}."""
        body = self._get(self.q.detail.format(entity_id=quote(box, safe="")), purpose)
        if body is None:
            return None
        stored, _ = redact(body, self.rules)
        out = extract(stored, self.rules)
        self._sink([r for r in out.readings if r["observed_at"] and r["value"] is not None])
        write_identity(self.root, out.observations)          # what each sensor is, for SQL joins
        latest = {r["sensor_id"]: (_t(r["observed_at"]) if r["observed_at"] else None) for r in out.readings}
        b = self.cp.boxes.setdefault(box, {})
        b["sensors"] = sorted(set(b.get("sensors", [])) | set(latest))
        return latest

    def range_rows(self, box: str, sensor: str, frm: dt.datetime, to: dt.datetime, purpose: str) -> list[dict] | None:
        path = self.q.range.format(entity_id=quote(box, safe=""), sensor_id=quote(sensor, safe=""),
                                   **{"from": _iso(frm), "to": _iso(to)})
        body = self._get(path, purpose)
        if body is None:
            return None
        rows = json.loads(body)
        out = []
        for r in rows if isinstance(rows, list) else []:
            at = next((r[f] for f in self.q.range_observed_at if isinstance(r, dict) and r.get(f)), None)
            v = resolve(r, self.q.range_value) if isinstance(r, dict) else None
            if at and v is not None:
                out.append({"source": self.rules.source_id, "entity_id": box, "sensor_id": sensor,
                            "observed_at": at, "value": v})
        return out

    # -- catch-up ------------------------------------------------------------ #
    def catch_up(self, box: str, sensor: str) -> bool | None:
        """Fetch everything since the sensor's checkpoint, in chunks; True if anything new came."""
        frm = self.cp.caught_up_to(box, sensor) or self.now - dt.timedelta(seconds=self.q.initial_lookback_seconds)
        got_any = False
        step = dt.timedelta(seconds=self.q.range_max_seconds)
        while frm < self.now:
            to = min(frm + step, self.now)
            rows = self.range_rows(box, sensor, frm, to, "data_chunk")
            if rows is None:
                return None                                    # checkpoint stays at the last success
            new = [r for r in rows if _t(r["observed_at"]) > frm]
            self._sink(rows)                                   # sink first ...
            self.cp.advance_sensor(box, sensor, to, got_new=bool(new))
            self.cp.save(self.root)                            # ... checkpoint second
            got_any |= bool(new)
            frm = to
        return got_any

    # -- late data: daily re-check and periodic sweep ---------------------------- #
    def late_checks(self, box: str) -> None:
        """Fetch past days again to catch readings uploaded after their window was fetched.

        Once a day (recheck_previous_day): the whole previous UTC day, for every sensor whose newest
        reading is on or after that day. A sensor that uploaded anything for that day, however
        late, has its newest reading on or after it, so none is skipped; sensors silent all day are.
        Every sweep_days days: the previous sweep_days days, the same way.
        Readings a re-check adds are late arrivals, logged to late_arrivals.jsonl.
        """
        if not (self.c.recheck_previous_day or self.c.sweep_days):
            return
        b = self.cp.boxes.setdefault(box, {})
        today = self.now.date()
        windows = []
        if self.c.recheck_previous_day and b.get("rechecked_through", "") < (today - dt.timedelta(days=1)).isoformat():
            windows.append(("recheck", today - dt.timedelta(days=1), 1))
        if self.c.sweep_days:
            last = b.get("swept_on")
            if last is None or (today - dt.date.fromisoformat(last)).days >= self.c.sweep_days:
                windows.append(("sweep", today - dt.timedelta(days=self.c.sweep_days), self.c.sweep_days))
        if not windows:
            return
        first_day = min(w[1] for w in windows)
        d_first = dt.datetime.combine(first_day, dt.time(), UTC)
        last_new = self.cp.last_new_at(box)
        if last_new is not None and last_new < d_first:
            self._mark(b, windows)                             # silent through every window: no request
            return
        latest = self.detail(box, "detail")
        if latest is None:
            return
        for kind, day0, ndays in windows:
            d0 = dt.datetime.combine(day0, dt.time(), UTC)
            for sensor, newest in sorted(latest.items()):
                if newest is None or newest < d0:
                    continue                                   # nothing reported in or after the window
                self.report.rechecked_sensors += 1
                for k in range(ndays):
                    a = d0 + dt.timedelta(days=k)
                    rows = self.range_rows(box, sensor, a, a + dt.timedelta(days=1), "data_window")
                    if rows is not None:
                        self._late(self._sink_rows(rows), kind)
        self._mark(b, windows)
        self.cp.save(self.root)

    def _mark(self, b: dict, windows) -> None:
        today = self.now.date()
        for kind, _, _ in windows:
            if kind == "recheck":
                b["rechecked_through"] = (today - dt.timedelta(days=1)).isoformat()
            else:
                b["swept_on"] = today.isoformat()

    def _sink_rows(self, rows: list[dict]) -> list[dict]:
        res = write_readings(self.root, rows)
        self.report.added += res.added
        self.report.duplicates += res.duplicates
        self.report.conflicts += res.conflicts
        return res.added_rows

    def _late(self, added: list[dict], kind: str) -> None:
        """Log readings a re-check found: they were not there when their window was caught up.
        Operational metadata, kept out of the sink so the sink stays a function of the data."""
        if not added:
            return
        self.report.late_arrivals += len(added)
        log = self.root / "late_arrivals.jsonl"
        with open(log, "a", encoding="utf-8", newline="\n") as f:
            for r in added:
                lateness = (self.now - _t(r["observed_at"])).total_seconds()
                f.write(json.dumps({"record_key": r["record_key"], "source": r["source"],
                                    "entity_id": r["entity_id"], "sensor_id": r["sensor_id"],
                                    "observed_at": r["observed_at"], "found_at": _iso(self.now),
                                    "found_by": kind, "found_after_seconds_at_most": round(lateness)},
                                   sort_keys=True) + "\n")

    # -- one box -------------------------------------------------------------- #
    def box(self, box: str) -> None:
        b = self.cp.boxes.get(box)
        if b is None or "sensors" not in b:                    # first sight
            latest = self.detail(box)
            if latest is None:
                return
            self.cp.record_probe(box, self.now, got_new=True)
            for s in self.cp.boxes[box]["sensors"]:
                self.catch_up(box, s)
            b0 = self.cp.boxes[box]
            b0["rechecked_through"] = (self.now - dt.timedelta(days=1)).date().isoformat()
            b0["swept_on"] = self.now.date().isoformat()     # the lookback just fetched these days
            self._schedule(box)
            self.report.boxes_active += 1
            return

        due = b.get("next_due")
        if due is not None and self.now < _t(due) - dt.timedelta(seconds=DUE_TOLERANCE):
            if b.get("dormant"):
                self.report.boxes_dormant_skipped += 1
            else:
                self.report.boxes_not_due += 1
            self.late_checks(box)
            return
        failed = False
        if b.get("dormant"):
            self.report.boxes_dormant_probed += 1
            latest = self.detail(box, "detail")
            failed = latest is None
            if latest is not None:
                woke = any(t is not None and (self.cp.caught_up_to(box, s) is None or t > self.cp.caught_up_to(box, s))
                           for s, t in latest.items())
                self.cp.record_probe(box, self.now, got_new=woke)
                self.cp.save(self.root)
                if woke:
                    self.report.boxes_woken += 1
                    for s in self.cp.boxes[box]["sensors"]:
                        failed |= self.catch_up(box, s) is None
        else:
            self.report.boxes_active += 1
            for s in b["sensors"]:
                failed |= self.catch_up(box, s) is None
        if failed:
            # A failed request says nothing about the sensor: keep the box's state, retry next interval.
            b["next_due"] = _iso(self.now + dt.timedelta(seconds=self.c.interval_seconds))
            self.cp.save(self.root)
        else:
            self._schedule(box)
        self.late_checks(box)

    def _schedule(self, box: str) -> None:
        """Decide, AFTER acting on the box, whether it is dormant and when it is next due: the same
        rule as cadence.replay (pipeline.cadence), so the run and the paper's replay agree."""
        b = self.cp.boxes.setdefault(box, {})
        last_new = self.cp.last_new_at(box) or self.now
        now, last = self.now.timestamp(), last_new.timestamp()
        b["dormant"] = is_dormant(self.c, now, last)
        b["next_due"] = _iso(self.now + dt.timedelta(seconds=next_interval(self.c, now, last)))
        self.cp.save(self.root)


def run_pass(rules: Rules, entities: list[str], root: str | Path, fetch: Fetch,
             now: Callable[[], dt.datetime]) -> PassReport:
    """One pass over `entities` (box ids). Returns what was requested and stored."""
    t = now()
    if t.tzinfo is None:
        raise ValueError("now() must return timezone-aware server time")
    p = _Pass(rules, Path(root), fetch, t)
    for box in entities:
        p.box(box)
    p.cp.save(p.root)
    return p.report
