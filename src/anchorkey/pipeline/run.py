# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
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
  dormant      (nothing new for dormant_after_seconds) every dormant_interval_seconds: with
               dormant_probe = "per_box", one detail request for the whole box; with "per_sensor",
               each sensor's own catch-up request. If a sensor shows a reading newer than its checkpoint the
               box is awake again and every sensor is caught up from its checkpoint, which also
               fetches readings uploaded late with old timestamps.
  late data    catch-up starts from each sensor's checkpoint, so it never sees a reading whose time
               is BEFORE the checkpoint but which reached the source later (a device uploading a
               buffer, a platform outage). recheck_previous_day fetches the whole previous UTC day
               again once a day, and sweep_days = N fetches the previous 2N days again every N
               days, for every sensor whose newest reading is on or after the window (one detail
               request per box decides that; sensors silent through the window are skipped).
               Readings a re-check adds are written to the sink; those older than the sensor's
               checkpoint (asked for once, and not there) are logged to late_arrivals.jsonl with
               when they were found. A reading up to N days late is caught wherever the sweep
               falls; later than that, not. Why 2N: a reading taken just before a sweep and
               uploaded just after it is outside every later N-day window, so a sweep every P days
               that must catch G days of lateness has to look back G + P days (D-061). P is the
               ACTUAL gap: a sweep that runs late (host off, fetches failing) starts N days before
               the previous sweep instead (D-064). Neither re-check reaches before the box's
               scope_from, the start of its first lookback, to the second.
"""

from __future__ import annotations

import datetime as dt
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable
from urllib.parse import quote

from ..rules import Rules
from .adapter import extract, redact
from .cadence import is_dormant, next_interval
from .checkpoint import Checkpoint
from .sink import SinkResult, append_log, normalize_time, write_identity, write_readings
from . import store

__all__ = ["PassReport", "run_pass"]

Fetch = Callable[[str, str], tuple[int, bytes]]
UTC = dt.timezone.utc
DUE_TOLERANCE = 60.0        # a pass up to a minute early still counts (passes are scheduled hourly);
                            # never more than half the interval (D-067)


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
    marks_reset: list = field(default_factory=list)    # check dates found in the future (D-067)
    skipped: dict = field(default_factory=dict)        # fetched rows not stored, by reason (D-105)
    change_lines: int = 0                              # change-index lines this pass appended
    identity_lines: int = 0                            # identity-timeline lines this pass appended
    repaired: str | None = None                        # a crashed run this pass repaired first

    def count(self, purpose: str) -> None:
        self.requests[purpose] = self.requests.get(purpose, 0) + 1


def _iso(t: dt.datetime) -> str:
    return t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def _scope(s: str | None) -> dt.datetime | None:
    """A box's scope_from: a timestamp; a date alone (checkpoints written before D-064) means its
    00:00 UTC."""
    if not s:
        return None
    if len(s) == 10:
        return dt.datetime.combine(dt.date.fromisoformat(s), dt.time(), UTC)
    return _t(s)


def _t(s: str) -> dt.datetime:
    return dt.datetime.fromisoformat(normalize_time(s).replace("Z", "+00:00"))


class _Pass:
    def __init__(self, rules: Rules, root: Path, fetch: Fetch, now: dt.datetime, *,
                 capture: Callable[[], dict | None] | None = None, run_id: str | None = None):
        if rules.cadence is None or rules.requests is None:
            raise ValueError("the rules need [cadence] and [requests] tables to run")
        if rules.cadence.mode != "range_catchup":
            raise ValueError("this reference run implements range_catchup only")
        self.rules, self.root, self.fetch, self.now = rules, root, fetch, now
        self.c, self.q = rules.cadence, rules.requests
        self.cp = Checkpoint.load(root, rules.source_id, rules.sha256)
        self.report = PassReport(at=_iso(now))
        self.capture, self.run_id = capture, run_id
        self.lin: dict | None = None                       # lineage of the last response
        self.changes: dict[tuple, int] = {}                # partition -> rows added this pass
        self.last = store.last_identities(root)            # channel -> last logged identity

    # -- requests ----------------------------------------------------------- #
    def _get(self, path: str, purpose: str) -> bytes | None:
        self.report.count(purpose)
        status, body = self.fetch(path, purpose)
        line = self.capture() if self.capture else None
        self.lin = store.lineage(self.run_id, line) if line is not None else None
        if status != 200:
            self.report.failures.append({"path": path, "status": status})
            return None
        return body

    def _sink(self, readings: list[dict]) -> SinkResult:
        """The one way readings reach bronze: with the lineage of the response they came in, and
        counted into this pass's change index (partitions that gained rows)."""
        res = write_readings(self.root, readings, capture=self.lin)
        self.report.added += res.added
        self.report.duplicates += res.duplicates
        self.report.conflicts += res.conflicts
        for reason, n in res.skipped_by.items():
            self.report.skipped[reason] = self.report.skipped.get(reason, 0) + n
        for r in res.added_rows:
            k = (r["source"], r["entity_id"], r["sensor_id"], r["observed_at"][:10])
            self.changes[k] = self.changes.get(k, 0) + 1
        return res

    def detail(self, box: str, purpose: str = "detail") -> dict[str, dt.datetime | None] | None:
        """One detail request: store each sensor's newest reading; return {sensor_id: its time}."""
        body = self._get(self.q.detail.format(entity_id=quote(box, safe="")), purpose)
        if body is None:
            return None
        stored, _ = redact(body, self.rules)
        out = extract(stored, self.rules)
        # A channel with no newest reading has nothing to store; one with a time but a null value
        # is counted as skipped by the sink.
        added = self._sink([r for r in out.readings if r["observed_at"]]).added_rows
        # A newest reading that is OLDER than the sensor's checkpoint reached the source after its
        # window was caught up: a late arrival, logged like the ones a re-check finds.
        self._late(box, added, "detail")
        write_identity(self.root, out.observations)          # what each sensor is, for SQL joins
        # Identity changes and this capture's confirmations are saved NOW, before any range fetch,
        # so a crash later in the pass cannot lose them (D-095).
        found = store.identities(out.observations)
        lines = store.identity_lines(found, self.last, self.cp, self.lin)
        if lines:
            append_log(self.root / store.TIMELINE, [store._dumps(l) for l in lines])
            self.report.identity_lines += len(lines)
        store.confirm(self.cp, found, self.lin)
        latest = {r["sensor_id"]: (_t(r["observed_at"]) if r["observed_at"] else None) for r in out.readings}
        b = self.cp.boxes.setdefault(box, {})
        b["sensors"] = sorted(set(b.get("sensors", [])) | set(latest))
        self.cp.save(self.root)
        return latest

    def range_rows(self, box: str, sensor: str, frm: dt.datetime, to: dt.datetime, purpose: str) -> list[dict] | None:
        path = self.q.range.format(entity_id=quote(box, safe=""), sensor_id=quote(sensor, safe=""),
                                   **{"from": _iso(frm), "to": _iso(to)})
        body = self._get(path, purpose)
        if body is None:
            return None
        return store.range_readings(self.rules, box, sensor, body)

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
            new = [r for r in rows if r["observed_at"] and r["value"] is not None
                   and _t(r["observed_at"]) > frm]
            self._sink(rows)                                   # sink first ...
            self.cp.advance_sensor(box, sensor, to, got_new=bool(new))
            self.cp.save(self.root)                            # ... checkpoint second
            got_any |= bool(new)
            frm = to
        return got_any

    # -- late data: daily re-check and periodic sweep ---------------------------- #
    def late_checks(self, box: str, before: dict | None = None) -> None:
        """Fetch past days again to catch readings uploaded after their window was fetched.

        recheck_previous_day: every day since the last successfully re-checked one, through
        yesterday (at most sweep_days days, 7 if no sweep), so a host offline for days leaves
        no hole. sweep_days = N: every N days, from 2N days back or N days before the previous
        sweep, whichever is earlier (module docstring: why). Nothing before the box's scope_from
        (the start of its first lookback) is fetched. A day both would fetch is
        fetched once. A day counts as checked only when its fetches succeeded; a failure leaves it
        for the next pass. Late readings a re-check adds are logged to late_arrivals.jsonl.

        `before`: each sensor's checkpoint from BEFORE this pass's catch-up. A day that starts at or
        after it and ends by the sensor's checkpoint now was fetched by that catch-up seconds ago:
        it counts as checked without a second fetch (after an outage that is every day of it; D-067).
        A check date in the future (a clock that was wrong when it was written) counts as missing,
        so the check runs, and is listed in the pass report.

        No request is needed when every sensor's checkpoint is before the window: anything the box
        uploads for those days is then newer than the checkpoint, so catch-up fetches it when the box
        is next active, with nothing to recover here.
        """
        if not (self.c.recheck_previous_day or self.c.sweep_days):
            return
        b = self.cp.boxes.setdefault(box, {})
        today = self.now.date()
        yesterday = today - dt.timedelta(days=1)
        horizon = self.c.sweep_days or 7
        days: dict[dt.date, str] = {}
        for mark, limit in (("rechecked_through", yesterday), ("swept_on", today)):
            if b.get(mark) and dt.date.fromisoformat(b[mark]) > limit:
                self.report.marks_reset.append({"entity_id": box, mark: b[mark]})
                del b[mark]
        if self.c.recheck_previous_day:
            last = b.get("rechecked_through")
            start = max(dt.date.fromisoformat(last) + dt.timedelta(days=1) if last else yesterday,
                        today - dt.timedelta(days=horizon))
            d = start
            while d <= yesterday:
                days[d] = "recheck"
                d += dt.timedelta(days=1)
        sweep_due = False
        if self.c.sweep_days:
            swept = b.get("swept_on")
            if swept is None or (today - dt.date.fromisoformat(swept)).days >= self.c.sweep_days:
                sweep_due = True
                n = dt.timedelta(days=self.c.sweep_days)
                d = today - 2 * n
                if swept is not None:                         # a late sweep looks further back
                    d = min(d, dt.date.fromisoformat(swept) - n)
                while d <= yesterday:
                    days.setdefault(d, "sweep")
                    d += dt.timedelta(days=1)
        scope = _scope(b.get("scope_from"))
        if scope is not None:                                 # nothing before the first lookback
            days = {d: k for d, k in days.items() if d >= scope.date()}
        if not days:
            return
        start_of = lambda d: max(dt.datetime.combine(d, dt.time(), UTC), scope) if scope else \
            dt.datetime.combine(d, dt.time(), UTC)
        d_first = start_of(min(days))
        cps = [self.cp.caught_up_to(box, s) for s in b.get("sensors", [])]
        if cps and all(c is not None and c < d_first for c in cps):
            self._mark(b, days, failed=set(), sweep_due=sweep_due)   # provably nothing to recover
            self.cp.save(self.root)
            return
        latest = self.detail(box, "detail")
        if latest is None:
            return                                             # retried next pass, nothing marked
        failed: set[dt.date] = set()
        before = before or {}
        for sensor, newest in sorted(latest.items()):
            pre, cur = before.get(sensor), self.cp.caught_up_to(box, sensor)
            just_fetched = lambda d: pre is not None and cur is not None and start_of(d) >= pre and \
                dt.datetime.combine(d, dt.time(), UTC) + dt.timedelta(days=1) <= cur
            todo = [d for d in sorted(days) if newest is not None and newest >= start_of(d)
                    and not just_fetched(d)]
            if todo:
                self.report.rechecked_sensors += 1
            for d in todo:
                a0 = start_of(d)
                a1 = dt.datetime.combine(d, dt.time(), UTC) + dt.timedelta(days=1)
                rows = self.range_rows(box, sensor, a0, a1, "data_window")
                if rows is None:
                    failed.add(d)
                else:
                    self._late(box, self._sink(rows).added_rows, days[d])
        self._mark(b, days, failed=failed, sweep_due=sweep_due)
        self.cp.save(self.root)

    def _mark(self, b: dict, days: dict, *, failed: set, sweep_due: bool) -> None:
        """Advance rechecked_through over the days that succeeded, up to the first failure; mark
        the sweep done only if none of its days failed."""
        for d in sorted(days):
            if d in failed:
                break
            cur = b.get("rechecked_through")
            if cur is None or d.isoformat() > cur:
                b["rechecked_through"] = d.isoformat()
        if sweep_due and not failed:
            b["swept_on"] = self.now.date().isoformat()

    def _late(self, box: str, added: list[dict], kind: str) -> None:
        """Log the readings among `added` that arrived LATE: older than the sensor's checkpoint, so
        their time had been asked for and they were not there. A newer one is not late, nobody had
        asked yet: a dormant box that wakes between two probes has its new readings fetched by the
        daily re-check before its next probe is due.
        Operational metadata, kept out of the sink so the sink stays a function of the data."""
        added = [r for r in added if (c := self.cp.caught_up_to(box, r["sensor_id"])) is not None
                 and _t(r["observed_at"]) < c]
        if not added:
            return
        self.report.late_arrivals += len(added)
        lines = []
        for r in added:
            lateness = (self.now - _t(r["observed_at"])).total_seconds()
            lines.append(json.dumps({"record_key": r["record_key"], "source": r["source"],
                                     "entity_id": r["entity_id"], "sensor_id": r["sensor_id"],
                                     "observed_at": r["observed_at"], "found_at": _iso(self.now),
                                     "found_by": kind, "found_after_seconds_at_most": round(lateness)},
                                    sort_keys=True) + "\n")
        append_log(self.root / "late_arrivals.jsonl", lines)

    # -- one box -------------------------------------------------------------- #
    def box(self, box: str) -> None:
        b = self.cp.boxes.get(box)
        if b is None or "sensors" not in b:                    # first sight
            latest = self.detail(box)
            if latest is None:
                return
            start = self.now - dt.timedelta(seconds=self.q.initial_lookback_seconds)
            self.cp.boxes[box]["scope_from"] = _iso(start)
            self.cp.record_probe(box, self.now, got_new=True)
            ok = True
            for s in self.cp.boxes[box]["sensors"]:
                ok &= self.catch_up(box, s) is not None
            if ok:                                           # the lookback just fetched these days
                b0 = self.cp.boxes[box]
                b0["rechecked_through"] = (self.now - dt.timedelta(days=1)).date().isoformat()
                b0["swept_on"] = self.now.date().isoformat()
            self._schedule(box)
            self.report.boxes_active += 1
            return

        due = b.get("next_due")
        tolerance = min(DUE_TOLERANCE, self.c.interval_seconds / 2)
        if due is not None and self.now < _t(due) - dt.timedelta(seconds=tolerance):
            if b.get("dormant"):
                self.report.boxes_dormant_skipped += 1
            else:
                self.report.boxes_not_due += 1
            self.late_checks(box)
            return
        # A pass up to DUE_TOLERANCE early acts for the scheduled time: deciding dormancy at the
        # early clock time would keep a silent box active one interval longer than replay does.
        at = max(self.now, _t(due)) if due is not None else self.now
        before = {s: self.cp.caught_up_to(box, s) for s in b["sensors"]}
        failed = got_new = False
        if b.get("dormant") and self.c.dormant_probe == "per_sensor":
            # Probe each sensor with its own catch-up request (the rules' per_sensor choice).
            self.report.boxes_dormant_probed += 1
            woke = False
            for s in b["sensors"]:
                got = self.catch_up(box, s)
                failed |= got is None
                woke |= bool(got)
            if not failed:
                self.cp.record_probe(box, self.now, got_new=woke)
                self.cp.save(self.root)
            if woke:
                self.report.boxes_woken += 1
            got_new = woke
        elif b.get("dormant"):
            self.report.boxes_dormant_probed += 1
            latest = self.detail(box, "detail")
            failed = latest is None
            if latest is not None:
                woke = any(t is not None and (self.cp.caught_up_to(box, s) is None or t > self.cp.caught_up_to(box, s))
                           for s, t in latest.items())
                self.cp.record_probe(box, self.now, got_new=woke)
                self.cp.save(self.root)
                got_new = woke
                if woke:
                    self.report.boxes_woken += 1
                    for s in self.cp.boxes[box]["sensors"]:
                        failed |= self.catch_up(box, s) is None
        else:
            self.report.boxes_active += 1
            for s in b["sensors"]:
                got = self.catch_up(box, s)
                failed |= got is None
                got_new |= bool(got)
        if failed:
            # A failed request says nothing about the sensor: keep the box's state, retry next interval.
            b["next_due"] = _iso(at + dt.timedelta(seconds=self.c.interval_seconds))
            self.cp.save(self.root)
        else:
            self._schedule(box, at, got_new=got_new)
        self.late_checks(box, before)

    def _schedule(self, box: str, at: dt.datetime | None = None, got_new: bool = False) -> None:
        """Decide, AFTER acting on the box, whether it is dormant and when it is next due: the same
        rule as cadence.replay (pipeline.cadence), so the run and the paper's replay agree."""
        at = at or self.now
        b = self.cp.boxes.setdefault(box, {})
        last_new = self.cp.last_new_at(box)
        if got_new and at > self.now:
            # New data seen by THIS (early) pass counts at the pass's scheduled time, as in replay;
            # otherwise an early pass would start the silence clock up to the tolerance too soon.
            # A flag, not a time comparison: checkpoint times are stored to the millisecond and the
            # clock carries microseconds (D-067). Sensor checkpoints stay at the clock time, so
            # nothing in (now, at] is skipped.
            self.cp.note_new_at(box, at)
            last_new = at
        last_new = min(last_new or at, at)
        now, last = at.timestamp(), last_new.timestamp()
        b["dormant"] = is_dormant(self.c, now, last)
        b["next_due"] = _iso(at + dt.timedelta(seconds=next_interval(self.c, now, last)))
        self.cp.save(self.root)


def run_pass(rules: Rules, entities: list[str], root: str | Path, fetch: Fetch,
             now: Callable[[], dt.datetime], *, capture: Callable[[], dict | None] | None = None,
             run_id: str | None = None, lock_timeout: float = 600.0) -> PassReport:
    """One pass over `entities` (box ids). Returns what was requested and stored.

    `capture()` returns the capture line of the response fetch() just returned (the transport's
    last_capture), and `run_id` is the run those captures belong to; with them, every stored
    reading carries its lineage and the logs name their captures (pipeline.store).

    The pass holds the store lock throughout and writes the `pulling` marker before its first
    bronze write; it removes the marker after its change-index lines and checkpoint are saved.
    A marker left by a crashed pass is repaired first."""
    if capture is not None and not run_id:
        raise ValueError("a capture provider needs the run_id its captures belong to")
    t = now()
    if t.tzinfo is None:
        raise ValueError("now() must return timezone-aware server time")
    root = Path(root)
    with store.StoreLock(root, timeout=lock_timeout):
        leftover = store.read_marker(root)
        repaired = None
        if leftover is not None:
            if not leftover.get("run") or not (root / "captures" / leftover["run"]).is_dir():
                raise RuntimeError(f"a crashed pass left {root / 'state' / 'pulling'} ({leftover}) and its "
                                   "captures are not here; run `anchorkey repair --rebuild`")
            store.repair_run(rules, root, leftover["run"])
            repaired = leftover["run"]
        store.write_marker(root, {"run": run_id})
        p = _Pass(rules, root, fetch, t, capture=capture, run_id=run_id)
        p.report.repaired = repaired
        for box in entities:
            p.box(box)
        lines = store.change_lines(run_id, p.changes)
        if lines:
            append_log(root / store.CHANGES, [store._dumps(l) for l in lines])
        p.report.change_lines = len(lines)
        p.cp.save(root)
        store.remove_marker(root)
    return p.report
