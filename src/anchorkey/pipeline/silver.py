# anchorkey: research/educational reference implementation for a technical paper series.
# Provided as-is under Apache-2.0 (no warranty); a personal learning project, not a commercial product.
"""
The silver builder: bronze readings resolved to an anchor at each reading's own time.

    build(rules, root, ledger, now=...)            incremental when it can be, else full
    replay(rules, root, ledger, manifest, dest)    a past build again, into an empty folder

    <root>/silver/readings/<source>/<entity_id>/<sensor_id>/<day>.jsonl   one row per bronze row
    <root>/silver/state/<source>/<entity_id>/<sensor_id>.json             deadband state at each day's end
    <root>/silver/manifest.json                                           what the last build read
    <root>/silver/builds.jsonl                                            every finished build's manifest

THE PROMISE
    Silver is a function of three inputs: the logs up to the positions in the manifest, the ledger
    as of the manifest's `as_of`, and the rules. So an incremental build leaves exactly the bytes a
    full build would, and any past build can be made again. Build-level facts (as_of, hashes,
    positions) are in the manifest and never on a row: on a row they would differ between the two.

READING -> IDENTITY -> VERDICT -> ANCHOR
    A channel's identity is seen only now and then (the identity timeline), so a change is known
    only to lie between the last sight of the old identity and the first sight of the new one.
    Strictly between the two a reading keeps the OLD identity and is flagged identity_bracketed;
    from the first sight on it takes the new one. Then the ledger is asked for the verdict on that
    identity, for that channel, at the reading's own time.

WHAT CHANGED IS FOUND BY POSITION, NEVER BY TIME
    The next build takes the log lines after the positions the last one recorded, and compares the
    verdicts in force then and now. The local clock may be off by up to the clock check's
    tolerance, and a comparison with it could skip rows for good. Positions mean something only
    while the logs are append-only, so the manifest also keeps each consumed prefix's SHA-256; any
    mismatch makes the build full.

THE DEADBAND CROSSES MIDNIGHT
    The filter compares a reading with the last KEPT one, which may be days old. So each day's end
    state is saved, and a later day is rebuilt when the state coming into it differs from the one it
    was built with. When the two agree again, every later day is already right and the work stops.
    The reference restarts when the anchor or the matched rules entry changes. The whole entry
    counts, not its number: one part's humidity and temperature can share a bound of 0.1.

CRASHES
    The `building` marker is on disk before the first partition is written and is removed after the
    manifest is swapped in. A build that finds it was interrupted, so it builds in full. A leftover
    `pulling` marker means the logs may lack lines: the build refuses and names the run to repair,
    since only a pull or a repair may write the logs.

BRONZE IS CHECKED AGAINST THE CHANGE INDEX
    In every partition it reads, the rows each pass left must number what the index says that pass
    added. A row the index does not know, or a line with no rows, stops the build.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
from bisect import bisect_left, bisect_right
from pathlib import Path

from ..labels import _RESOLUTIONS, Entry, Ledger, _Index, load as load_ledger
from ..manifest import atomic_write
from ..rules import SCHEMA_VERSION, NoiseBound, Rules
from . import store
from .noise import _number
from .sink import _dumps, _segment, append_log

__all__ = ["SilverRefused", "build", "replay", "read_builds", "SILVER_VERSION"]

SILVER_VERSION = 1                      # raise it when the same inputs would give other rows: forces a full build
BUILDING = "building"
MODEL = "sensor_model"
UTC = dt.timezone.utc
_NO_STATE = {"anchor": None, "bound": None, "last": None}


class SilverRefused(RuntimeError):
    """The build will not run on these inputs; the message says what to do."""


def _t(s: str) -> dt.datetime:
    return dt.datetime.fromisoformat(s.replace("Z", "+00:00"))


# --------------------------------------------------------------------------- #
# The logs, read by position.
# --------------------------------------------------------------------------- #
class _Log:
    """An append-only log's complete lines. A torn last line is not counted (and not cut either:
    silver never writes the logs)."""

    def __init__(self, path: Path, lines: int | None = None):
        data = path.read_bytes() if path.is_file() else b""
        self.raw = data[: data.rfind(b"\n") + 1].splitlines(keepends=True)
        if lines is not None:
            self.raw = self.raw[:lines]
        self.lines = [json.loads(l) for l in self.raw]

    def position(self) -> dict:
        return {"lines": len(self.raw), "sha256": self.prefix(len(self.raw))}

    def prefix(self, n: int) -> str | None:
        return hashlib.sha256(b"".join(self.raw[:n])).hexdigest() if n <= len(self.raw) else None


# --------------------------------------------------------------------------- #
# One channel: identity and verdict at a time.
# --------------------------------------------------------------------------- #
class _Channel:
    """A channel's identity history (its timeline lines, in log order) against the live verdicts."""

    def __init__(self, key: tuple, lines: list[dict], index: _Index, rules: Rules):
        self.source, self.entity, self.sensor = key
        self.lines, self.index, self.rules = lines, index, rules
        self.seen = [_t(l["seen_at"]) if l.get("seen_at") else None for l in lines]
        self.confirmed = [_t(l["prev_confirmed_at"]) if l.get("prev_confirmed_at") else None for l in lines]
        # The answer can change only at these times. Between two of them, and exactly on each one,
        # it is constant, so one lookup serves every reading there.
        cuts = {t for t in self.seen + self.confirmed if t is not None}
        for k in {self.key(i) for i in range(len(lines))} - {None}:
            cuts |= {t for e in index.by_key.get(k, ()) for t in (e.valid_from, e.valid_to) if t is not None}
        self.cuts = sorted(cuts)
        self._answers: dict[int, dict] = {}

    def key(self, i: int) -> str | None:
        return self.lines[i]["natural_keys"].get(MODEL)

    def title(self, i: int) -> str | None:
        return self.lines[i]["labels"].get(MODEL)

    def in_force(self, t: dt.datetime) -> tuple[int, bool]:
        """(which line's identity is in force at t, is t inside a bracket).

        The latest line in LOG order first seen at or before t, so of two lines sharing one Date
        second the later wins. Before the first sight, the first identity. A line with no
        seen_at never takes effect: when it appeared is unknown and no rule is guessed (E8)."""
        i = 0
        for j in range(1, len(self.lines)):
            if self.seen[j] is not None and self.seen[j] <= t:
                i = j
        bracketed = any(self.seen[j] is not None and self.confirmed[j] is not None
                        and self.confirmed[j] < t < self.seen[j] for j in range(i + 1, len(self.lines)))
        return i, bracketed

    def span(self, i: int) -> tuple[dt.datetime | None, dt.datetime | None]:
        """[from, to) in which line i's identity can be in force (None: unbounded)."""
        later = [s for s in self.seen[i + 1:] if s is not None]
        return (self.seen[i] if i else None), (min(later) if later else None)

    def answer(self, t: dt.datetime) -> dict:
        """The row fields that depend only on when, plus the bound entry and the filter's (anchor,
        bound) pair. Shared by every reading in the same stretch of time."""
        cell = bisect_left(self.cuts, t) + bisect_right(self.cuts, t)
        if cell not in self._answers:
            self._answers[cell] = self._answer(t)
        return self._answers[cell]

    def _answer(self, t: dt.datetime) -> dict:
        i, bracketed = self.in_force(t)
        line, key, title = self.lines[i], self.key(i), self.title(i)
        e: Entry | None = self.index.win(key, title, self.entity, self.sensor, t) if key is not None else None
        anchor = None if e is None else {"is_entity": e.key, "same_as": e.canonical, "not_an_entity": None}[e.action]
        bound = self.rules.noise_bound({**line["natural_keys"], MODEL: anchor}) if anchor is not None else None
        return {
            "row": {
                "identity_capture_sha256": line.get("capture_sha256"),
                "typed_name": line["observed"].get(MODEL), "title": title, "unit": line["observed"].get("unit"),
                "natural_key": key, "identity_bracketed": bracketed,
                "verdict_seq": e.seq if e else None, "anchor_id": anchor,
                "resolution": e.action if e else "missing_key" if key is None else "unresolved",
                "evidence_grade": e.evidence_grade if e else None if key is None else "Unresolved"},
            "bound": bound,
            "no_filter": "no_verdict" if e is None else "no_bound",
            "restart": {"anchor": anchor, "bound": _entry(bound), "last": None} if bound else _NO_STATE}


def _entry(b: NoiseBound) -> dict:
    return {"match": {f: sorted(v) for f, v in b.match.items()}, "bound": b.bound,
            "range_min": b.range_min, "range_max": b.range_max}


def _rows(ch: _Channel, bronze: list[dict], state: dict) -> tuple[list[dict], dict]:
    """Silver rows for one day's bronze rows (in time order), and the filter's state after them."""
    out = []
    for r in bronze:
        a = ch.answer(_t(r["observed_at"]))
        bound, fresh = a["bound"], a["restart"]
        if state["anchor"] != fresh["anchor"] or state["bound"] != fresh["bound"]:
            state = fresh
        v = _number(r["value"])
        kept = pinned = None
        if v is None:
            status = "not_numeric"                       # never moves the reference
        elif bound is None:
            status = a["no_filter"]
        else:
            status = "filtered"
            pinned = ((bound.range_max is not None and v >= bound.range_max)
                      or (bound.range_min is not None and v <= bound.range_min))
            kept = state["last"] is None or abs(v - state["last"]) > bound.bound
            if kept:
                state = {**state, "last": v}
        out.append({
            "record_key": r["record_key"], "capture_sha256": r.get("capture_sha256"),
            "source": r["source"], "entity_id": r["entity_id"], "sensor_id": r["sensor_id"],
            "observed_at": r["observed_at"], "server_time": r.get("server_time"),
            "value": r["value"] if v is None else v,     # one JSON type for every number (S8)
            **a["row"], "deadband_kept": kept, "deadband_status": status, "pinned": pinned})
    return out, state


# --------------------------------------------------------------------------- #
# What a build reads, and which partitions it must rebuild.
# --------------------------------------------------------------------------- #
class _Inputs:
    """The logs, the ledger as of `as_of` and the rules, arranged by channel."""

    def __init__(self, rules: Rules, changes: _Log, timeline: _Log, ledger: Ledger, as_of: str):
        self.rules, self.changes, self.timeline, self.ledger, self.as_of = rules, changes, timeline, ledger, as_of
        other = {l["source"] for l in changes.lines + timeline.lines} - {rules.source_id}
        if other:
            raise SilverRefused(f"the store also holds {', '.join(sorted(other))}; silver builds one source per "
                                f"store, and these rules are for {rules.source_id}")
        if len(ledger) and ledger.entries[0].source != rules.source_id:
            raise SilverRefused(f"the ledger is for {ledger.entries[0].source!r}, the rules for {rules.source_id!r}")
        self.view = [e for e in ledger.view(as_of=as_of) if e.action in _RESOLUTIONS]
        index = _Index(self.view)
        by: dict[tuple, list[dict]] = {}
        for l in timeline.lines:
            by.setdefault((l["source"], l["entity_id"], l["sensor_id"]), []).append(l)
        self.channels = {k: _Channel(k, v, index, rules) for k, v in by.items()}
        self.days: dict[tuple, dict[str, dict]] = {}     # channel -> day -> {run: rows it added}
        for l in changes.lines:
            runs = self.days.setdefault((l["source"], l["entity_id"], l["sensor_id"]), {}).setdefault(l["day"], {})
            runs[l["run"]] = runs.get(l["run"], 0) + l["rows_added"]
        unknown = sorted(set(self.days) - set(self.channels))
        if unknown:
            raise SilverRefused(f"channel {'/'.join(unknown[0][1:])} has readings but no line in {store.TIMELINE}; "
                                "run `anchorkey repair --rebuild`")

    def positions(self) -> dict:
        n = self.ledger._prefix_len(self.as_of)
        return {"as_of": self.as_of, "rules_sha256": self.rules.sha256, "rules_schema_version": SCHEMA_VERSION,
                "ledger": {"seq": n, "sha256": self.ledger.sha256(self.as_of)},
                "changes": self.changes.position(), "timeline": self.timeline.position()}


def _mismatches(m: dict, rules: Rules, ledger: Ledger, changes: _Log, timeline: _Log) -> list[str]:
    """Which of a manifest's four hashes no longer hold."""
    out = []
    if m["rules_sha256"] != rules.sha256:
        out.append("the rules file")
    if ledger._prefix_len(m["as_of"]) != m["ledger"]["seq"] or ledger.sha256(m["as_of"]) != m["ledger"]["sha256"]:
        out.append("the ledger up to its as_of")
    for name, log in (("changes", changes), ("timeline", timeline)):
        if log.prefix(m[name]["lines"]) != m[name]["sha256"]:
            out.append(f"{store.CHANGES if name == 'changes' else store.TIMELINE} up to line {m[name]['lines']}")
    return out


def _dirty(inp: _Inputs, prev: dict) -> dict[tuple, set[str]]:
    """The partitions something changed in since the build `prev` describes."""
    dirty: dict[tuple, set[str]] = {}

    def mark(ch: tuple, start: dt.datetime | None, end: dt.datetime | None) -> None:
        """Every existing day of `ch` that has a moment in [start, end)."""
        for d in inp.days.get(ch, {}):
            day = dt.datetime.fromisoformat(d).replace(tzinfo=UTC)
            if (end is None or day < end) and (start is None or day + dt.timedelta(days=1) > start):
                dirty.setdefault(ch, set()).add(d)

    for l in inp.changes.lines[prev["changes"]["lines"]:]:
        dirty.setdefault((l["source"], l["entity_id"], l["sensor_id"]), set()).add(l["day"])

    for l in inp.timeline.lines[prev["timeline"]["lines"]:]:
        times = [_t(l[f]) for f in ("prev_confirmed_at", "seen_at") if l.get(f)]
        mark((l["source"], l["entity_id"], l["sensor_id"]), min(times) if l.get("prev_confirmed_at") else None, None)

    # A verdict that came into force, or went out of it: wherever its scope meets an identity.
    before = {e.seq: e for e in inp.ledger.view(as_of=prev["as_of"]) if e.action in _RESOLUTIONS}
    now = {e.seq: e for e in inp.view}
    for seq in before.keys() ^ now.keys():
        e = before.get(seq) or now[seq]
        for k, ch in inp.channels.items():
            if not e.matches(e.label, ch.entity, ch.sensor):
                continue
            for i in range(len(ch.lines)):
                if ch.key(i) != e.key or (e.label is not None and e.label != ch.title(i)):
                    continue
                start, end = ch.span(i)
                start = max((t for t in (start, e.valid_from) if t is not None), default=None)
                end = min((t for t in (end, e.valid_to) if t is not None), default=None)
                if start is None or end is None or start < end:
                    mark(k, start, end)
    return dirty


# --------------------------------------------------------------------------- #
# Reading bronze and writing silver.
# --------------------------------------------------------------------------- #
def _part(kind: str, base: Path, ch: tuple) -> Path:
    return base / kind / _segment(ch[0], "source") / _segment(ch[1], "entity_id") / _segment(ch[2], "sensor_id")


def _bronze(root: Path, ch: tuple, day: str, runs: dict, *, replaying: bool) -> list[dict]:
    """The day's rows from the passes this build may see, in time order."""
    path = _part("readings", root, ch) / f"{day}.jsonl"
    # Split on newlines only: str.splitlines also splits on characters a typed text may contain (U+2028).
    rows = [json.loads(l) for l in path.read_bytes().split(b"\n") if l] if path.is_file() else []
    found: dict = {}
    for r in rows:
        found[r.get("capture_run")] = found.get(r.get("capture_run"), 0) + 1
    if replaying:                                          # later passes added rows to the same file
        found = {run: n for run, n in found.items() if run in runs}
        rows = [r for r in rows if r.get("capture_run") in runs]
    if None in found and None not in runs:
        raise SilverRefused(f"{'/'.join(ch[1:])} {day} has {found[None]} readings that name no capture, so what "
                            "they rest on cannot be traced; silver needs a store pulled with lineage")
    if found != runs:
        run = next(r for r in sorted({**found, **runs}, key=str) if found.get(r) != runs.get(r))
        raise SilverRefused(f"bronze and {store.CHANGES} disagree on {'/'.join(ch[1:])} {day}: run {run} left "
                            f"{found.get(run, 0)} rows there and the index says {runs.get(run, 0)}; "
                            "run `anchorkey repair --rebuild`")
    return sorted(rows, key=lambda r: (_t(r["observed_at"]), r["record_key"]))


def _put(path: Path, text: str) -> None:
    """Write unless the bytes are already there (a full build mostly confirms what it finds)."""
    data = text.encode("utf-8")
    if not (path.is_file() and path.read_bytes() == data):
        atomic_write(path, data)


def _write(root: Path, base: Path, inp: _Inputs, dirty: dict[tuple, set[str]] | None, *,
           replaying: bool = False) -> tuple[int, int, set[Path]]:
    """Build the dirty partitions (None: all of them) into `base`. Returns partitions and rows
    built, and every file a full build produced."""
    parts = rows_built = 0
    files: set[Path] = set()
    for ch in sorted(inp.days if dirty is None else dirty):
        state_file = _part("state", base, ch).with_suffix(".json")
        old = {}
        if dirty is not None and state_file.is_file():
            old = json.loads(state_file.read_text(encoding="utf-8"))["days"]
        new: dict[str, dict] = {}
        state = was = _NO_STATE                            # coming into the day: now, and when it was built
        for day, runs in sorted(inp.days[ch].items()):
            if day in old and day not in dirty[ch] and state == was:
                state = old[day]
            else:
                rows, state = _rows(inp.channels[ch], _bronze(root, ch, day, runs, replaying=replaying), state)
                path = _part("readings", base, ch) / f"{day}.jsonl"
                _put(path, "".join(_dumps(r) for r in rows))
                files.add(path)
                parts, rows_built = parts + 1, rows_built + len(rows)
            new[day] = state
            was = old.get(day, was)
        _put(state_file, json.dumps({"days": new}, sort_keys=True, ensure_ascii=False, indent=1) + "\n")
        files.add(state_file)
    return parts, rows_built, files


def _as_ledger(ledger: Ledger | str | Path | None) -> Ledger:
    if ledger is None:
        return Ledger.from_lines([])
    return ledger if isinstance(ledger, Ledger) else load_ledger(ledger)


def read_builds(root: str | Path) -> list[dict]:
    """Every finished build's manifest, oldest first."""
    return store.read_log(Path(root) / "silver" / "builds.jsonl")


def build(rules: Rules, root: str | Path, ledger: Ledger | str | Path | None, *, now: dt.datetime,
          full: bool = False, lock_timeout: float = 600.0) -> dict:
    """Bring <root>/silver up to date and return the build's manifest.

    `now` is the build's start on a checked clock. The build sees ledger lines recorded up to
    as_of = now, cut to the second, minus one second. `recorded_at` is stored in whole seconds, so a
    line written during the current second could still get company; one second back, every line
    the build can see was written before it started. `ledger` None: nothing is decided yet."""
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    as_of = (now.astimezone(UTC).replace(microsecond=0) - dt.timedelta(seconds=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    root = Path(root)
    base = root / "silver"
    with store.StoreLock(root, timeout=lock_timeout):
        crashed = store.read_marker(root)
        if crashed is not None:
            raise SilverRefused(f"pass {crashed.get('run')} did not finish, so the logs may lack lines; run "
                                f"`anchorkey repair --run {crashed.get('run')}` or let the next pull repair it")
        ledger = _as_ledger(ledger)                        # read under the lock, with the logs
        changes, timeline = _Log(root / store.CHANGES), _Log(root / store.TIMELINE)
        inp = _Inputs(rules, changes, timeline, ledger, as_of)

        try:
            prev = json.loads((base / "manifest.json").read_text(encoding="utf-8"))
        except (OSError, ValueError):
            prev = None
        interrupted = store.read_marker(root, BUILDING) is not None
        if full:
            why = "asked for"
        elif interrupted:
            why = "an earlier build was interrupted"
        elif prev is None:
            why = "no earlier build"
        elif prev.get("silver_version") != SILVER_VERSION:
            why = "the builder changed"
        else:
            bad = _mismatches(prev, rules, ledger, changes, timeline)
            why = f"changed since the last build: {', '.join(bad)}" if bad else None
        dirty = _dirty(inp, prev) if why is None else None

        if not interrupted:                                # an existing marker stays until a build finishes
            store.write_marker(root, {"as_of": as_of}, BUILDING)
        parts, rows, files = _write(root, base, inp, dirty)
        if dirty is None:                                  # what a full build did not produce is stale
            for kind in ("readings", "state"):
                for f in sorted((base / kind).rglob("*")) if (base / kind).is_dir() else []:
                    if f.is_file() and f not in files:
                        f.unlink()
        manifest = {"build": len(read_builds(root)) + 1, "silver_version": SILVER_VERSION, "source": rules.source_id,
                    "started_at": now.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
                    **inp.positions(), "mode": "incremental" if why is None else "full", "full_because": why,
                    "partitions_built": parts, "rows_built": rows,
                    # Identities with no time to apply them from: edge case E8, counted, not guessed.
                    "identity_lines_without_time": sum(1 for l in timeline.lines if not l.get("seen_at"))}
        append_log(base / "builds.jsonl", [_dumps(manifest)])
        atomic_write(base / "manifest.json", (json.dumps(manifest, sort_keys=True, indent=1) + "\n").encode())
        store.remove_marker(root, BUILDING)
    return manifest


def _consumed(root: Path, name: str, position: dict) -> _Log | None:
    """The log a past build read, cut where it stopped reading: the live file, or one that
    `repair --rebuild` set aside."""
    for p in [root / name, *sorted(root.glob(f"{name}.replaced-*"))]:
        log = _Log(p, position["lines"])
        if log.position() == {"lines": position["lines"], "sha256": position["sha256"]}:
            return log
    return None


def replay(rules: Rules, root: str | Path, ledger: Ledger | str | Path | None, manifest: dict,
           dest: str | Path, *, lock_timeout: float = 600.0) -> dict:
    """Make the build `manifest` describes again, into the empty folder `dest`, reading only what it
    read. Refuses, naming what differs, if the rules, the ledger or a log it read has changed."""
    root, dest = Path(root), Path(dest)
    if dest.resolve().is_relative_to(root.resolve()):
        raise SilverRefused("replay into a folder outside the store")
    if dest.exists() and any(dest.iterdir()):
        raise SilverRefused(f"{dest} is not empty")
    if manifest.get("silver_version") != SILVER_VERSION:
        raise SilverRefused(f"the build was made by silver version {manifest.get('silver_version')}, "
                            f"this is {SILVER_VERSION}")
    with store.StoreLock(root, timeout=lock_timeout):
        ledger = _as_ledger(ledger)
        logs = {n: _consumed(root, f, manifest[n]) for n, f in (("changes", store.CHANGES), ("timeline", store.TIMELINE))}
        nothing = _Log(root / "no-such-log")
        bad = _mismatches(manifest, rules, ledger, logs["changes"] or nothing, logs["timeline"] or nothing)
        if bad:
            raise SilverRefused(f"cannot replay build {manifest.get('build')}: changed since: {', '.join(bad)}")
        inp = _Inputs(rules, logs["changes"], logs["timeline"], ledger, manifest["as_of"])
        parts, rows, _ = _write(root, dest, inp, None, replaying=True)
    atomic_write(dest / "manifest.json", (json.dumps(manifest, sort_keys=True, indent=1) + "\n").encode())
    return {"build": manifest.get("build"), "partitions_built": parts, "rows_built": rows}
