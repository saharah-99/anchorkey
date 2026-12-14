# anchorkey: research/educational reference implementation for a technical paper series.
# Provided as-is under Apache-2.0 (no warranty); a personal learning project, not a commercial product.
"""
The local store's logs, lock, crash marker and repair. Standard library only.

    <root>/changes.jsonl              which (box, channel, day) partitions each pass added rows to
    <root>/identity_timeline.jsonl    one line whenever a channel's observed identity changes
    <root>/state/anchorkey.lock       held by every writer (a pull pass, repair)
    <root>/state/pulling              a pass in progress (names its run); left behind by a crash

WHY THE LOGS
    Bronze day files are rewritten to add rows, so nothing downstream can find "what changed" by
    looking at bronze itself. A pass writes one change-index line per partition it added rows to
    (the rows themselves carry their lineage, pipeline.sink), and one identity line per channel
    whose model, unit or title differs from its last logged one. Both logs are append-only and
    are read by POSITION: a consumer remembers how many lines it has seen, never a time, because
    the local clock can be off by up to the clock check's tolerance.

ONE WRITER AT A TIME (StoreLock)
    An OS-held lock on <root>/state/anchorkey.lock. The operating system releases it when the
    process dies, so a crash or a power cut never leaves it stuck. A multi-pass run takes it per
    pass, never across the sleep between passes.

CRASHES (the pulling marker, repair)
    A pass writes the marker before its first bronze write and removes it after its last log line
    and checkpoint save. A reading can never lose its lineage (it is in the row), but a crash can
    leave partitions changed and not indexed, or an identity change not logged. A pull that finds
    a leftover marker repairs that run first. `repair_run` appends what that run should have
    logged and did not, counted from bronze rows whose capture_run is the run, in the partitions
    its captures (detail requests included) touched; it never rewrites a line. `rebuild`
    regenerates both logs from bronze and every capture, keeping the replaced files.

ORDER OF RUNS AND CAPTURES
    Within a run, captures are ordered by `seq` (the order the pass made its requests); a server's
    Date can step back a second between two requests. Runs are ordered by their earliest capture
    Date (runs with none last), then the run manifest's started_at_utc where it exists, then the
    run id.
"""

from __future__ import annotations

import datetime as dt
import email.utils
import json
import os
import re
import sys
import time
from pathlib import Path
from typing import Iterable
from urllib.parse import unquote

from ..manifest import atomic_write
from ..rules import Rules
from .adapter import extract, resolve
from .checkpoint import Checkpoint
from .sink import _repair_tail, append_log, normalize_time

__all__ = ["StoreLock", "StoreBusy", "CHANGES", "TIMELINE", "server_time", "lineage",
           "range_readings", "identities", "identity_lines", "confirm", "read_marker",
           "write_marker", "remove_marker", "repair_run", "rebuild", "change_lines"]

CHANGES = "changes.jsonl"
TIMELINE = "identity_timeline.jsonl"
UTC = dt.timezone.utc


class StoreBusy(RuntimeError):
    """Another process holds the store's lock."""


# --------------------------------------------------------------------------- #
# The lock.
# --------------------------------------------------------------------------- #
class StoreLock:
    """`with StoreLock(root):` holds <root>/state/anchorkey.lock for the block. Waits up to
    `timeout` seconds for another writer, then raises StoreBusy."""

    def __init__(self, root: str | Path, *, timeout: float = 600.0, poll: float = 0.5):
        self.path = Path(root) / "state" / "anchorkey.lock"
        self.timeout, self.poll = timeout, poll
        self._f = None

    def _try(self) -> bool:
        fd = self._f.fileno()
        if sys.platform == "win32":
            import msvcrt
            try:
                self._f.seek(0)
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                return True
            except OSError:
                return False
        import fcntl
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return True
        except OSError:
            return False

    def __enter__(self) -> "StoreLock":
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._f = open(self.path, "a+b")
        deadline = time.monotonic() + self.timeout
        while not self._try():
            if time.monotonic() >= deadline:
                self._f.close()
                self._f = None
                raise StoreBusy(f"{self.path} is held by another anchorkey process")
            time.sleep(self.poll)
        return self

    def __exit__(self, *exc) -> None:
        if self._f is None:
            return
        try:
            if sys.platform == "win32":
                import msvcrt
                self._f.seek(0)
                msvcrt.locking(self._f.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl
                fcntl.flock(self._f.fileno(), fcntl.LOCK_UN)
        finally:
            self._f.close()
            self._f = None


# --------------------------------------------------------------------------- #
# Markers.
# --------------------------------------------------------------------------- #
def _marker(root: Path, name: str) -> Path:
    return Path(root) / "state" / name


def read_marker(root: str | Path, name: str = "pulling") -> dict | None:
    p = _marker(Path(root), name)
    if not p.is_file():
        return None
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError):
        return {"run": None, "unreadable": True}


def write_marker(root: str | Path, content: dict, name: str = "pulling") -> None:
    atomic_write(_marker(Path(root), name), (json.dumps(content, sort_keys=True) + "\n").encode())


def remove_marker(root: str | Path, name: str = "pulling") -> None:
    _marker(Path(root), name).unlink(missing_ok=True)


# --------------------------------------------------------------------------- #
# Lineage of one capture.
# --------------------------------------------------------------------------- #
def server_time(date_header: str | None) -> str | None:
    """An HTTP Date header as a UTC timestamp like 2026-12-13T03:55:22.000Z; None if absent or
    unreadable (unknown, never a guess)."""
    if not date_header:
        return None
    try:
        t = email.utils.parsedate_to_datetime(date_header)
    except (TypeError, ValueError):
        return None
    if t.tzinfo is None:
        return None
    return t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.000Z")


def lineage(run: str, line: dict) -> dict:
    """The four lineage fields (pipeline.sink) from a capture line of `run`."""
    return {"run": run, "seq": line["seq"], "sha256": line["stored_sha256"],
            "server_time": server_time((line.get("headers") or {}).get("date"))}


# --------------------------------------------------------------------------- #
# Parsing stored responses the way the pass does.
# --------------------------------------------------------------------------- #
def range_readings(rules: Rules, box: str, sensor: str, body: bytes) -> list[dict]:
    """The readings in one range response: every row that is an object, with its time (None if
    it has none) and value (None if null). The sink stores the complete ones and counts the rest
    as skipped, so every fetched row is accounted for."""
    try:
        rows = json.loads(body)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return []
    q = rules.requests
    out = []
    for r in rows if isinstance(rows, list) else []:
        if not isinstance(r, dict):
            continue
        at = next((r[f] for f in q.range_observed_at if r.get(f)), None)
        out.append({"source": rules.source_id, "entity_id": box, "sensor_id": sensor,
                    "observed_at": at, "value": resolve(r, q.range_value)})
    return out


def _template_re(rules: Rules, template: str) -> re.Pattern:
    out, i = "", 0
    for m in re.finditer(r"\{(entity_id|sensor_id|from|to)\}", template):
        out += re.escape(template[i:m.start()])
        name = {"from": "frm"}.get(m.group(1), m.group(1))
        out += f"(?P<{name}>[^/?&#]*)"
        i = m.end()
    return re.compile("^" + re.escape(rules.base_url) + out + re.escape(template[i:]) + "$")


def _target(rules: Rules, line: dict) -> tuple[str, str | None] | None:
    """(entity_id, sensor_id) a capture asked about, from its URL and the rules' templates."""
    q = rules.requests
    tpl = q.detail if line["purpose"] == "detail" else q.range
    m = _template_re(rules, tpl).match(line["url"])
    if not m:
        return None
    g = m.groupdict()
    return unquote(g["entity_id"]), (unquote(g["sensor_id"]) if g.get("sensor_id") else None)


# --------------------------------------------------------------------------- #
# The identity timeline.
# --------------------------------------------------------------------------- #
def identities(observations: Iterable[dict]) -> dict[tuple, dict]:
    """{(source, entity_id, sensor_id): {"observed": {field: raw}, "labels": {field: label},
    "natural_keys": {field: key}}} for every channel in one response. Item-scope fields apply to
    every channel of their item."""
    item: dict = {}
    chan: dict = {}
    for o in observations:
        where = item if o.get("sensor_id") is None else chan
        k = (o["source"], o["entity_id"]) if o.get("sensor_id") is None else (o["source"], o["entity_id"], o["sensor_id"])
        d = where.setdefault(k, {"observed": {}, "labels": {}, "natural_keys": {}})
        d["observed"][o["field"]] = o.get("raw")
        d["natural_keys"][o["field"]] = o.get("key")
        if o.get("label") is not None:
            d["labels"][o["field"]] = o["label"]
    out = {}
    for k, d in chan.items():
        base = item.get(k[:2], {"observed": {}, "labels": {}, "natural_keys": {}})
        out[k] = {f: {**base[f], **d[f]} for f in ("observed", "labels", "natural_keys")}
    return out


def _same(a: dict, b: dict) -> bool:
    return a["observed"] == b["observed"] and a["labels"] == b["labels"]


def _ckey(k: tuple) -> str:
    return f"{k[1]}/{k[2]}"


def identity_lines(found: dict[tuple, dict], last: dict[tuple, dict], cp: Checkpoint,
                   lin: dict | None) -> list[dict]:
    """The timeline lines one detail capture adds, updating `last` (channel -> its last logged
    identity) in place. A channel's first identity, and any change (including a change back),
    gets a line: seen_at is this capture's Date, prev_confirmed_at the Date of the last capture
    that showed the old identity (None the first time)."""
    out = []
    for k in sorted(found):
        cur = found[k]
        prev = last.get(k)
        if prev is not None and _same(prev, cur):
            continue
        conf = cp.sensors.get(_ckey(k), {}).get("identity_confirmed_at") if prev is not None else None
        line = {"source": k[0], "entity_id": k[1], "sensor_id": k[2], **cur,
                "seen_at": lin["server_time"] if lin else None, "prev_confirmed_at": conf,
                "capture_run": lin["run"] if lin else None, "capture_seq": lin["seq"] if lin else None,
                "capture_sha256": lin["sha256"] if lin else None}
        out.append(line)
        last[k] = cur
    return out


def confirm(cp: Checkpoint, found: dict[tuple, dict], lin: dict | None) -> None:
    """Each channel shown by this capture was confirmed at its Date. A capture without a Date
    never moves or erases a known confirmation."""
    t = lin["server_time"] if lin else None
    if t is None:
        return
    for k in found:
        s = cp.sensors.setdefault(_ckey(k), {})
        if s.get("identity_confirmed_at") is None or t > s["identity_confirmed_at"]:
            s["identity_confirmed_at"] = t


def _dumps(obj: dict) -> str:
    return json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(",", ":")) + "\n"


def read_log(path: Path) -> list[dict]:
    """Complete lines of an append-only log; a torn last line is ignored (not counted)."""
    if not path.is_file():
        return []
    data = path.read_bytes()
    if data and not data.endswith(b"\n"):
        data = data[: data.rfind(b"\n") + 1]
    return [json.loads(l) for l in data.decode("utf-8").splitlines() if l.strip()]


def last_identities(root: Path) -> dict[tuple, dict]:
    last = {}
    for l in read_log(Path(root) / TIMELINE):
        last[(l["source"], l["entity_id"], l["sensor_id"])] = {f: l[f] for f in ("observed", "labels", "natural_keys")}
    return last


def change_lines(run: str | None, counts: dict[tuple, int]) -> list[dict]:
    """Change-index lines for one pass: one per (source, entity_id, sensor_id, day) that gained
    rows, in a fixed order."""
    return [{"run": run, "source": s, "entity_id": e, "sensor_id": c, "day": d, "rows_added": n}
            for (s, e, c, d), n in sorted(counts.items()) if n]


# --------------------------------------------------------------------------- #
# Captures on disk.
# --------------------------------------------------------------------------- #
def _captures(run_dir: Path) -> list[dict]:
    """A run's capture lines, tolerating a file a crash left unclosed or torn."""
    return read_log(run_dir / "captures.jsonl")


def _bronze_counts(root: Path, run: str, partitions: Iterable[tuple]) -> dict[tuple, int]:
    out = {}
    for (s, e, c, d) in partitions:
        p = root / "readings" / s / e / c / f"{d}.jsonl"
        n = 0
        if p.is_file():
            for l in p.read_text(encoding="utf-8").splitlines():
                if l and json.loads(l).get("capture_run") == run:
                    n += 1
        out[(s, e, c, d)] = n
    return out


def _touched(rules: Rules, run_dir: Path, caps: list[dict]) -> tuple[set, list[tuple[dict, dict]]]:
    """Partitions a run's captures could have added rows to, and its detail captures with their
    identities, from the stored bodies (detail and data alike: a detail request stores each
    channel's newest reading)."""
    parts: set = set()
    details = []
    for line in caps:
        if line.get("http_status") != 200:
            continue
        body = (run_dir / line["stored_path"]).read_bytes()
        if line["purpose"] == "detail":
            out = extract(body, rules)
            rows = out.readings
            details.append((line, identities(out.observations)))
        elif line["purpose"].startswith("data_"):
            tgt = _target(rules, line)
            if tgt is None or tgt[1] is None:
                continue
            rows = range_readings(rules, tgt[0], tgt[1], body)
        else:
            continue
        for r in rows:
            if r.get("observed_at") and r.get("value") is not None:
                try:
                    day = normalize_time(r["observed_at"])[:10]
                except ValueError:
                    continue
                parts.add((r["source"], r["entity_id"], r["sensor_id"], day))
    return parts, details


# --------------------------------------------------------------------------- #
# Repair.
# --------------------------------------------------------------------------- #
def repair_run(rules: Rules, root: str | Path, run: str) -> dict:
    """Append what run `run` should have logged and did not; never rewrite a line. Call it with
    the store lock held. Removes the pulling marker if it names this run. Returns counts."""
    root = Path(root)
    run_dir = root / "captures" / run
    if not run_dir.is_dir():
        raise FileNotFoundError(f"no captures for run {run!r} under {root / 'captures'}")
    caps = sorted(_captures(run_dir), key=lambda l: l["seq"])
    parts, details = _touched(rules, run_dir, caps)
    for log in (CHANGES, TIMELINE):
        _repair_tail(root / log)                # a torn last line is cut, never counted

    have = {(l["run"], l["source"], l["entity_id"], l["sensor_id"], l["day"])
            for l in read_log(root / CHANGES)}
    counts = _bronze_counts(root, run, parts)
    new_changes = [l for l in change_lines(run, counts)
                   if (run, l["source"], l["entity_id"], l["sensor_id"], l["day"]) not in have]
    if new_changes:
        append_log(root / CHANGES, [_dumps(l) for l in new_changes])

    timeline = read_log(root / TIMELINE)
    logged = {(l.get("capture_run"), l.get("capture_seq"), l["entity_id"], l["sensor_id"]) for l in timeline}
    last = {}
    for l in timeline:
        if l.get("capture_run") != run:
            last[(l["source"], l["entity_id"], l["sensor_id"])] = {f: l[f] for f in ("observed", "labels", "natural_keys")}
    cp = Checkpoint.load(root, rules.source_id, rules.sha256)
    new_ident = []
    for line, found in details:
        lin = lineage(run, line)
        for l in identity_lines(found, last, cp, lin):
            if (run, line["seq"], l["entity_id"], l["sensor_id"]) not in logged:
                new_ident.append(l)
        confirm(cp, found, lin)
    if new_ident:
        append_log(root / TIMELINE, [_dumps(l) for l in new_ident])
    cp.save(root)
    m = read_marker(root)
    if m is not None and m.get("run") == run:
        remove_marker(root)
    return {"change_lines": len(new_changes), "identity_lines": len(new_ident)}


def _run_order(root: Path) -> list[str]:
    """Runs with captures, in store order: earliest capture Date (none last), then the manifest's
    started_at_utc where it exists, then the run id."""
    keys = []
    for d in sorted((root / "captures").iterdir()) if (root / "captures").is_dir() else []:
        if not d.is_dir():
            continue
        dates = [t for l in _captures(d) if (t := server_time((l.get("headers") or {}).get("date")))]
        started = None
        mf = d / "manifest.json"
        if mf.is_file():
            try:
                started = json.loads(mf.read_text(encoding="utf-8")).get("started_at_utc")
            except json.JSONDecodeError:
                started = None
        first = min(dates) if dates else None
        keys.append((first is None, first or "", started is None, started or "", d.name))
    return [k[-1] for k in sorted(keys)]


def _set_aside(path: Path) -> Path | None:
    if not path.exists():
        return None
    n = 1
    while path.with_name(f"{path.name}.replaced-{n}").exists():
        n += 1
    dest = path.with_name(f"{path.name}.replaced-{n}")
    path.rename(dest)
    return dest


def rebuild(rules: Rules, root: str | Path) -> dict:
    """Regenerate the change index (from bronze rows' capture_run) and the identity timeline (from
    every detail capture), in store order. The replaced files are renamed aside, never deleted,
    so a past build that read them can still be replayed. Call it with the store lock held."""
    root = Path(root)
    order = _run_order(root)
    rank = {r: i for i, r in enumerate(order)}
    counts: dict[str, dict[tuple, int]] = {}
    unattributed = 0
    for f in sorted((root / "readings").rglob("*.jsonl")) if (root / "readings").is_dir() else []:
        for l in f.read_text(encoding="utf-8").splitlines():
            if not l:
                continue
            r = json.loads(l)
            run = r.get("capture_run")
            if run is None:
                unattributed += 1
                continue
            k = (r["source"], r["entity_id"], r["sensor_id"], r["observed_at"][:10])
            counts.setdefault(run, {})
            counts[run][k] = counts[run].get(k, 0) + 1
    runs = sorted(counts, key=lambda r: (r not in rank, rank.get(r, 0), r))
    changes = [l for r in runs for l in change_lines(r, counts[r])]

    cp = Checkpoint.load(root, rules.source_id, rules.sha256)
    for s in cp.sensors.values():
        s.pop("identity_confirmed_at", None)
    last: dict = {}
    timeline = []
    for run in order:
        run_dir = root / "captures" / run
        caps = sorted(_captures(run_dir), key=lambda l: l["seq"])
        for line in caps:
            if line.get("purpose") != "detail" or line.get("http_status") != 200:
                continue
            out = extract((run_dir / line["stored_path"]).read_bytes(), rules)
            found = identities(out.observations)
            lin = lineage(run, line)
            timeline += identity_lines(found, last, cp, lin)
            confirm(cp, found, lin)

    kept = [str(p.name) for p in (_set_aside(root / CHANGES), _set_aside(root / TIMELINE)) if p]
    atomic_write(root / CHANGES, "".join(_dumps(l) for l in changes).encode("utf-8"))
    atomic_write(root / TIMELINE, "".join(_dumps(l) for l in timeline).encode("utf-8"))
    cp.save(root)
    remove_marker(root)
    return {"change_lines": len(changes), "identity_lines": len(timeline), "kept": kept,
            "unattributed_rows": unattributed}
