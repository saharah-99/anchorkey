# anchorkey: research/educational reference implementation for a technical paper series.
# Provided as-is under Apache-2.0 (no warranty); a personal learning project, not a commercial product.
"""
The local sink: readings as JSON Lines, one file per sensor per UTC day. Standard library only.

    <root>/readings/<source>/<entity_id>/<sensor_id>/<YYYY-MM-DD>.jsonl

    <root>/identity/<source>/<entity_id>.jsonl            (what each sensor is: see write_identity)

IDEMPOTENT BY CONSTRUCTION
    A reading's key is made from the data alone: (source, entity_id, sensor_id, observed_at). No run
    id, no wall-clock time. Writing the same readings twice changes nothing, not even the file
    bytes: rows are kept sorted by observed_at, serialized with sorted keys, and a file is only
    rewritten when its content changes. That is what makes a crashed run safe to repeat: the
    pipeline writes here FIRST and advances its checkpoint SECOND, so a crash between the two means
    the window is fetched again and the duplicates are absorbed (at-least-once fetching, exactly-once
    results).

REVISIONS ARE NOT OVERWRITTEN
    If a reading arrives again with the same key but a different value, the stored value is kept
    and the disagreement is appended to <root>/conflicts.jsonl. Values are compared as numbers
    where both parse as numbers, so "13.50" and 13.5 are the same reading (openSenseMap changed
    from strings to numbers in December 2026); anything else is compared as text.

ATOMIC WRITES
    Each file is written to a temporary name in the same folder and then renamed over the old one
    (os.replace). A reader sees the old file or the new one, never half of either.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import re
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Iterable

from ..manifest import atomic_write, replace_file

__all__ = ["SinkResult", "record_key", "write_readings", "read_readings", "normalize_time",
           "write_identity"]

_SAFE = re.compile(r"^[A-Za-z0-9_.\-]+$")


def normalize_time(value: str) -> str:
    """RFC 3339 UTC with milliseconds and a Z, from either openSenseMap format. A time without a
    zone is refused: the sink never guesses one."""
    t = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    if t.tzinfo is None:
        raise ValueError(f"observed_at without a time zone: {value!r}")
    return t.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def record_key(source: str, entity_id: str, sensor_id: str, observed_at: str) -> str:
    """Deterministic identity of one reading (observed_at already normalized)."""
    return hashlib.sha256("\x1f".join((source, entity_id, sensor_id, observed_at)).encode()).hexdigest()


def _same_value(a, b) -> bool:
    """Two values are the same reading when their _value_key is equal: one definition, used both
    to compare a re-fetched reading with the stored one and to de-duplicate logged conflicts."""
    return _value_key(a) == _value_key(b)


def _segment(name: str, what: str) -> str:
    if not isinstance(name, str) or not _SAFE.match(name) or name in (".", ".."):
        raise ValueError(f"{what} {name!r} cannot be used as a file name")
    return name


@dataclass
class SinkResult:
    added: int = 0
    duplicates: int = 0
    conflicts: int = 0
    skipped: int = 0                   # rows without the fields a reading needs
    skipped_by: dict = field(default_factory=dict)   # reason ("null_value", "missing_field") -> count
    files_written: list[str] = field(default_factory=list)
    added_rows: list[dict] = field(default_factory=list)


_atomic_write = atomic_write            # one helper, in manifest.py (the ledger uses it too)


def append_log(path: Path, lines: Iterable[str]) -> None:
    """Append whole lines to an operational log (conflicts.jsonl, late_arrivals.jsonl).

    Appends are not atomic: a crash can leave a half-written last line. It is cut off before the
    next append, so the log stays one JSON object per line and the run never stops on a torn line
    (D-061). A crash loses log entries, never a reading: the readings are already in the sink
    (sink first, log second). It can lose the rest of the batch being written, not only the line it
    cut: every late arrival one re-check found, for example. A lost conflict entry is logged again
    the next time that reading is fetched; a lost late-arrival entry is not, since the reading is no
    longer new."""
    path.parent.mkdir(parents=True, exist_ok=True)
    _repair_tail(path)
    with open(path, "a", encoding="utf-8", newline="\n") as f:
        for line in lines:
            f.write(line)
        f.flush()
        os.fsync(f.fileno())


def _repair_tail(path: Path, *, block: int = 65536) -> None:
    """Cut a torn last line (no closing newline) off a log, reading only the file's end: logs grow
    for the life of a store, so this never reads the whole file."""
    if not path.is_file():
        return
    with open(path, "r+b") as f:
        end = f.seek(0, os.SEEK_END)
        if end == 0:
            return
        f.seek(end - 1)
        if f.read(1) == b"\n":
            return
        pos = end
        while pos > 0:                                  # walk back to the last newline
            start = max(0, pos - block)
            f.seek(start)
            i = f.read(pos - start).rfind(b"\n")
            if i >= 0:
                f.truncate(start + i + 1)
                return
            pos = start
        f.truncate(0)                                   # one torn line and nothing before it


def _value_key(v) -> str:
    """The canonical spelling of a value, exact (no rounding to a context precision):
      numbers  (anything Decimal parses from str(v)): "13.50", 13.5 and "1.35E+1" -> "n:135e-1";
               -0 and 0 -> "n:0"; every NaN -> "n:nan"; "n:inf" / "n:-inf";
      the rest: its text, str(v) ("t:...").
    openSenseMap moved from strings to numbers in December 2026, so "13.50" and 13.5 must be one
    reading; a non-number is compared as the text the source sent."""
    try:
        d = Decimal(str(v))
    except (InvalidOperation, ValueError):
        return "t:" + str(v)
    if d.is_nan():
        return "n:nan"
    if d.is_infinite():
        return "n:-inf" if d < 0 else "n:inf"
    if d.is_zero():
        return "n:0"
    sign, digits, exp = d.as_tuple()
    digits = list(digits)
    while digits[-1] == 0:                                     # 13.50 -> 135e-1, exactly
        digits.pop()
        exp += 1
    return f"n:{'-' if sign else ''}{''.join(map(str, digits))}e{exp}"


def _dumps(row: dict) -> str:
    return json.dumps(row, sort_keys=True, ensure_ascii=False, separators=(",", ":")) + "\n"


def _load(path: Path) -> dict[str, dict]:
    if not path.is_file():
        return {}
    rows = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        if line:
            r = json.loads(line)
            rows[r["record_key"]] = r
    return rows


_CAPTURE_FIELDS = ("capture_run", "capture_seq", "capture_sha256", "server_time")


def _lineage(capture: dict | None) -> dict:
    """The four lineage fields a new row carries, from the capture that delivered it.

    `capture` has exactly the keys run, seq, sha256 and server_time: the run id, the capture's
    sequence number in that run, the SHA-256 of the stored (redacted) response, and the response's
    HTTP Date header (None when it had none: unknown, never a guess)."""
    if capture is None:
        return {}
    if not isinstance(capture, dict) or set(capture) != {"run", "seq", "sha256", "server_time"}:
        raise ValueError("capture must have exactly the keys run, seq, sha256, server_time")
    run, seq, sha, server = capture["run"], capture["seq"], capture["sha256"], capture["server_time"]
    if not isinstance(run, str) or not run:
        raise ValueError(f"capture run must be a non-empty string, got {run!r}")
    if not isinstance(seq, int) or isinstance(seq, bool) or seq < 1:
        raise ValueError(f"capture seq must be a positive integer, got {seq!r}")
    if not isinstance(sha, str) or not re.fullmatch(r"[0-9a-f]{64}", sha):
        raise ValueError(f"capture sha256 must be 64 lowercase hex digits, got {sha!r}")
    if server is not None and not isinstance(server, str):
        raise ValueError(f"capture server_time must be a string or None, got {server!r}")
    return dict(zip(_CAPTURE_FIELDS, (run, seq, sha, server)))


def write_readings(root: str | Path, readings: Iterable[dict], *, capture: dict | None = None) -> SinkResult:
    """Merge readings (dicts from pipeline.extract: source, entity_id, sensor_id, observed_at, value)
    into the sink. Returns what changed. Safe to call again with the same readings.

    LINEAGE IN THE ROW
        With `capture` (see _lineage), every row this call ADDS carries capture_run, capture_seq,
        capture_sha256 and server_time, written in the same atomic file write as the reading. The
        sink keeps a reading's first value, so the first capture is the true origin of the stored
        value: a duplicate or a conflicting re-fetch never replaces the lineage. Without
        `capture`, rows carry none of the four."""
    root = Path(root)
    lineage = _lineage(capture)
    res = SinkResult()
    by_file: dict[Path, list[dict]] = {}
    for r in readings:
        reason = ("missing_field" if not all(r.get(k) for k in ("source", "entity_id", "sensor_id", "observed_at"))
                  else "null_value" if r.get("value") is None else None)
        if reason:
            res.skipped += 1
            res.skipped_by[reason] = res.skipped_by.get(reason, 0) + 1
            continue
        at = normalize_time(r["observed_at"])
        path = (root / "readings" / _segment(r["source"], "source") / _segment(r["entity_id"], "entity_id")
                / _segment(r["sensor_id"], "sensor_id") / f"{at[:10]}.jsonl")
        row = {"source": r["source"], "entity_id": r["entity_id"], "sensor_id": r["sensor_id"],
               "observed_at": at, "value": r["value"],
               "record_key": record_key(r["source"], r["entity_id"], r["sensor_id"], at), **lineage}
        by_file.setdefault(path, []).append(row)

    conflicts = []
    for path, rows in sorted(by_file.items()):
        existing = _load(path)
        changed = False
        for row in rows:
            old = existing.get(row["record_key"])
            if old is None:
                existing[row["record_key"]] = row
                res.added += 1
                res.added_rows.append(row)
                changed = True
            elif _same_value(old["value"], row["value"]):
                res.duplicates += 1
            else:
                res.conflicts += 1
                conflicts.append({"record_key": row["record_key"], "source": row["source"],
                                  "entity_id": row["entity_id"], "sensor_id": row["sensor_id"],
                                  "observed_at": row["observed_at"], "kept": old["value"],
                                  "received": row["value"],
                                  # the capture that disagreed (the kept value's is in the row)
                                  **{k: lineage[k] for k in _CAPTURE_FIELDS[:3] if k in lineage}})
        if changed:
            body = "".join(_dumps(r) for r in sorted(existing.values(),
                                                     key=lambda r: (r["observed_at"], r["record_key"])))
            _atomic_write(path, body.encode("utf-8"))
            res.files_written.append(path.relative_to(root).as_posix())
    if conflicts:
        # Log each disagreement once: a re-check or a repeated window must not count it again.
        log = root / "conflicts.jsonl"
        _repair_tail(log)
        seen = set()
        if log.is_file():
            for line in log.read_text(encoding="utf-8").splitlines():
                if line:
                    c = json.loads(line)
                    seen.add((c["record_key"], _value_key(c["received"])))
        new = []
        for c in conflicts:
            k = (c["record_key"], _value_key(c["received"]))
            if k not in seen:
                seen.add(k)
                new.append(_dumps(c))
        if new:
            append_log(log, new)
    return res


def read_readings(root: str | Path, source: str, entity_id: str, sensor_id: str) -> list[dict]:
    """Every stored reading of one sensor, in time order."""
    folder = (Path(root) / "readings" / _segment(source, "source") / _segment(entity_id, "entity_id")
              / _segment(sensor_id, "sensor_id"))
    out = []
    for f in sorted(folder.glob("*.jsonl")):
        out += [json.loads(l) for l in f.read_text(encoding="utf-8").splitlines() if l]
    return out


def write_identity(root: str | Path, observations: Iterable[dict]) -> int:
    """Store identity observations (from pipeline.extract) so SQL can join readings to keys.

        <root>/identity/<source>/<entity_id>.jsonl

    One row per distinct (sensor, field, raw value, raw label) ever observed, with the key and
    status the rules derived from it. `label` is the cleaned label a verdict names
    (labels.clean_label); `label_raw` is the text exactly as the source sent it. Like readings, the row key comes from the data only, so repeating a
    write changes nothing. A sensor renamed by its owner simply gains a second row; the readings
    themselves carry no identity, so a join picks the observation it needs.
    Returns the number of rows added.
    """
    root = Path(root)
    by_file: dict[Path, list[dict]] = {}
    for o in observations:
        if not o.get("source") or not o.get("entity_id"):
            continue
        sensor = o.get("sensor_id")
        label_raw = o.get("label_raw", o.get("label"))
        ident = hashlib.sha256(json.dumps([o["source"], o["entity_id"], sensor, o["field"], o.get("raw"),
                                           label_raw], ensure_ascii=False).encode()).hexdigest()
        row = {"source": o["source"], "entity_id": o["entity_id"], "sensor_id": sensor,
               "field": o["field"], "regime": o["regime"], "raw": o.get("raw"), "key": o.get("key"),
               "label": o.get("label"), "label_raw": label_raw, "status": o.get("status"),
               "identity_key": ident}
        path = root / "identity" / _segment(o["source"], "source") / f"{_segment(o['entity_id'], 'entity_id')}.jsonl"
        by_file.setdefault(path, []).append(row)
    added = 0
    for path, rows in sorted(by_file.items()):
        existing = {r["identity_key"]: r for r in (json.loads(l) for l in
                    (path.read_text(encoding="utf-8").splitlines() if path.is_file() else []) if l)}
        new = [r for r in rows if r["identity_key"] not in existing]
        for r in new:
            existing[r["identity_key"]] = r
        added += len({r["identity_key"] for r in new})
        if new:
            body = "".join(_dumps(r) for r in sorted(existing.values(), key=lambda r: (
                str(r["sensor_id"]), r["field"], str(r["raw"]), r["identity_key"])))
            _atomic_write(path, body.encode("utf-8"))
    return added
