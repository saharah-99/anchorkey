# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
The run checkpoint: how far each sensor has been caught up, and when each box last showed new data.

    <root>/state/<source>.json

    {"version": 1, "source": ..., "rules_sha256": ...,
     "sensors": {"<entity_id>/<sensor_id>": {"caught_up_to": t, "last_new_at": t}},
     "boxes":   {"<entity_id>": {"last_probe_at": t, "last_new_at": t}}}

ORDER OF WRITES (why a crash loses nothing)
    The pipeline writes readings to the sink first and advances the checkpoint second. A crash in
    between leaves the checkpoint behind the sink; the next run fetches that window again and the
    idempotent sink absorbs the duplicates. The opposite order could skip a window for good.

CAUGHT UP FROM THE LAST SUCCESS
    `caught_up_to` is the upper bound of the last range request that succeeded, in server time. The
    next request for that sensor starts there, whatever happened in between: failed requests,
    dormancy, or a per-box probe. That is what keeps per-box dormant probing lossless: the probe
    only says something new arrived; the catch-up then fetches everything since `caught_up_to`.

NEVER BACKWARDS
    `caught_up_to` and the box times may only move forward. A checkpoint that would move back
    almost always means a wrong clock (a laptop clock 12 hours fast once produced a fake outage),
    so it is refused rather than silently rewritten.

Saved atomically (temporary file, then rename), with sorted keys, so the same state gives the
same bytes.
"""

from __future__ import annotations

import datetime as dt
import json
import os
from pathlib import Path

from ..manifest import replace_file

__all__ = ["Checkpoint", "CheckpointError"]

VERSION = 1


class CheckpointError(ValueError):
    pass


def _iso(t: dt.datetime) -> str:
    if t.tzinfo is None:
        raise CheckpointError("checkpoint times must be timezone-aware (server time, UTC)")
    return t.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def _parse(s: str | None) -> dt.datetime | None:
    return None if s is None else dt.datetime.fromisoformat(s.replace("Z", "+00:00"))


class Checkpoint:
    def __init__(self, source: str, rules_sha256: str | None = None):
        self.source = source
        self.rules_sha256 = rules_sha256
        self.sensors: dict[str, dict] = {}
        self.boxes: dict[str, dict] = {}

    # -- persistence -------------------------------------------------------- #
    @staticmethod
    def path(root: str | Path, source: str) -> Path:
        return Path(root) / "state" / f"{source}.json"

    @classmethod
    def load(cls, root: str | Path, source: str, rules_sha256: str | None = None) -> "Checkpoint":
        """The saved checkpoint, or a fresh one. `rules_sha256` is recorded as the current rules."""
        p = cls.path(root, source)
        cp = cls(source, rules_sha256)
        if not p.is_file():
            return cp
        doc = json.loads(p.read_text(encoding="utf-8"))
        if doc.get("version") != VERSION:
            raise CheckpointError(f"{p}: checkpoint version {doc.get('version')} is not {VERSION}")
        if doc.get("source") != source:
            raise CheckpointError(f"{p}: checkpoint is for source {doc.get('source')!r}, not {source!r}")
        cp.sensors, cp.boxes = doc.get("sensors", {}), doc.get("boxes", {})
        cp.previous_rules_sha256 = doc.get("rules_sha256")
        return cp

    def save(self, root: str | Path) -> Path:
        p = self.path(root, self.source)
        p.parent.mkdir(parents=True, exist_ok=True)
        doc = {"version": VERSION, "source": self.source, "rules_sha256": self.rules_sha256,
               "sensors": self.sensors, "boxes": self.boxes}
        tmp = p.with_name(p.name + ".tmp")
        with open(tmp, "w", encoding="utf-8", newline="\n") as f:
            f.write(json.dumps(doc, sort_keys=True, indent=1, ensure_ascii=False) + "\n")
            f.flush()
            os.fsync(f.fileno())
        replace_file(tmp, p)
        return p

    # -- sensors ------------------------------------------------------------ #
    @staticmethod
    def _skey(entity_id: str, sensor_id: str) -> str:
        return f"{entity_id}/{sensor_id}"

    def caught_up_to(self, entity_id: str, sensor_id: str) -> dt.datetime | None:
        return _parse(self.sensors.get(self._skey(entity_id, sensor_id), {}).get("caught_up_to"))

    def last_new_at(self, entity_id: str, sensor_id: str | None = None) -> dt.datetime | None:
        if sensor_id is None:
            return _parse(self.boxes.get(entity_id, {}).get("last_new_at"))
        return _parse(self.sensors.get(self._skey(entity_id, sensor_id), {}).get("last_new_at"))

    def advance_sensor(self, entity_id: str, sensor_id: str, caught_up_to: dt.datetime,
                       got_new: bool) -> None:
        """Record a successful catch-up for one sensor up to `caught_up_to` (server time)."""
        s = self.sensors.setdefault(self._skey(entity_id, sensor_id), {})
        prev = _parse(s.get("caught_up_to"))
        if prev is not None and caught_up_to < prev:
            raise CheckpointError(f"{entity_id}/{sensor_id}: caught_up_to would move back from "
                                  f"{_iso(prev)} to {_iso(caught_up_to)}; check the clock")
        s["caught_up_to"] = _iso(caught_up_to)
        if got_new:
            s["last_new_at"] = _iso(caught_up_to)
            self._box_new(entity_id, caught_up_to)

    # -- boxes -------------------------------------------------------------- #
    def record_probe(self, entity_id: str, at: dt.datetime, got_new: bool) -> None:
        """Record a per-box probe (one latest-state request for the whole box)."""
        b = self.boxes.setdefault(entity_id, {})
        prev = _parse(b.get("last_probe_at"))
        if prev is not None and at < prev:
            raise CheckpointError(f"{entity_id}: probe time would move back; check the clock")
        b["last_probe_at"] = _iso(at)
        if got_new:
            self._box_new(entity_id, at)

    def note_new_at(self, entity_id: str, at: dt.datetime) -> None:
        """Move the box's last_new_at forward to `at` (the scheduled time of the pass that saw new
        data); never backward."""
        self._box_new(entity_id, at)

    def _box_new(self, entity_id: str, at: dt.datetime) -> None:
        b = self.boxes.setdefault(entity_id, {})
        prev = _parse(b.get("last_new_at"))
        if prev is None or at > prev:
            b["last_new_at"] = _iso(at)
