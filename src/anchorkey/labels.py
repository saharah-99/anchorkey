# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
labels.py — the effective-dated label ledger: human verdicts about identity, kept as data.

WHY A LEDGER
    Normalization merges only what the string proves. Everything else (is `hhdc1080` a typo of
    `hdc1080`? are `bme280` and `bmp280` one part or two?) is decided by a person reading a
    manufacturer's catalog, and catalogs change. So a verdict is a dated fact with evidence,
    not a tweak to the matcher. This module stores those facts in an append-only JSONL file,
    one verdict per line, and answers "what did the ledger say?" reproducibly.

TWO KINDS OF TIME (bitemporal)
    valid time        [valid_from, valid_to): when the verdict is TRUE IN THE WORLD. A null
                      bound is unbounded. This is what a reading's own timestamp is joined on.
    transaction time  recorded_at: when the verdict was WRITTEN DOWN. Every query takes a
                      mandatory `as_of`, which means "use only what had been recorded by then".

    Pinning a run to (as_of, ledger_sha256) makes it reproducible: a correction recorded later
    cannot silently rewrite last month's results, because last month's run never saw it.

APPEND-ONLY, SO CORRECTIONS ARE NEW LINES
    A line is never edited. To change a verdict, append a `retract` naming the old line's `seq`,
    then append the new verdict. `recorded_at` never decreases down the file, so the entries
    visible at any `as_of` are a PREFIX of the file. That gives a useful hashing property: the
    hash of the visible prefix does not change when later lines are appended, so a hash recorded
    in an old run manifest still verifies against today's ledger, unless someone rewrote
    history, which is exactly what it should catch.

THE CLOSED ACTION SET (anything else is a load error)
    is_entity       the key names a real entity (e.g. verified against a datasheet)
    not_an_entity   the key names no entity at all and maps to nothing
    same_as         the key refers to `canonical` (a typo, an alias)
    distinct_from   the key and `other` are different entities; never merge them
    retract         withdraw an earlier line (`retracts` = its seq), with a `reason`

    A verdict targets (key, label, entity_id, sensor_id). The last three are optional and
    narrow the verdict: a key-only verdict covers every record with that key; one with an
    `entity_id` covers one device; one with `entity_id` and `sensor_id` covers one channel of it
    (an openSenseMap box can type one model name on channels that are different parts).
    `sensor_id` needs `entity_id` and does not combine with `label`. That is how a CONFLICT is
    adjudicated, e.g. a device whose platform key says one model while its human-entered name
    says another: a `same_as` scoped to that device's entity_id. When several verdicts match a
    record, the most specific one wins: channel > entity + label > entity > label > key.
    A verdict may carry `evidence_grade` (High, Medium, Low): how strongly the evidence settles it.
    Any line, a retract included, may carry `decided_by`: who made the decision, as free text. It
    changes no resolution and is not copied to silver rows, which reach it through `verdict_seq`.
    The ledger cannot check it, and it is as public as the file: initials or a handle will do.

KEYS ARE VALIDATED BY IDENTITY REGIME
    user_typed       keys must already be natural keys (normalize(k) == k, not empty), because
                     that is the only form the matcher ever produces for typed strings
    platform_keyed   keys are kept verbatim (platform codes such as `sck:2,1`, where "-" or "_"
    curated          may matter); they only have to be non-empty, with no surrounding
                     whitespace and no invisible control or format characters

WHAT IS CHECKED (at every prefix an `as_of` can see, not just the final file)
    one source per file; seq = 1, 2, 3 ...; recorded_at in UTC and never decreasing;
    no unknown fields; for each target, no two live verdicts with overlapping valid time;
    no `same_as` and `distinct_from` on the same pair, at the same scope, at the same valid time.

    ONE STEP. Wherever a's winning verdict for a record at a time is `same_as a -> b`, b's
    winning verdict for that same record and time is nothing or `is_entity b`. So every record
    resolves in one lookup and there are no chains and no cycles. Scope matters: a box fix
    `same_as b -> c` next to a key-level alias `same_as a -> b` needs `same_as a -> c` in that
    box, or a record typed `a` there would resolve in two steps; a fix in one box never blocks
    an alias scoped to another. The records are open-ended, but only finitely many cells can
    behave differently (the boxes, channels and titles the verdicts name, one "any other" value
    on each, and the valid-time intervals between their bounds), so the check is exact.

    Checking every prefix matters: if a ledger is valid only after a later retract, a run whose
    `as_of` falls before that retract would see two contradictory verdicts. So the order a
    correction must follow is enforced: retract first, then re-add. A correction that is only
    valid as a set is recorded with append_batch(): one recorded_at, so no `as_of` sees half.
    Several independent decisions made together go through append_batches(): one write and one
    recorded_at too, but each can be withdrawn later without the others.

WARNINGS (warnings(); never errors)
    A misspelling alias (a key- or title-level `same_as a -> b`) that resolves differently from
    its canonical in some cell, e.g. a genuine part kept by `is_entity` on one channel of a box
    whose other channels carry the misspelling. It can be true, so it is shown, not refused.

ONE WRITER AT A TIME
    Every write (append, append_batch, append_batches) rewrites the file to a temp copy, flushes it and swaps it
    in, so a crash leaves the old ledger or the new one. The file is meant to live in git. Two people appending on two branches both write the next
    `seq` at the end of the file, which git reports as a merge conflict; re-append after merging.

THE CLOCK
    `recorded_at` comes from the local clock unless given. A clock that jumps backwards is
    refused by the never-decreasing rule; a clock that is simply wrong is not detectable here,
    so pass `recorded_at` explicitly when the machine's clock is in doubt.
"""

from __future__ import annotations

import hashlib
import json
import re
import unicodedata
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable, Mapping

from .ingestion.normalize import normalize
from .manifest import atomic_write

__all__ = [
    "ACTIONS",
    "REGIMES",
    "MAPPING_COLUMNS",
    "Entry",
    "Ledger",
    "LedgerError",
    "load",
    "validate",
    "append",
    "export_mapping",
    "append_batch",
    "append_batches",
    "withdrawn_by",
    "warnings",
    "EVIDENCE_GRADES",
]

REGIMES = ("user_typed", "platform_keyed", "curated")
ACTIONS = ("is_entity", "not_an_entity", "same_as", "distinct_from", "retract")

# Actions that say what a target RESOLVES to. At most one live resolution per target at any
# valid time.
_RESOLUTIONS = ("is_entity", "not_an_entity", "same_as")

EVIDENCE_GRADES = ("High", "Medium", "Low")

_COMMON_REQUIRED = ("seq", "recorded_at", "source", "action")
_VERDICT_REQUIRED = ("regime", "key", "evidence")
_VERDICT_OPTIONAL = ("label", "entity_id", "sensor_id", "valid_from", "valid_to", "note",
                     "evidence_grade", "decided_by", "batch")
_FIELDS = {
    "is_entity": (_VERDICT_REQUIRED, _VERDICT_OPTIONAL),
    "not_an_entity": (_VERDICT_REQUIRED, _VERDICT_OPTIONAL),
    "same_as": (_VERDICT_REQUIRED + ("canonical",), _VERDICT_OPTIONAL),
    "distinct_from": (_VERDICT_REQUIRED + ("other",), _VERDICT_OPTIONAL),
    "retract": (("retracts", "reason"), ("decided_by", "note", "batch")),
}
# The order fields are written in, so a ledger written by this module diffs cleanly.
_FIELD_ORDER = (
    "seq", "batch", "recorded_at", "source", "action", "regime", "key", "label", "entity_id",
    "sensor_id", "canonical", "other", "valid_from", "valid_to", "retracts", "reason", "evidence",
    "evidence_grade", "decided_by", "note",
)

# Columns of export_mapping(), in order. `specificity` is 0 (key only), 1 (key + label),
# 2 (key + entity_id), 3 (key + label + entity_id) or 4 (key + entity_id + sensor_id: one
# channel); a consumer joining on (key, label, entity_id, sensor_id, valid time) keeps the highest.
MAPPING_COLUMNS = (
    "source", "regime", "key", "label", "entity_id", "sensor_id", "specificity", "resolution",
    "canonical_key", "valid_from", "valid_to", "seq", "batch", "recorded_at", "evidence",
    "evidence_grade", "decided_by", "as_of", "ledger_sha256",
)

_TS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")
_TS_FMT = "%Y-%m-%dT%H:%M:%SZ"


class LedgerError(ValueError):
    """The ledger (or a proposed entry) breaks the contract. `problems` lists every finding."""

    def __init__(self, problems: list[str]):
        self.problems = list(problems)
        super().__init__("\n".join(self.problems))


# --------------------------------------------------------------------------- #
# Timestamps: one format only, always UTC, so string order is time order.
# --------------------------------------------------------------------------- #
def _parse_ts(value: object, field: str) -> datetime:
    if not isinstance(value, str) or not _TS_RE.match(value):
        raise ValueError(f"{field} must be a UTC timestamp like 2026-12-07T15:04:05Z, got {value!r}")
    try:
        return datetime.strptime(value, _TS_FMT).replace(tzinfo=timezone.utc)
    except ValueError:
        raise ValueError(f"{field} is not a real date/time: {value!r}") from None


def _fmt_ts(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime(_TS_FMT)


def _coerce_utc(value: str | datetime, field: str) -> datetime:
    """A query time must be unambiguous: a UTC string or a timezone-aware datetime."""
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError(f"{field} must be timezone-aware; a naive datetime means 'whatever the "
                             "local clock thinks', which is not reproducible")
        return value.astimezone(timezone.utc)
    return _parse_ts(value, field)


# --------------------------------------------------------------------------- #
# Keys, by regime.
# --------------------------------------------------------------------------- #
def _has_invisible(s: str) -> bool:
    return any(unicodedata.category(ch) in ("Cc", "Cf") for ch in s)


def clean_label(value: object) -> str | None:
    """A typed label (a channel title) in the one form the ledger can name: control characters
    (tab, CR, LF, ...) become spaces, format characters (zero-width space, BOM, ...) are removed,
    outer whitespace is trimmed, and an empty result is no label (None). Used wherever a title is
    read, so an observed title can always be written in a verdict exactly as it was observed."""
    if value is None:
        return None
    s = value if isinstance(value, str) else str(value)
    s = "".join(" " if unicodedata.category(ch) == "Cc" else ch for ch in s
                if unicodedata.category(ch) != "Cf").strip()
    return s or None


def _check_key(value: object, regime: str, field: str) -> str | None:
    """Return a problem description, or None if `value` is a valid key under `regime`."""
    if not isinstance(value, str) or not value:
        return f"{field} must be a non-empty string, got {value!r}"
    if regime == "user_typed":
        if normalize(value) != value:
            return (f"{field} {value!r} is not a natural key (normalize gives "
                    f"{normalize(value)!r}); user_typed keys are stored normalized")
        return None
    if value != value.strip():
        return f"{field} {value!r} has surrounding whitespace"
    if _has_invisible(value):
        return f"{field} {value!r} contains invisible control or format characters"
    return None


def _check_text(value: object, field: str) -> str | None:
    if not isinstance(value, str) or not value.strip():
        return f"{field} must be a non-empty string, got {value!r}"
    if _has_invisible(value.replace("\t", "")):
        return f"{field} contains invisible control or format characters"
    return None


# --------------------------------------------------------------------------- #
# Entries.
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class Entry:
    """One line of the ledger, parsed and checked on its own (not yet against the others)."""

    seq: int
    recorded_at: datetime
    source: str
    action: str
    regime: str | None = None
    key: str | None = None
    label: str | None = None
    entity_id: str | None = None
    sensor_id: str | None = None
    canonical: str | None = None
    other: str | None = None
    valid_from: datetime | None = None
    valid_to: datetime | None = None
    retracts: int | None = None
    reason: str | None = None
    evidence: str | None = None
    note: str | None = None
    evidence_grade: str | None = None
    decided_by: str | None = None
    batch: int | None = None

    @property
    def target(self) -> tuple[str | None, str | None, str | None, str | None]:
        return (self.key, self.label, self.entity_id, self.sensor_id)

    @property
    def specificity(self) -> int:
        """Most specific first: channel (entity_id + sensor_id) 4 > entity_id + label 3 >
        entity_id 2 > label 1 > key alone 0."""
        if self.sensor_id is not None:
            return 4
        return (2 if self.entity_id is not None else 0) + (1 if self.label is not None else 0)

    def matches(self, label: object, entity_id: object, sensor_id: object) -> bool:
        """Does this verdict's scope cover a record with this label, entity and channel?"""
        return ((self.label is None or self.label == label)
                and (self.entity_id is None or self.entity_id == entity_id)
                and (self.sensor_id is None or self.sensor_id == sensor_id))

    def covers(self, at: datetime) -> bool:
        """True if valid time `at` falls in [valid_from, valid_to)."""
        return ((self.valid_from is None or self.valid_from <= at)
                and (self.valid_to is None or at < self.valid_to))

    def to_record(self) -> dict:
        """The JSON object for this entry, in the canonical field order, nulls omitted except
        the two valid-time bounds (an unbounded range is written out, never implied)."""
        out = {}
        for name in _FIELD_ORDER:
            value = getattr(self, name)
            if isinstance(value, datetime):
                value = _fmt_ts(value)
            if value is None and not (name in ("valid_from", "valid_to") and self.action != "retract"):
                continue
            out[name] = value
        return out

    @classmethod
    def from_record(cls, obj: object) -> "Entry":
        """Parse one JSON object. Raises ValueError listing every problem with this line."""
        if not isinstance(obj, dict):
            raise ValueError(f"each line must be a JSON object, got {type(obj).__name__}")
        problems: list[str] = []

        missing = [f for f in _COMMON_REQUIRED if f not in obj]
        if missing:
            raise ValueError(f"missing required field(s): {', '.join(missing)}")

        action = obj["action"]
        if action not in ACTIONS:
            raise ValueError(f"action {action!r} is not one of {', '.join(ACTIONS)}")
        required, optional = _FIELDS[action]
        allowed = set(_COMMON_REQUIRED) | set(required) | set(optional)
        unknown = sorted(set(obj) - allowed)
        if unknown:
            problems.append(f"field(s) not allowed for action {action!r}: {', '.join(unknown)}")
        missing = [f for f in required if obj.get(f) is None]
        if missing:
            problems.append(f"action {action!r} requires: {', '.join(missing)}")

        seq = obj["seq"]
        if not isinstance(seq, int) or isinstance(seq, bool) or seq < 1:
            problems.append(f"seq must be a positive integer, got {seq!r}")
        batch = obj.get("batch")
        if batch is not None and (not isinstance(batch, int) or isinstance(batch, bool) or batch < 1
                                  or (isinstance(seq, int) and batch > seq)):
            problems.append(f"batch must be a positive integer seq no later than this line's, got {batch!r}")
        try:
            recorded_at = _parse_ts(obj["recorded_at"], "recorded_at")
        except ValueError as exc:
            problems.append(str(exc))
            recorded_at = None
        if (p := _check_text(obj["source"], "source")):
            problems.append(p)

        fields: dict = {}
        if action == "retract":
            r = obj.get("retracts")
            if r is not None and (not isinstance(r, int) or isinstance(r, bool) or r < 1):
                problems.append(f"retracts must be a positive integer seq, got {r!r}")
            if obj.get("reason") is not None and (p := _check_text(obj["reason"], "reason")):
                problems.append(p)
            fields.update(retracts=r, reason=obj.get("reason"))
        else:
            regime = obj.get("regime")
            if regime is not None and regime not in REGIMES:
                problems.append(f"regime {regime!r} is not one of {', '.join(REGIMES)}")
                regime = None
            if regime is not None:
                for name in ("key", "canonical", "other"):
                    if obj.get(name) is not None and (p := _check_key(obj[name], regime, name)):
                        problems.append(p)
            for name in ("label", "entity_id", "sensor_id", "evidence"):
                if obj.get(name) is not None and (p := _check_text(obj[name], name)):
                    problems.append(p)
            if obj.get("sensor_id") is not None:
                if obj.get("entity_id") is None:
                    problems.append("sensor_id needs entity_id (a channel is named inside its box)")
                if obj.get("label") is not None:
                    problems.append("sensor_id and label do not combine (a channel verdict covers every title)")
            grade = obj.get("evidence_grade")
            if grade is not None and grade not in EVIDENCE_GRADES:
                problems.append(f"evidence_grade must be one of {', '.join(EVIDENCE_GRADES)}, got {grade!r}")
            bounds = {}
            for name in ("valid_from", "valid_to"):
                raw = obj.get(name)
                if raw is None:
                    bounds[name] = None
                    continue
                try:
                    bounds[name] = _parse_ts(raw, name)
                except ValueError as exc:
                    problems.append(str(exc))
                    bounds[name] = None
            if bounds["valid_from"] and bounds["valid_to"] and not bounds["valid_from"] < bounds["valid_to"]:
                problems.append("valid_from must be earlier than valid_to (the range is [valid_from, valid_to))")
            if action == "same_as" and obj.get("canonical") is not None and obj.get("canonical") == obj.get("key"):
                problems.append("same_as: canonical is the key itself")
            if action == "distinct_from" and obj.get("other") is not None and obj.get("other") == obj.get("key"):
                problems.append("distinct_from: other is the key itself")
            fields.update(
                regime=regime, key=obj.get("key"), label=obj.get("label"),
                entity_id=obj.get("entity_id"), sensor_id=obj.get("sensor_id"),
                canonical=obj.get("canonical"), other=obj.get("other"), evidence=obj.get("evidence"),
                evidence_grade=obj.get("evidence_grade"), **bounds,
            )
        for name in ("note", "decided_by"):
            if obj.get(name) is not None and (p := _check_text(obj[name], name)):
                problems.append(p)

        if problems:
            raise ValueError("; ".join(problems))
        return cls(seq=seq, recorded_at=recorded_at, source=obj["source"], action=action,
                   note=obj.get("note"), decided_by=obj.get("decided_by"), batch=batch, **fields)


def _overlaps(a: Entry, b: Entry) -> bool:
    """Do the valid-time ranges [from, to) of a and b intersect? None = unbounded."""
    a_starts_before_b_ends = b.valid_to is None or a.valid_from is None or a.valid_from < b.valid_to
    b_starts_before_a_ends = a.valid_to is None or b.valid_from is None or b.valid_from < a.valid_to
    return a_starts_before_b_ends and b_starts_before_a_ends


# --------------------------------------------------------------------------- #
# The ledger.
# --------------------------------------------------------------------------- #
def _canonical_line(raw: bytes) -> bytes:
    """A line's bytes for hashing: without its line ending, then exactly one LF.

    Git on Windows may check text files out with CRLF line endings. Hashing the raw file would
    make the same ledger hash differently on two machines, so the hash is defined over this
    canonical form instead. Nothing else about the bytes is changed.
    """
    return raw.rstrip(b"\r\n") + b"\n"


class _State:
    """The live verdicts while replaying the ledger in order. Used to check each new entry
    against everything recorded before it, which is what makes every prefix valid.

    Per-line checks (one live resolution per target and valid time, retract before re-add,
    same-scope distinct_from contradictions) run on every line. The one-step invariant runs at
    each recorded_at boundary (see _invariant_problems), because only those prefixes can be
    visible at an `as_of`: a batch shares one recorded_at and is checked whole."""

    def __init__(self) -> None:
        self.by_seq: dict[int, Entry] = {}
        self.live: dict[int, Entry] = {}
        self.index = _Index()
        self.live_by_key: dict[str, dict[int, Entry]] = {}   # every live verdict, by its key

    def problems_with(self, e: Entry) -> list[str]:
        out: list[str] = []
        if e.action == "retract":
            if e.retracts not in self.by_seq:
                out.append(f"retracts seq {e.retracts}, which does not exist before this line")
            elif self.by_seq[e.retracts].action == "retract":
                out.append(f"retracts seq {e.retracts}, which is itself a retract (re-add the verdict instead)")
            elif e.retracts not in self.live:
                out.append(f"retracts seq {e.retracts}, which is already retracted")
            return out

        # A per-line conflict always shares a key with the new line: the same target, or the
        # other side of a same_as / distinct_from pair.
        near = {k for k in (e.key, e.canonical, e.other) if k is not None}
        for other in [x for k in near for x in self.live_by_key.get(k, {}).values()]:
            if not _overlaps(e, other):
                continue
            where = f"seq {other.seq}, overlapping valid time"
            # Pair verdicts conflict only at the same scope. A device-scoped same_as (a conflict
            # verdict: this one device's key is wrong) does not contradict a key-level
            # distinct_from (the two models differ); both can be true.
            same_scope = e.target[1:] == other.target[1:]
            if e.action in _RESOLUTIONS and other.action in _RESOLUTIONS and e.target == other.target:
                out.append(f"target {_show(e.target)} already has a live {other.action} verdict ({where}); "
                           "retract it first")
            if same_scope and e.action == "distinct_from" and other.action == "distinct_from" and \
                    {e.key, e.other} == {other.key, other.other}:
                out.append(f"pair {e.key!r} / {e.other!r} is already marked distinct ({where})")
            # Contradiction: one says the pair is the same thing, the other says it is not.
            if same_scope and e.action == "same_as" and other.action == "distinct_from" and \
                    {e.key, e.canonical} == {other.key, other.other}:
                out.append(f"{e.key!r} same_as {e.canonical!r} contradicts distinct_from ({where})")
            if same_scope and e.action == "distinct_from" and other.action == "same_as" and \
                    {e.key, e.other} == {other.key, other.canonical}:
                out.append(f"{e.key!r} distinct_from {e.other!r} contradicts same_as ({where})")
        return out

    def apply(self, e: Entry) -> set[tuple[str, str | None]]:
        """Apply one line; return what changed as (key, entity_id), entity_id None for a key- or
        title-level verdict (which can change any box)."""
        self.by_seq[e.seq] = e
        if e.action != "retract":
            self.live[e.seq] = e
            self.live_by_key.setdefault(e.key, {})[e.seq] = e
            self.index.add(e)
            return {(e.key, e.entity_id)}
        gone = _retracted_by(e, self.by_seq, self.live)
        for s in gone:
            x = self.live.pop(s)
            del self.live_by_key[x.key][s]
            self.index.remove(x)
        return {(self.by_seq[s].key, self.by_seq[s].entity_id) for s in gone}


def _retracted_by(r: Entry, by_seq: Mapping[int, Entry], live: Mapping[int, Entry]) -> list[int]:
    """The live lines a retract removes: the line it names, and every other live line of that
    line's batch (a decision recorded as one batch is withdrawn as one)."""
    target = by_seq.get(r.retracts)
    if target is None or r.retracts not in live:
        return []
    if target.batch is None:
        return [r.retracts]
    return [s for s, x in live.items() if x.batch == target.batch]


# --------------------------------------------------------------------------- #
# The one-step invariant (work order K2 + K6; D-089, D-092, D-094, D-098).
#
# Wherever a's winning verdict for a record at a time is `same_as a -> x`, x's winning verdict
# for that same record and time is nothing or `is_entity x`. Then every record resolves in one
# step and no cycle exists.
#
# The records are open-ended, but only finitely many cells can behave differently. For an alias
# key a, take the verdicts on a and on every key a points to: the boxes they name (plus one "any
# other box"), within each box the channels they name (plus "any other channel"), the titles
# they name that can apply in that box (plus "any other title", which also stands for no title),
# and the valid-time intervals cut at every bound. Winning verdicts are constant inside a cell,
# so checking one point per cell checks every record.
# --------------------------------------------------------------------------- #
_ANY = object()                                       # "any other" value on an axis
_DAWN = datetime(1, 1, 1, tzinfo=timezone.utc)       # the start of the first valid-time interval


class _Index:
    """Live resolutions by key, and the aliases pointing at each key."""

    def __init__(self, live: Iterable[Entry] = ()):
        self.by_key: dict[str, list[Entry]] = {}
        self._aliases: dict[str, dict[str, int]] = {}      # canonical -> {alias key: live lines}
        for e in live:
            self.add(e)

    def add(self, e: Entry) -> None:
        if e.action in _RESOLUTIONS:
            self.by_key.setdefault(e.key, []).append(e)
            if e.action == "same_as":
                d = self._aliases.setdefault(e.canonical, {})
                d[e.key] = d.get(e.key, 0) + 1

    def remove(self, e: Entry) -> None:
        if e.action in _RESOLUTIONS:
            self.by_key[e.key].remove(e)
            if e.action == "same_as":
                d = self._aliases[e.canonical]
                d[e.key] -= 1
                if not d[e.key]:
                    del d[e.key]

    def aliases_of(self, key: str) -> set[str]:
        return set(self._aliases.get(key, ()))

    def win(self, key: str, label: object, entity: object, sensor: object, at: datetime) -> Entry | None:
        best = None
        for e in self.by_key.get(key, ()):
            if e.covers(at) and e.matches(label, entity, sensor) and (best is None or e.specificity > best.specificity):
                best = e
        return best

    def group(self, a: str) -> set[str]:
        """Alias key a and every key it points to: the keys whose verdicts shape a's cells."""
        return {a} | {e.canonical for e in self.by_key.get(a, ()) if e.action == "same_as"}

    def cells(self, a: str, boxes: set | None = None):
        """The cells of alias key a's group: (box, channel, title, start of interval). `boxes`
        limits them to those boxes (None: every box the group names, plus "any other")."""
        vs = [e for k in self.group(a) for e in self.by_key.get(k, ())]
        cuts = sorted({_DAWN} | {t for e in vs for t in (e.valid_from, e.valid_to) if t is not None})
        global_titles = {e.label for e in vs if e.label is not None and e.entity_id is None}
        by_box: dict = {}
        for e in vs:
            if e.entity_id is not None:
                chans, titles = by_box.setdefault(e.entity_id, (set(), set()))
                if e.sensor_id is not None:
                    chans.add(e.sensor_id)
                if e.label is not None:
                    titles.add(e.label)
        names = [_ANY] + sorted(by_box)
        for box in (names if boxes is None else [b for b in names if b in boxes]):
            chans, titles = by_box.get(box, (set(), set()))
            for ch in [_ANY] + sorted(chans):
                for title in [_ANY] + sorted(titles | global_titles):
                    for at in cuts:
                        yield box, ch, title, at


def _scope(entity: object, sensor: object, title: object, at: datetime) -> str:
    parts = []
    if entity is not _ANY:
        parts.append(f"entity_id={entity!r}")
    if sensor is not _ANY:
        parts.append(f"sensor_id={sensor!r}")
    if title is not _ANY and sensor is _ANY:
        parts.append(f"label={title!r}")
    where = ", ".join(parts) if parts else "every record"
    return where + (f", from {_fmt_ts(at)}" if at != _DAWN else "")


def _invariant_problems(index: _Index, aliases: Mapping[str, set | None]) -> list[str]:
    """Check each alias key's cells; `aliases` maps it to the boxes to check (None: all)."""
    out: list[str] = []
    seen: set = set()
    for a in sorted(aliases):
        for box, ch, title, at in index.cells(a, aliases[a]):
            w = index.win(a, title, box, ch, at)
            if w is None or w.action != "same_as":
                continue
            x = w.canonical
            wx = index.win(x, title, box, ch, at)
            if wx is None or wx.action == "is_entity":
                continue
            if (w.seq, wx.seq) in seen:
                continue
            seen.add((w.seq, wx.seq))
            scope = _scope(box, ch, title, at)
            if wx.action == "same_as":
                fix = (f"record same_as {a!r} -> {wx.canonical!r} for {scope}" if wx.canonical != a
                       else f"{a!r} and {x!r} point at each other there (a cycle)")
            else:
                fix = f"record {wx.action} {a!r} for {scope}"
            out.append(f"one hop only: {a!r} -> {x!r} (seq {w.seq}) meets {x!r}'s {wx.action} "
                       f"(seq {wx.seq}) for {scope}, so a record there would not resolve in one step; {fix}")
    return out


def _aliases_to_check(index: _Index, touched: set[tuple[str, str | None]]) -> dict[str, set | None]:
    """The alias keys whose groups a change can affect, each with the boxes to re-check: a
    box-scoped change can only change cells in its own box; a key- or title-level change can
    change every box, so the whole group is re-checked (None)."""
    boxes_by_key: dict[str, set | None] = {}
    for key, entity in touched:
        cur = boxes_by_key.get(key, set())
        boxes_by_key[key] = None if (cur is None or entity is None) else cur | {entity}
    candidates = {k for k in boxes_by_key if any(e.action == "same_as" for e in index.by_key.get(k, ()))}
    for k in boxes_by_key:
        candidates |= index.aliases_of(k)
    out: dict[str, set | None] = {}
    for a in candidates:
        acc: set | None = set()
        for k in index.group(a) & set(boxes_by_key):
            b = boxes_by_key[k]
            acc = None if (acc is None or b is None) else acc | b
        if acc is None or acc:
            out[a] = acc
    return out


def _show(target: tuple) -> str:
    key, label, entity_id, sensor_id = target
    parts = [f"key={key!r}"]
    if label is not None:
        parts.append(f"label={label!r}")
    if entity_id is not None:
        parts.append(f"entity_id={entity_id!r}")
    if sensor_id is not None:
        parts.append(f"sensor_id={sensor_id!r}")
    return "(" + ", ".join(parts) + ")"


class Ledger:
    """A validated ledger. Build one with `load(path)` or `Ledger.from_lines(lines)`."""

    def __init__(self, entries: tuple[Entry, ...], lines: tuple[bytes, ...], path: Path | None = None):
        self.entries = entries
        self._lines = lines            # canonical bytes, one per entry
        self.path = path

    # -- construction ------------------------------------------------------- #
    @classmethod
    def from_lines(cls, raw_lines: Iterable[bytes], path: Path | None = None) -> "Ledger":
        """Parse and validate. Raises LedgerError listing every problem found."""
        raw_lines = list(raw_lines)
        problems: list[str] = []
        entries: list[Entry] = []
        canon: list[bytes] = []
        state = _State()
        source: str | None = None
        last_ts: datetime | None = None
        touched: set[str] = set()          # keys changed since the last recorded_at boundary
        boundary_line = 0

        if raw_lines and raw_lines[0].startswith(b"\xef\xbb\xbf"):
            raise LedgerError(["line 1: the file starts with a UTF-8 byte-order mark; save it as "
                               "UTF-8 without BOM (PowerShell 5.1 adds one with -Encoding utf8)"])

        def close_boundary() -> None:
            # Every prefix an as_of can see ends at a recorded_at boundary: check it whole.
            if touched:
                for p in _invariant_problems(state.index, _aliases_to_check(state.index, touched)):
                    problems.append(f"line {boundary_line} (recorded_at {_fmt_ts(last_ts)}): {p}")
                touched.clear()

        for n, raw in enumerate(raw_lines, start=1):
            body = raw.rstrip(b"\r\n")
            if not body.strip():
                problems.append(f"line {n}: blank line (every line must be one JSON object)")
                continue
            try:
                obj = json.loads(body.decode("utf-8"))
                e = Entry.from_record(obj)
            except UnicodeDecodeError:
                problems.append(f"line {n}: not valid UTF-8")
                continue
            except json.JSONDecodeError as exc:
                problems.append(f"line {n}: not valid JSON ({exc.msg})")
                continue
            except ValueError as exc:
                problems.append(f"line {n}: {exc}")
                continue

            if last_ts is not None and e.recorded_at != last_ts:
                close_boundary()
            if e.seq != len(entries) + 1:
                problems.append(f"line {n}: seq is {e.seq}, expected {len(entries) + 1} "
                                "(seq counts lines from 1 with no gaps)")
            if source is None:
                source = e.source
            elif e.source != source:
                problems.append(f"line {n}: source {e.source!r} differs from {source!r}; "
                                "one ledger file per source")
            if last_ts is not None and e.recorded_at < last_ts:
                problems.append(f"line {n}: recorded_at {_fmt_ts(e.recorded_at)} is earlier than the "
                                f"line before ({_fmt_ts(last_ts)}); recorded_at never decreases "
                                "(a clock that went backwards?)")
            if e.batch is not None and e.batch != e.seq:
                prev = entries[-1] if entries else None
                if prev is None or prev.batch != e.batch or prev.recorded_at != e.recorded_at:
                    problems.append(f"line {n}: batch {e.batch} must continue the line before it (a batch "
                                    "is contiguous from the line whose seq is its batch, with one recorded_at)")
            for p in state.problems_with(e):
                problems.append(f"line {n}: {p}")
            touched |= state.apply(e)
            last_ts = max(last_ts, e.recorded_at) if last_ts else e.recorded_at
            boundary_line = n
            entries.append(e)
            canon.append(_canonical_line(raw))
        close_boundary()

        if problems:
            raise LedgerError(problems)
        return cls(tuple(entries), tuple(canon), path)

    # -- transaction time --------------------------------------------------- #
    def _prefix_len(self, as_of: str | datetime | None) -> int:
        if as_of is None:
            return len(self.entries)
        cutoff = _coerce_utc(as_of, "as_of")
        n = 0
        for e in self.entries:     # recorded_at never decreases, so this is a prefix
            if e.recorded_at > cutoff:
                break
            n += 1
        return n

    def sha256(self, as_of: str | datetime | None = None) -> str:
        """SHA-256 of the canonical bytes visible at `as_of` (the whole ledger if None).

        Because what is visible at `as_of` is a prefix of the file, this value is unchanged by
        anything appended later. Record it in a run manifest next to `as_of`.
        """
        h = hashlib.sha256()
        for line in self._lines[: self._prefix_len(as_of)]:
            h.update(line)
        return h.hexdigest()

    def view(self, *, as_of: str | datetime | None) -> list[Entry]:
        """The verdicts in force as recorded by `as_of` (None: the whole ledger): retracts
        applied (a retract withdraws every live line of the named line's batch), retracts removed."""
        by_seq: dict[int, Entry] = {}
        live: dict[int, Entry] = {}
        for e in self.entries[: self._prefix_len(as_of)]:
            by_seq[e.seq] = e
            if e.action == "retract":
                for s in _retracted_by(e, by_seq, live):
                    live.pop(s, None)
            else:
                live[e.seq] = e
        return list(live.values())

    # -- valid time --------------------------------------------------------- #
    def resolve(self, key: str, *, valid_at: str | datetime, as_of: str | datetime,
                label: str | None = None, entity_id: str | None = None,
                sensor_id: str | None = None) -> Entry | None:
        """The verdict that applies to a record with this key (and label / entity_id /
        sensor_id) at valid time `valid_at`, as recorded by `as_of`. The most specific match
        wins. None means the ledger has no verdict: the record stays unresolved, which is not the
        same as distinct. One lookup, no chains: the invariant guarantees one step suffices.
        """
        at = _coerce_utc(valid_at, "valid_at")
        return _Index(self.view(as_of=as_of)).win(key, label, entity_id, sensor_id, at)

    def __len__(self) -> int:
        return len(self.entries)


def warnings(ledger: "Ledger | str | Path", *, as_of: str | datetime | None = None) -> list[str]:
    """Divergences that are allowed but worth a look; never errors (validate() ignores them).

    Looks only at live key- and title-level `same_as a -> b` verdicts (no entity_id: the
    misspelling aliases) and reports each cell that verdict's scope and valid time cover where a
    resolves differently from b. A key with no winning verdict, or with `is_entity`, resolves to
    itself. Box- and channel-scoped `same_as` verdicts are hardware fixes, not aliases, and never
    trigger it. Such a divergence can be true (a genuine part in a box whose other channels carry
    a misspelling of it), so it is shown, not refused.
    """
    if not isinstance(ledger, Ledger):
        ledger = load(ledger)
    index = _Index(ledger.view(as_of=as_of))

    def final(key, title, box, ch, at):
        w = index.win(key, title, box, ch, at)
        if w is None or w.action == "is_entity":
            return key
        return w.canonical if w.action == "same_as" else None

    out: list[str] = []
    for keyed in sorted({e.key for es in index.by_key.values() for e in es
                         if e.action == "same_as" and e.entity_id is None}):
        aliases = [e for e in index.by_key[keyed] if e.action == "same_as" and e.entity_id is None]
        for box, ch, title, at in index.cells(keyed):
            for v in aliases:
                if not (v.covers(at) and v.matches(title, box, ch)):
                    continue
                fa, fb = final(keyed, title, box, ch, at), final(v.canonical, title, box, ch, at)
                if fa != fb:
                    out.append(f"{keyed!r} is an alias of {v.canonical!r} (seq {v.seq}), but for "
                               f"{_scope(box, ch, title, at)} it resolves to {fa!r} and {v.canonical!r} "
                               f"resolves to {fb!r}")
    return out


# --------------------------------------------------------------------------- #
# File-level API.
# --------------------------------------------------------------------------- #
def _read_lines(path: Path) -> list[bytes]:
    data = path.read_bytes()
    if not data:
        return []
    return data.splitlines(keepends=True)


def load(path: str | Path) -> Ledger:
    """Read and validate a ledger file. Raises LedgerError listing every problem."""
    path = Path(path)
    return Ledger.from_lines(_read_lines(path), path)


def validate(path: str | Path) -> list[str]:
    """Every problem with the ledger at `path`; an empty list means it is valid."""
    try:
        load(path)
    except LedgerError as exc:
        return exc.problems
    except OSError as exc:
        return [f"cannot read {path}: {exc}"]
    return []


def _serialize(record: Mapping) -> bytes:
    return (json.dumps(record, ensure_ascii=False, separators=(", ", ": ")) + "\n").encode("utf-8")


def _write(path: Path, records: list[Mapping], recorded_at, *, sizes: list[int] | None) -> list[Entry]:
    """Append `records` as one all-or-nothing write. `sizes`: how many lines each batch takes, in
    order (None: no batch stamp). The ledger as it WOULD be (with exactly the
    bytes about to be written) is validated first; then the whole file is written to a temp file,
    flushed to disk and swapped in, so a crash leaves the old ledger or the new one, never part
    of a batch. Finally the file is read back and compared with what was meant."""
    for record in records:
        for name in ("seq", "recorded_at", "batch"):
            if name in record:
                raise ValueError(f"{name} is assigned by the ledger writer; leave it out of the record")
    raw_lines = _read_lines(path) if path.exists() else []
    existing = Ledger.from_lines(raw_lines, path)   # refuse to append to an invalid ledger

    if recorded_at is None:
        ts = datetime.now(timezone.utc).replace(microsecond=0)
    else:
        ts = _coerce_utc(recorded_at, "recorded_at")
    first = len(existing) + 1
    stamps = []                                          # each line's batch: the seq of its batch's first line
    for size in sizes or []:
        stamps += [first + len(stamps)] * size
    entries, new_lines = [], []
    for i, record in enumerate(records):
        obj = {"seq": first + i, "recorded_at": _fmt_ts(ts), **record}
        if sizes is not None:
            obj["batch"] = stamps[i]
        try:
            entry = Entry.from_record(obj)
        except ValueError as exc:
            raise LedgerError([f"new entry {i + 1}: {exc}"]) from None
        entries.append(entry)
        new_lines.append(_serialize(entry.to_record()))

    old = b"".join(raw_lines)
    if old and not old.endswith(b"\n"):
        old += b"\n"
    Ledger.from_lines([*_split(old), *new_lines], path)

    atomic_write(path, old + b"".join(new_lines))
    reread = load(path)
    if len(reread) != entries[-1].seq or reread.entries[-len(entries):] != tuple(entries):
        raise LedgerError([f"read-back check failed: the last lines of {path} are not the entries "
                           "that were written"])
    return entries


def _split(data: bytes) -> list[bytes]:
    return data.splitlines(keepends=True) if data else []


def append(path: str | Path, record: Mapping, *, recorded_at: str | datetime | None = None) -> Entry:
    """Append one verdict to the ledger at `path` (created if missing) and return it.

    `record` holds the verdict fields (action, regime, key, ...). `seq` is assigned here and
    `recorded_at` defaults to now (UTC, whole seconds). The new line is checked against the
    whole existing ledger BEFORE anything is written, so an invalid verdict never lands. The
    write is atomic (see _write); a single line carries no `batch`.
    """
    return _write(Path(path), [record], recorded_at, sizes=None)[0]


def append_batch(path: str | Path, records: Iterable[Mapping], *,
                 recorded_at: str | datetime | None = None) -> list[Entry]:
    """Append several lines as ONE decision: all or nothing, one recorded_at, each line stamped
    `batch` = the seq of the batch's first line (even a one-line batch). The ledger is checked
    with the whole batch in place, so a correction that is only valid as a set (a retract, a
    bounded re-add and a new verdict; or a fix and its alias lines) can be recorded, and no
    as_of ever sees half of it. Retracting any line of the batch later retracts all of it."""
    records = list(records)
    if not records:
        raise ValueError("append_batch needs at least one record")
    return _write(Path(path), records, recorded_at, sizes=[len(records)])


def append_batches(path: str | Path, batches: Iterable[Iterable[Mapping]], *,
                   recorded_at: str | datetime | None = None) -> list[list[Entry]]:
    """Append several batches in ONE write: all of them or none, one recorded_at, but each with its
    own `batch` stamp, so one can be retracted later and the others stay. For decisions made
    together that do not depend on each other, e.g. confirming a part on each of 20 channels."""
    groups = [list(b) for b in batches]
    if not groups or not all(groups):
        raise ValueError("append_batches needs at least one batch, and at least one record in each")
    flat = iter(_write(Path(path), [r for g in groups for r in g], recorded_at, sizes=[len(g) for g in groups]))
    return [[next(flat) for _ in g] for g in groups]


def withdrawn_by(ledger: Ledger | str | Path, seq: int) -> list[Entry]:
    """The live lines that retracting line `seq` would withdraw: that line and every other live line
    of its batch. Empty when `seq` is not a live line."""
    ledger = ledger if isinstance(ledger, Ledger) else load(ledger)
    live = {e.seq: e for e in ledger.view(as_of=None)}
    if seq not in live:
        return []
    batch = live[seq].batch
    return [e for s, e in sorted(live.items()) if s == seq or (batch is not None and e.batch == batch)]


def export_mapping(ledger: Ledger | str | Path, *, as_of: str | datetime) -> list[dict]:
    """The ledger's resolutions as a plain table: one dict per live verdict, keys MAPPING_COLUMNS.

    Each row maps a target (key, and optionally label / entity_id / sensor_id) to
    `canonical_key` over the valid-time range [valid_from, valid_to): the key itself for
    `is_entity`, the canonical for `same_as`, and None for `not_an_entity`. `distinct_from`
    verdicts are pair constraints, not mappings, so they are not rows here.

    To apply it in SQL, join a record on key, on label, entity_id and sensor_id where the row
    sets them, and on its own timestamp falling in the valid range; keep the row with the highest
    `specificity`. Every row carries `as_of` and `ledger_sha256` (the hash of the prefix that
    was visible), so a result can be traced to exactly the verdicts that produced it.
    """
    if not isinstance(ledger, Ledger):
        ledger = load(ledger)
    cutoff = _fmt_ts(_coerce_utc(as_of, "as_of"))
    digest = ledger.sha256(as_of)
    rows = []
    for e in ledger.view(as_of=as_of):
        if e.action not in _RESOLUTIONS:
            continue
        canonical = {"is_entity": e.key, "same_as": e.canonical, "not_an_entity": None}[e.action]
        rows.append({
            "source": e.source, "regime": e.regime, "key": e.key, "label": e.label,
            "entity_id": e.entity_id, "sensor_id": e.sensor_id, "specificity": e.specificity,
            "resolution": e.action, "canonical_key": canonical,
            "valid_from": _fmt_ts(e.valid_from) if e.valid_from else None,
            "valid_to": _fmt_ts(e.valid_to) if e.valid_to else None,
            "seq": e.seq, "batch": e.batch, "recorded_at": _fmt_ts(e.recorded_at),
            "evidence": e.evidence, "evidence_grade": e.evidence_grade, "decided_by": e.decided_by,
            "as_of": cutoff, "ledger_sha256": digest,
        })
    return rows
