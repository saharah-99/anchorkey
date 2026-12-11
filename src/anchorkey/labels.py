# anchorkey: research/educational reference implementation for a technical paper series.
# Provided as-is under Apache-2.0 (no warranty); a personal learning project, not a commercial product.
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

    A verdict targets (key, label, entity_id). `label` and `entity_id` are optional and narrow
    the verdict: a key-only verdict covers every record with that key; one with an `entity_id`
    covers one device. That is how a CONFLICT is adjudicated, e.g. a device whose platform key
    says one model while its human-entered name says another: a `same_as` scoped to that
    device's entity_id. When several verdicts match a record, the most specific one wins.

KEYS ARE VALIDATED BY IDENTITY REGIME
    user_typed       keys must already be natural keys (normalize(k) == k, not empty), because
                     that is the only form the matcher ever produces for typed strings
    platform_keyed   keys are kept verbatim (platform codes such as `sck:2,1`, where "-" or "_"
    curated          may matter); they only have to be non-empty, with no surrounding
                     whitespace and no invisible control or format characters

WHAT IS CHECKED (at every prefix, not just the final file)
    one source per file; seq = 1, 2, 3 ...; recorded_at in UTC and never decreasing;
    no unknown fields; for each target, no two live verdicts with overlapping valid time;
    1-hop acyclicity (a canonical key is never itself an alias, so there are no chains and no
    cycles); no `same_as` and `distinct_from` on the same pair, at the same scope, at the same
    valid time.

    Checking every prefix matters: if a ledger is valid only after a later retract, a run whose
    `as_of` falls before that retract would see two contradictory verdicts. So the order a
    correction must follow is enforced: retract first, then re-add.

ONE WRITER AT A TIME
    The file is meant to live in git. Two people appending on two branches both write the next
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
]

REGIMES = ("user_typed", "platform_keyed", "curated")
ACTIONS = ("is_entity", "not_an_entity", "same_as", "distinct_from", "retract")

# Actions that say what a target RESOLVES to. At most one live resolution per target at any
# valid time.
_RESOLUTIONS = ("is_entity", "not_an_entity", "same_as")

_COMMON_REQUIRED = ("seq", "recorded_at", "source", "action")
_VERDICT_REQUIRED = ("regime", "key", "evidence")
_VERDICT_OPTIONAL = ("label", "entity_id", "valid_from", "valid_to", "note")
_FIELDS = {
    "is_entity": (_VERDICT_REQUIRED, _VERDICT_OPTIONAL),
    "not_an_entity": (_VERDICT_REQUIRED, _VERDICT_OPTIONAL),
    "same_as": (_VERDICT_REQUIRED + ("canonical",), _VERDICT_OPTIONAL),
    "distinct_from": (_VERDICT_REQUIRED + ("other",), _VERDICT_OPTIONAL),
    "retract": (("retracts", "reason"), ("note",)),
}
# The order fields are written in, so a ledger written by this module diffs cleanly.
_FIELD_ORDER = (
    "seq", "recorded_at", "source", "action", "regime", "key", "label", "entity_id",
    "canonical", "other", "valid_from", "valid_to", "retracts", "reason", "evidence", "note",
)

# Columns of export_mapping(), in order. `specificity` is 0 (key only) to 3 (key + label +
# entity_id); a consumer joining on (key, label, entity_id, valid time) keeps the highest.
MAPPING_COLUMNS = (
    "source", "regime", "key", "label", "entity_id", "specificity", "resolution",
    "canonical_key", "valid_from", "valid_to", "seq", "recorded_at", "evidence",
    "as_of", "ledger_sha256",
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
    canonical: str | None = None
    other: str | None = None
    valid_from: datetime | None = None
    valid_to: datetime | None = None
    retracts: int | None = None
    reason: str | None = None
    evidence: str | None = None
    note: str | None = None

    @property
    def target(self) -> tuple[str | None, str | None, str | None]:
        return (self.key, self.label, self.entity_id)

    @property
    def specificity(self) -> int:
        return (2 if self.entity_id is not None else 0) + (1 if self.label is not None else 0)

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
            for name in ("label", "entity_id", "evidence"):
                if obj.get(name) is not None and (p := _check_text(obj[name], name)):
                    problems.append(p)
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
                entity_id=obj.get("entity_id"), canonical=obj.get("canonical"),
                other=obj.get("other"), evidence=obj.get("evidence"), **bounds,
            )
        if obj.get("note") is not None and (p := _check_text(obj["note"], "note")):
            problems.append(p)

        if problems:
            raise ValueError("; ".join(problems))
        return cls(seq=seq, recorded_at=recorded_at, source=obj["source"], action=action,
                   note=obj.get("note"), **fields)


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
    against everything recorded before it, which is what makes every prefix valid."""

    def __init__(self) -> None:
        self.by_seq: dict[int, Entry] = {}
        self.live: dict[int, Entry] = {}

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

        for other in self.live.values():
            if other.action == "retract" or not _overlaps(e, other):
                continue
            where = f"seq {other.seq}, overlapping valid time"
            # Pair verdicts conflict only at the same scope. A device-scoped same_as (a conflict
            # verdict: this one device's key is wrong) does not contradict a key-level
            # distinct_from (the two models differ); both can be true.
            same_scope = (e.label, e.entity_id) == (other.label, other.entity_id)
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
            # 1-hop acyclicity: a canonical is never an alias, and an alias is never a canonical.
            if e.action == "same_as" and other.action == "same_as":
                if other.key == e.canonical:
                    out.append(f"canonical {e.canonical!r} is itself an alias of {other.canonical!r} "
                               f"({where}); point at {other.canonical!r} directly (one hop only)")
                if other.canonical == e.key:
                    out.append(f"{e.key!r} is already the canonical of {other.key!r} ({where}); "
                               "an alias cannot also be a canonical (one hop only)")
            if e.action == "same_as" and other.action == "not_an_entity" and other.key == e.canonical:
                out.append(f"canonical {e.canonical!r} is marked not_an_entity ({where})")
            if e.action == "not_an_entity" and other.action == "same_as" and other.canonical == e.key:
                out.append(f"{e.key!r} is the canonical of {other.key!r} ({where}); it cannot be not_an_entity")
        return out

    def apply(self, e: Entry) -> None:
        self.by_seq[e.seq] = e
        if e.action == "retract":
            self.live.pop(e.retracts, None)
        else:
            self.live[e.seq] = e


def _show(target: tuple) -> str:
    key, label, entity_id = target
    parts = [f"key={key!r}"]
    if label is not None:
        parts.append(f"label={label!r}")
    if entity_id is not None:
        parts.append(f"entity_id={entity_id!r}")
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

        if raw_lines and raw_lines[0].startswith(b"\xef\xbb\xbf"):
            raise LedgerError(["line 1: the file starts with a UTF-8 byte-order mark; save it as "
                               "UTF-8 without BOM (PowerShell 5.1 adds one with -Encoding utf8)"])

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
            for p in state.problems_with(e):
                problems.append(f"line {n}: {p}")
            state.apply(e)
            last_ts = max(last_ts, e.recorded_at) if last_ts else e.recorded_at
            entries.append(e)
            canon.append(_canonical_line(raw))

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

    def view(self, *, as_of: str | datetime) -> list[Entry]:
        """The verdicts in force as recorded by `as_of`: retracts applied, retracts removed."""
        live: dict[int, Entry] = {}
        for e in self.entries[: self._prefix_len(as_of)]:
            if e.action == "retract":
                live.pop(e.retracts, None)
            else:
                live[e.seq] = e
        return list(live.values())

    # -- valid time --------------------------------------------------------- #
    def resolve(self, key: str, *, valid_at: str | datetime, as_of: str | datetime,
                label: str | None = None, entity_id: str | None = None) -> Entry | None:
        """The verdict that applies to a record with this key (and label / entity_id) at valid
        time `valid_at`, as recorded by `as_of`. The most specific match wins. None means the
        ledger has no verdict: the record stays unresolved, which is not the same as distinct.
        """
        at = _coerce_utc(valid_at, "valid_at")
        best: Entry | None = None
        for e in self.view(as_of=as_of):
            if e.action not in _RESOLUTIONS or e.key != key or not e.covers(at):
                continue
            if e.label is not None and e.label != label:
                continue
            if e.entity_id is not None and e.entity_id != entity_id:
                continue
            if best is None or e.specificity > best.specificity:
                best = e
        return best

    def __len__(self) -> int:
        return len(self.entries)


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


def append(path: str | Path, record: Mapping, *, recorded_at: str | datetime | None = None) -> Entry:
    """Append one verdict to the ledger at `path` (created if missing) and return it.

    `record` holds the verdict fields (action, regime, key, ...). `seq` is assigned here and
    `recorded_at` defaults to now (UTC, whole seconds). The new line is checked against the
    whole existing ledger BEFORE anything is written, so an invalid verdict never lands. After
    writing, the file is read back and the last entry compared to what was meant to be written.
    """
    path = Path(path)
    if "seq" in record or "recorded_at" in record:
        raise ValueError("seq and recorded_at are assigned by append(); leave them out of the record")

    raw_lines = _read_lines(path) if path.exists() else []
    existing = Ledger.from_lines(raw_lines, path)   # refuse to append to an invalid ledger

    if recorded_at is None:
        ts = datetime.now(timezone.utc).replace(microsecond=0)
    else:
        ts = _coerce_utc(recorded_at, "recorded_at")
    obj = {"seq": len(existing) + 1, "recorded_at": _fmt_ts(ts), **record}
    try:
        entry = Entry.from_record(obj)
    except ValueError as exc:
        raise LedgerError([f"new entry: {exc}"]) from None
    line = _serialize(entry.to_record())

    # Validate the ledger as it WOULD be, with exactly the bytes about to be written.
    Ledger.from_lines([*raw_lines, line], path)

    Path(path).parent.mkdir(parents=True, exist_ok=True)     # a new ledger may need its folder
    with open(path, "ab") as fh:
        if raw_lines and not raw_lines[-1].endswith(b"\n"):
            fh.write(b"\n")
        fh.write(line)

    reread = load(path)
    if len(reread) != entry.seq or reread.entries[-1] != entry:
        raise LedgerError([f"read-back check failed: the last line of {path} is not the entry "
                           "that was written"])
    return entry


def export_mapping(ledger: Ledger | str | Path, *, as_of: str | datetime) -> list[dict]:
    """The ledger's resolutions as a plain table: one dict per live verdict, keys MAPPING_COLUMNS.

    Each row maps a target (key, and optionally label / entity_id) to `canonical_key` over the
    valid-time range [valid_from, valid_to): the key itself for `is_entity`, the canonical for
    `same_as`, and None for `not_an_entity`. `distinct_from` verdicts are pair constraints, not
    mappings, so they are not rows here.

    To apply it in SQL, join a record on key, on label and entity_id where the row sets them,
    and on its own timestamp falling in the valid range; keep the row with the highest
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
            "entity_id": e.entity_id, "specificity": e.specificity, "resolution": e.action,
            "canonical_key": canonical,
            "valid_from": _fmt_ts(e.valid_from) if e.valid_from else None,
            "valid_to": _fmt_ts(e.valid_to) if e.valid_to else None,
            "seq": e.seq, "recorded_at": _fmt_ts(e.recorded_at), "evidence": e.evidence,
            "as_of": cutoff, "ledger_sha256": digest,
        })
    return rows
