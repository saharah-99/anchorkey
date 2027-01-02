# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
Recording the owner's decisions from the review queue page (D-106, D-107). Standard library only.

    result = record(decisions_doc, ledger_path, rules, recorded_at=..., dry_run=False)

The page downloads a `decisions.json` (format anchorkey-decisions/1):
    items          per item: its ledger lines, CORRECTION or CHANGE, justification, evidence date
    rules_changes  unit spellings: this typed unit means a unit the part has (a rules change)
    deferred       items the owner chose not to decide now, with a reason

Each item is written whole or not at all, with one recorded_at (labels.append_batches). Lines that each
concern one channel get one batch per channel, so a channel can be corrected later without withdrawing
the others (retracting a line withdraws its batch); any other item is one batch.
An item the ledger refuses (for example a fix whose alias line is missing) is reported with the
ledger's own message and nothing is written for it; the other items are still recorded. Rules
changes are never written: the exact rules-file edit is returned for the owner to review and
apply, because a rules change rebuilds silver in full. Deferred items record nothing.

The justification, CORRECTION or CHANGE and the evidence access date go into each line's `note`
(when the line has none), so the ledger keeps why a verdict was recorded, not only what it says. An
item's `decided_by`, when given, goes into each of its lines the same way.
"""

from __future__ import annotations

import datetime as dt
import json
import shutil
import tempfile
from pathlib import Path

from .. import labels
from ..rules import Rules

__all__ = ["DECISIONS_FORMAT", "record", "rules_edits"]

DECISIONS_FORMAT = "anchorkey-decisions/1"
_LINE_FIELDS = {"source", "action", "regime", "key", "label", "entity_id", "sensor_id", "canonical", "other",
                "valid_from", "valid_to", "evidence", "evidence_grade", "decided_by", "note"}


def load(path_or_doc) -> dict:
    doc = path_or_doc if isinstance(path_or_doc, dict) else json.loads(Path(path_or_doc).read_text(encoding="utf-8"))
    if doc.get("format") != DECISIONS_FORMAT:
        raise ValueError(f"not a decisions file: format must be {DECISIONS_FORMAT!r}, got {doc.get('format')!r}")
    return doc


def _note(item: dict) -> str | None:
    parts = [item.get("correction_or_change") or None, (item.get("justification") or "").strip() or None,
             f"evidence accessed {item['evidence_accessed']}" if item.get("evidence_accessed") else None]
    text = "; ".join(p for p in parts if p)
    return text or None


def _lines(item: dict) -> list[dict]:
    out = []
    for raw in item.get("lines", []):
        unknown = set(raw) - _LINE_FIELDS
        if unknown:
            raise ValueError(f"line has fields a ledger line cannot have: {', '.join(sorted(unknown))}")
        line = dict(raw)
        if not line.get("note") and (n := _note(item)):
            line["note"] = n
        if not line.get("decided_by") and (who := (item.get("decided_by") or "").strip()):
            line["decided_by"] = who
        out.append(line)
    return out


def _batches(lines: list[dict]) -> list[list[dict]]:
    """The item's lines, split into what must stand or fall together. When every line names a channel,
    each channel is a decision of its own: one batch per channel, in order of first appearance (a
    swap's two lines are about one channel and stay together). A line with a wider scope may need the
    others (an alias and the fixes it implies), so then the item is one batch."""
    if not lines or not all(l.get("entity_id") and l.get("sensor_id") for l in lines):
        return [lines]
    groups: dict[tuple, list[dict]] = {}
    for line in lines:
        groups.setdefault((line["entity_id"], line["sensor_id"]), []).append(line)
    return list(groups.values())


def rules_edits(rules: Rules, changes: list[dict]) -> list[str]:
    """The exact rules-file edit for each unit spelling: which [[noise_filter.bound]] entries' unit
    lists gain the typed spelling. Nothing is written."""
    out = []
    for c in changes:
        part, spelling, means = c["part"], c["spelling"], c["means"]
        hits = [b for b in rules.noise_bounds
                if part in b.match.get("sensor_model", ()) and means in b.match.get("unit", ())]
        if not hits:
            out.append(f"{part}: no [[noise_filter.bound]] lists unit {means!r}; nothing reads unit spellings for "
                       f"{part} yet, so {spelling!r} needs no edit until a bound for it is added")
            continue
        for b in hits:
            units = sorted(b.match["unit"] | {spelling})
            out.append(f"{part}: in the [[noise_filter.bound]] whose match is sensor_model = {part!r}, "
                       f"unit = {sorted(b.match['unit'])!r}, set unit = {units!r} "
                       f"(adds {spelling!r} as a spelling of {means!r}; evidence {c.get('evidence')})")
    return out


def record(decisions, ledger: str | Path, rules: Rules, *, recorded_at: str | dt.datetime,
           dry_run: bool = False) -> dict:
    """Write each decided item, all of its lines or none (batches: see _batches). Returns what was recorded, refused, deferred and the rules
    edits to make. With dry_run, everything is checked against a copy and the ledger is not touched."""
    doc = load(decisions)
    ledger = Path(ledger)
    if doc.get("source") != rules.source_id:
        raise ValueError(f"decisions are for source {doc.get('source')!r}, the rules for {rules.source_id!r}")
    target = ledger
    tmpdir = None
    if dry_run:
        tmpdir = tempfile.mkdtemp(prefix="anchorkey-dry-run-")
        target = Path(tmpdir) / ledger.name
        if ledger.exists():
            shutil.copyfile(ledger, target)
    try:
        if target.exists() and len(labels.load(target)):
            last = labels.load(target).entries[-1].recorded_at
            when = labels._coerce_utc(recorded_at, "recorded_at")
            if when < last:
                raise ValueError(f"recorded_at {labels._fmt_ts(when)} is before the ledger's last line "
                                 f"({labels._fmt_ts(last)}): the clock is wrong or the ledger is from the future")
        recorded, refused = [], []
        for item in doc.get("items", []):
            what = {"item": item.get("item"), "kind": item.get("kind"), "keys": item.get("keys")}
            try:
                written = labels.append_batches(target, _batches(_lines(item)), recorded_at=recorded_at)
            except (labels.LedgerError, ValueError) as exc:
                refused.append({**what, "problems": getattr(exc, "problems", [str(exc)])})
                continue
            recorded.append({**what, "seqs": [e.seq for g in written for e in g], "batches": [g[0].batch for g in written]})
        return {"dry_run": dry_run, "recorded": recorded, "refused": refused,
                "deferred": [{k: d.get(k) for k in ("item", "kind", "keys", "unit", "reason", "deferred_on")}
                             for d in doc.get("deferred", [])],
                "rules_edits": rules_edits(rules, doc.get("rules_changes", []))}
    finally:
        if tmpdir:
            shutil.rmtree(tmpdir, ignore_errors=True)
