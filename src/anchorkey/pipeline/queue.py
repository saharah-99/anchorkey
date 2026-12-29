# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
The review queue for a local store: one item per identity question, never one per row.

    doc = build_queue(rules, root, ledger=None, as_of=None)

An item is a question only a person can settle, with the evidence a person needs to settle it.
The queue proposes nothing it cannot prove: the verdict, its scope, CORRECTION or CHANGE, the
evidence and its grade are left empty for whoever verifies the item at the primary source; only
the owner records a verdict (anchorkey.labels).

ITEM KINDS (in this order when rows affected tie)
    candidate_pair    two observed keys within edit distance 2 (both at least 4 characters) the
                      ledger has not decided at every time they were observed
    no_verdict        a key with channels the ledger leaves unresolved at some observed time
    unit_mismatch     a model typed with a unit its rules do not list for it (one item per
                      model and unit, however many channels); not asked of a channel the ledger
                      says is another part or none
    value_range       a channel whose 5th-95th percentile lies outside the part's measurement
                      range for that unit (range_min / range_max on the rules' bound entry)
    identity_change   a channel whose typed model, unit or title changed (identity timeline)
    missing_key       listed apart: a channel whose typed model has no natural key; the ledger
                      cannot name it

DECIDED OVER THE OBSERVED SPAN
    A verdict can be bounded in valid time, so asking the ledger at one time can hide readings
    it leaves open. A question counts as decided only if it is decided at the start and end of
    what was observed and at every verdict boundary inside it: a verdict changes only there.

THE CHANNEL GUARD (pass / mismatch / unknown)
    Before anyone proposes a box-wide fix, every channel carrying the key in that box is checked
    against the units the part can produce (the rules' noise-bound match lists). A model with no
    unit list answers unknown, and unknown is never a pass. A box-wide scope is suggested only
    when every channel passes; otherwise each channel is its own fix. Two channels of one model
    with the same unit and the same title in one box get the note "possible second unit". (A part
    can have several channels in one unit, SDS011's PM10 and PM2.5, and the rules do not say how
    many, so a repeated unit alone proves nothing; a repeated unit and title does.)
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import math
import os
import re
from pathlib import Path

from ..candidates import CandidateIndex, split_decided
from ..labels import Ledger, load as load_ledger, warnings as ledger_warnings
from ..manifest import parse_jsonl
from ..rules import Rules
from . import store

__all__ = ["build_queue", "KINDS", "PROPOSALS_FORMAT"]

KINDS = ("candidate_pair", "no_verdict", "unit_mismatch", "value_range", "identity_change")
MODEL, UNIT = "sensor_model", "unit"
UTC = dt.timezone.utc


def _t(s: str) -> dt.datetime:
    return dt.datetime.fromisoformat(s.replace("Z", "+00:00"))


def _fmt(t: dt.datetime) -> str:
    return t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


# --------------------------------------------------------------------------- #
# What the store holds, per channel.
# --------------------------------------------------------------------------- #
def _identities(root: Path) -> dict[tuple, list[dict]]:
    """Each channel's identities, oldest first: from the identity timeline, or, for a store
    written before it existed, from the bronze identity rows (one identity per channel)."""
    timeline = store.read_log(root / store.TIMELINE)
    out: dict[tuple, list[dict]] = {}
    if timeline:
        for l in timeline:
            out.setdefault((l["source"], l["entity_id"], l["sensor_id"]), []).append(
                {"observed": l["observed"], "labels": l["labels"], "natural_keys": l["natural_keys"],
                 "seen_at": l.get("seen_at"), "prev_confirmed_at": l.get("prev_confirmed_at")})
        return out
    per: dict[tuple, dict] = {}
    for f in sorted((root / "identity").rglob("*.jsonl")) if (root / "identity").is_dir() else []:
        for r in parse_jsonl(f.read_bytes()):
            if r.get("sensor_id") is None:
                continue
            d = per.setdefault((r["source"], r["entity_id"], r["sensor_id"]),
                               {"observed": {}, "labels": {}, "natural_keys": {}, "seen_at": None,
                                "prev_confirmed_at": None})
            d["observed"][r["field"]] = r.get("raw")
            d["natural_keys"][r["field"]] = r.get("key")
            if r.get("label") is not None:
                d["labels"][r["field"]] = r["label"]
    return {k: [v] for k, v in per.items()}


def _number(v) -> float | None:
    if isinstance(v, bool):
        return None
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    return x if math.isfinite(x) else None


def _readings(root: Path, source: str, entity: str, sensor: str) -> dict:
    """rows, first and last observed_at, and the numeric values of one channel."""
    folder = root / "readings" / source / entity / sensor
    rows, first, last, values = 0, None, None, []
    for f in sorted(folder.glob("*.jsonl")) if folder.is_dir() else []:
        for r in parse_jsonl(f.read_bytes()):
            rows += 1
            at = r["observed_at"]
            first = at if first is None or at < first else first
            last = at if last is None or at > last else last
            if (x := _number(r.get("value"))) is not None:
                values.append(x)
    return {"rows": rows, "first": first, "last": last, "values": values}


def _percentile(sorted_values: list[float], p: float) -> float:
    """Nearest-rank percentile of an already sorted list."""
    k = max(1, math.ceil(p / 100 * len(sorted_values)))
    return sorted_values[k - 1]


# --------------------------------------------------------------------------- #
# What the rules say a part can do.
# --------------------------------------------------------------------------- #
def _part_units(rules: Rules) -> dict[str, set[str]]:
    out: dict[str, set[str]] = {}
    for b in rules.noise_bounds:
        for m in b.match.get(MODEL, ()):
            out.setdefault(m, set()).update(b.match.get(UNIT, ()))
    return out


def _range(rules: Rules, model: str | None, unit: str | None):
    b = rules.noise_bound({MODEL: model, UNIT: unit})
    if b is None or (b.range_min is None and b.range_max is None):
        return None
    return b.range_min, b.range_max, b.source


def _guard(units: dict[str, set[str]], part: str | None, unit: str | None) -> str:
    if part is None or part not in units:
        return "unknown"
    return "pass" if unit in units[part] else "mismatch"


# --------------------------------------------------------------------------- #
# Decided over the observed span.
# --------------------------------------------------------------------------- #
def _points(ledger: Ledger, as_of, keys: set[str], first: str, last: str) -> list[dt.datetime]:
    lo, hi = _t(first), _t(last)
    pts = {lo, hi}
    for e in ledger.view(as_of=as_of):
        if e.key in keys or e.canonical in keys or e.other in keys:
            for b in (e.valid_from, e.valid_to):
                if b is not None and lo < b <= hi:
                    pts.add(b)
    return sorted(pts)


# --------------------------------------------------------------------------- #
# The queue.
# --------------------------------------------------------------------------- #
def _empty_proposal() -> dict:
    return {"verdict": None, "scope": None, "correction_or_change": None, "valid_from": None,
            "evidence_grade": None, "evidence": None, "evidence_accessed": None, "justification": None}


def _impact(chans: list[dict]) -> dict:
    firsts = [c["first"] for c in chans if c["first"]]
    lasts = [c["last"] for c in chans if c["last"]]
    return {"rows": sum(c["rows"] for c in chans), "channels": len(chans),
            "boxes": len({c["entity_id"] for c in chans}),
            "first_seen": min(firsts) if firsts else None, "last_seen": max(lasts) if lasts else None,
            "spellings": sorted({c["model"] for c in chans if c["model"] is not None}),
            "titles": sorted({c["title"] for c in chans if c["title"] is not None}),
            "units": sorted({c["unit"] for c in chans if c["unit"] is not None})}


def _boxes(chans: list[dict], parts: list[str], units: dict, by_box: dict) -> list[dict]:
    """Per box: every channel carrying the item's keys with its guard answer for each candidate
    part, the scope a fix could take, and the multiplicity note."""
    out = []
    for box in sorted({c["entity_id"] for c in chans}):
        mine = [c for c in chans if c["entity_id"] == box]
        entry = {"entity_id": box, "channels": [], "suggested_scope": {}, "notes": []}
        for c in sorted(mine, key=lambda c: c["sensor_id"]):
            entry["channels"].append({"sensor_id": c["sensor_id"], "key": c["model_key"], "model": c["model"], "title": c["title"],
                                      "unit": c["unit"], "rows": c["rows"],
                                      "guard": {p: _guard(units, p, c["unit_key"]) for p in parts}})
        for p in parts:
            ok = all(ch["guard"][p] == "pass" for ch in entry["channels"])
            entry["suggested_scope"][p] = "box" if ok and len(mine) >= 1 else "channel"
        seen: dict = {}
        for c in by_box.get(box, []):
            if c["model_key"] is not None and c["unit_key"] is not None:
                seen.setdefault((c["model_key"], c["unit_key"], c["title"]), []).append(c["sensor_id"])
        for (m, u, title), ids in sorted(seen.items(), key=lambda kv: (kv[0][0], kv[0][1], str(kv[0][2]))):
            if len(ids) > 1 and m in {c["model_key"] for c in mine}:
                entry["notes"].append(f"possible second unit: {len(ids)} channels typed {m} with unit {u} "
                                      f"and title {title!r} ({', '.join(sorted(ids))})")
        out.append(entry)
    return out


def _earlier_evidence(ledger: Ledger | None, as_of, key: str) -> dict | None:
    """The newest `is_entity` verdict on this key: a new box with a known part needs no new research,
    only a person to say the evidence covers it."""
    found = [e for e in ledger.view(as_of=as_of) if e.key == key and e.action == "is_entity"] if ledger is not None else []
    if not found:
        return None
    e = max(found, key=lambda e: e.seq)
    accessed = re.search(r"evidence accessed (\d{4}-\d{2}-\d{2})", e.note or "")      # as decisions.py writes it
    return {"seq": e.seq, "evidence": e.evidence, "evidence_grade": e.evidence_grade,
            "evidence_accessed": accessed.group(1) if accessed else None}


PROPOSALS_FORMAT = "anchorkey-proposals/1"


def store_id(root: str | Path) -> str:
    """Which store a queue was built from: a hash of the store's resolved folder (the path itself
    stays off the page). The queue page keeps work in progress per store, so decisions made on one
    store's page never load into another's (two stores of one source ask the same questions)."""
    path = os.path.normcase(str(Path(root).resolve()))
    return hashlib.sha256(path.encode("utf-8")).hexdigest()[:16]


def _load_proposals(proposals) -> list[dict]:
    """Step 4's proposals: {"format": PROPOSALS_FORMAT, "items": [{"kind", "keys", ["unit"],
    "proposal": {...}}]}. Matched to items by kind, keys and unit (not by item id, so a proposal
    survives new channels joining an item)."""
    if proposals is None:
        return []
    doc = proposals if isinstance(proposals, dict) else json.loads(Path(proposals).read_text(encoding="utf-8"))
    if doc.get("format") != PROPOSALS_FORMAT:
        raise ValueError(f"proposals file format must be {PROPOSALS_FORMAT!r}, got {doc.get('format')!r}")
    return doc.get("items", [])


def build_queue(rules: Rules, root: str | Path, *, ledger: Ledger | str | Path | None = None,
                as_of: str | dt.datetime | None = None, proposals=None) -> dict:
    """The review queue for the store at `root`, as a JSON-ready document. `proposals` (a file
    path or a loaded document) pre-fills items' proposal fields; unmatched ones are listed."""
    root = Path(root)
    props = _load_proposals(proposals)
    if ledger is not None and not isinstance(ledger, Ledger):
        ledger = load_ledger(ledger)
    if ledger is not None and as_of is None:
        as_of = ledger.entries[-1].recorded_at if len(ledger) else dt.datetime.now(UTC)
    units = _part_units(rules)

    chans: list[dict] = []
    for k, hist in sorted(_identities(root).items()):
        cur = hist[-1]
        r = _readings(root, *k)
        chans.append({"source": k[0], "entity_id": k[1], "sensor_id": k[2],
                      "model": cur["observed"].get(MODEL), "model_key": cur["natural_keys"].get(MODEL),
                      "unit": cur["observed"].get(UNIT), "unit_key": cur["natural_keys"].get(UNIT),
                      "title": cur["labels"].get(MODEL), "history": hist, **r})
    by_box: dict[str, list[dict]] = {}
    for c in chans:
        by_box.setdefault(c["entity_id"], []).append(c)
    by_key: dict[str, list[dict]] = {}
    for c in chans:
        if c["model_key"] is not None:
            by_key.setdefault(c["model_key"], []).append(c)

    items: list[dict] = []

    def verdicts(c: dict) -> list:
        """The channel's verdict (or None) at every time that could change it. A channel with no
        readings has no observed span; what the ledger says as of now answers for it."""
        if ledger is None:
            return [None]
        points = _points(ledger, as_of, {c["model_key"]}, c["first"], c["last"]) if c["first"] else [as_of]
        return [ledger.resolve(c["model_key"], valid_at=at, as_of=as_of, label=c["title"],
                               entity_id=c["entity_id"], sensor_id=c["sensor_id"]) for at in points]

    def resolved_everywhere(c: dict) -> bool:
        return all(e is not None for e in verdicts(c))

    def another_part(c: dict) -> bool:
        """The ledger says at every observed time that this channel is not the part it is typed as."""
        return all(e is not None and e.action != "is_entity" for e in verdicts(c))

    # candidate pairs
    index = CandidateIndex()
    index.add_many(by_key)
    for a, b in index.pairs():
        cs = by_key[a] + by_key[b]
        firsts = [c["first"] for c in cs if c["first"]]
        if ledger is not None and firsts:
            last = max(c["last"] for c in cs if c["last"])
            open_at = [at for at in _points(ledger, as_of, {a, b}, min(firsts), last)
                       if split_decided([(a, b)], ledger, as_of=as_of, valid_at=at)[0]]
            if not open_at:
                continue
        else:
            open_at = None
        items.append({"kind": "candidate_pair", "keys": [a, b],
                      "why": f"{a!r} and {b!r} are within two edits and the ledger has not decided them"
                             + ("" if open_at is None else f" at {', '.join(_fmt(t) for t in open_at)}"),
                      "impact": _impact(cs), "boxes": _boxes(cs, [a, b], units, by_box),
                      "proposal": _empty_proposal()})

    # keys with channels left unresolved
    for key, cs in sorted(by_key.items()):
        open_cs = [c for c in cs if not resolved_everywhere(c)]
        if not open_cs:
            continue
        items.append({"kind": "no_verdict", "keys": [key],
                      "why": f"{len(open_cs)} channel(s) typed {key!r} have no verdict at some observed time",
                      "impact": _impact(open_cs), "boxes": _boxes(open_cs, [key], units, by_box),
                      "earlier_evidence": _earlier_evidence(ledger, as_of, key), "proposal": _empty_proposal()})

    # units the rules do not list for the model
    groups: dict[tuple, list[dict]] = {}
    for c in chans:
        if c["model_key"] in units and _guard(units, c["model_key"], c["unit_key"]) == "mismatch" and not another_part(c):
            groups.setdefault((c["model_key"], c["unit_key"]), []).append(c)
    for (m, u), cs in sorted(groups.items(), key=lambda kv: (kv[0][0], str(kv[0][1]))):
        items.append({"kind": "unit_mismatch", "keys": [m], "unit": u, "part_units": sorted(units[m]),
                      "why": f"{m!r} is typed with unit {u!r}, which the rules do not list for it "
                             f"({', '.join(sorted(units[m]))})",
                      "impact": _impact(cs), "boxes": _boxes(cs, [m], units, by_box),
                      "proposal": _empty_proposal()})

    # values that do not fit the unit (D-104)
    for c in chans:
        rng = _range(rules, c["model_key"], c["unit_key"])
        c["value_range"] = "unknown"
        if rng is None or not c["values"]:
            continue
        lo, hi, src = rng
        vals = sorted(c["values"])
        p5, p95 = _percentile(vals, 5), _percentile(vals, 95)
        # Compared at the precision the channel reports, one decimal at least: a part whose full scale
        # is 99.99 reads 100.0 on a box that sends one decimal, and that is no misfit.
        nd = max(1, max(len(repr(v).partition(".")[2]) for v in (p5, p95)))
        fits = (lo is None or p5 >= round(lo, nd)) and (hi is None or p95 <= round(hi, nd))
        c["value_range"] = "fit" if fits else "misfit"
        if not fits:
            items.append({"kind": "value_range", "keys": [c["model_key"]], "unit": c["unit_key"],
                          "why": f"channel {c['sensor_id']}: 5th-95th percentile {p5:g} to {p95:g} lies outside "
                                 f"{c['model_key']!r} in {c['unit']!r} ({lo} to {hi}; {src})",
                          "impact": _impact([c]), "boxes": _boxes([c], [c["model_key"]], units, by_box),
                          "proposal": _empty_proposal()})

    # identity changes
    for c in chans:
        if len(c["history"]) < 2:
            continue
        new, old = c["history"][-1], c["history"][-2]
        items.append({"kind": "identity_change", "keys": [k for k in (old["natural_keys"].get(MODEL),
                                                                       new["natural_keys"].get(MODEL)) if k],
                      "why": f"channel {c['sensor_id']} changed from {old['observed']} {old['labels']} to "
                             f"{new['observed']} {new['labels']}",
                      "change": {"last_confirmed_old": new["prev_confirmed_at"], "first_seen_new": new["seen_at"],
                                 "changes": len(c["history"]) - 1},
                      "impact": _impact([c]), "boxes": _boxes([c], [k for k in [c["model_key"]] if k], units, by_box),
                      "proposal": {**_empty_proposal(), "correction_or_change": "CHANGE",
                                   "valid_from": new["seen_at"]}})

    rank = {k: i for i, k in enumerate(KINDS)}
    items.sort(key=lambda it: (-it["impact"]["rows"], rank[it["kind"]], it["keys"], it.get("unit") or "",
                               [b["entity_id"] for b in it["boxes"]],
                               [ch["sensor_id"] for b in it["boxes"] for ch in b["channels"]]))
    for it in items:
        ident = [it["kind"], it["keys"], it.get("unit"),
                 sorted((b["entity_id"], ch["sensor_id"]) for b in it["boxes"] for ch in b["channels"])]
        it["id"] = hashlib.sha256(json.dumps(ident, ensure_ascii=False).encode()).hexdigest()[:12]
    used = set()
    for it in items:
        for i, pr in enumerate(props):
            if (pr.get("kind"), list(pr.get("keys", [])), pr.get("unit")) == (it["kind"], it["keys"], it.get("unit")):
                it["proposal"] = {**it["proposal"], **pr.get("proposal", {})}
                used.add(i)
    unmatched = [pr for i, pr in enumerate(props) if i not in used]
    warns = ledger_warnings(ledger, as_of=as_of) if ledger is not None else []
    for it in items:
        it["warnings"] = [w for w in warns if any(repr(k) in w for k in it["keys"])]
    missing = [{"entity_id": c["entity_id"], "sensor_id": c["sensor_id"], "typed": c["model"], "title": c["title"],
                "unit": c["unit"], "rows": c["rows"]} for c in chans if c["model_key"] is None]
    return {"source": rules.source_id, "store_id": store_id(root),
            "as_of": _fmt(as_of) if isinstance(as_of, dt.datetime) else as_of,
            "ledger_sha256": ledger.sha256(as_of) if ledger is not None else None,
            "channels": len(chans), "items": items, "ledger_warnings": warns, "unmatched_proposals": unmatched,
            "missing_key": sorted(missing, key=lambda m: (-m["rows"], m["entity_id"], m["sensor_id"])),
            "value_range": {k: sum(1 for c in chans if c["value_range"] == k) for k in ("fit", "misfit", "unknown")}}
