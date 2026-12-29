# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
The generic adapter: redaction, extraction and the identity report, driven only by a rules file.

REDACTION (two hashes)
    `redact(body, rules)` parses the response in memory, removes every `drop_paths` entry from each
    item and returns canonical JSON bytes (sorted keys, compact). The caller hashes the bytes it
    received (raw hash: an attestation only, since nobody else can re-fetch them) and stores only
    the redacted bytes (stored hash: the verifiable one). With no `drop_paths` the body is returned
    untouched, so for a public-domain source stored == raw.

EXTRACTION
    Every item (and, with `[records] sensors`, every sensor in it) yields one reading row and one
    identity observation per identity field in that scope. An observation carries the raw value,
    the key the regime derives from it, the label (platform_keyed, curated) and a status:
        ok        a key was derived
        missing   no key: an empty value, or one the rules list as meaning "none"
        conflict  platform_keyed with conflict_check = "version_token": the key and the label
                  name different versions (slug `sck:2,2`, name `2.1 TwinAir #1`). Routed to a
                  person; the key still stands until the ledger says otherwise
        unseen    curated: the code is not in the declared vocabulary
    Nothing is merged. Keys that differ stay different.

THE REPORT
    `identity_report` summarizes each field: distinct raw values and keys, the spelling families
    (raw strings that share a key), the labels seen under each key, keys with more than one label
    and labels with more than one key, and the conflicts and unseen codes. For user_typed fields it
    also lists the candidate pairs a person should review (anchorkey.candidates).
"""

from __future__ import annotations

import json
import re
import unicodedata
from collections import Counter, defaultdict
from dataclasses import dataclass
from importlib import resources
from typing import Any

from ..candidates import candidate_pairs
from ..entity_resolution import natural_key
from ..labels import clean_label
from ..rules import IdentityField, Rules, parse_rules

__all__ = ["Extract", "extract", "identity_report", "load_source", "redact", "resolve",
           "source_ids", "version_tokens"]

_VERSION = re.compile(r"(?<![0-9])(\d+)\s*[.,]\s*(\d+)(?![0-9])")


# --------------------------------------------------------------------------- #
# Rules files shipped with the package.
# --------------------------------------------------------------------------- #
def source_ids() -> list[str]:
    return sorted(p.name[:-5] for p in resources.files(__package__).joinpath("sources").iterdir()
                  if p.name.endswith(".toml"))


def load_source(source_id: str) -> Rules:
    if source_id not in source_ids():
        raise KeyError(f"no bundled rules for {source_id!r}; have {', '.join(source_ids())}")
    f = resources.files(__package__).joinpath("sources", f"{source_id}.toml")
    rules = parse_rules(f.read_bytes(), name=f"{source_id}.toml")
    if rules.source_id != source_id:
        raise ValueError(f"{source_id}.toml declares source id {rules.source_id!r}")
    return rules


# --------------------------------------------------------------------------- #
# Paths and redaction.
# --------------------------------------------------------------------------- #
def resolve(obj: Any, path: str) -> Any:
    """Follow a dotted path through JSON objects; None if any step is missing."""
    if path == "":
        return obj
    for part in path.split("."):
        if not isinstance(obj, dict) or part not in obj:
            return None
        obj = obj[part]
    return obj


def _items(doc: Any, rules: Rules) -> list:
    found = resolve(doc, rules.records["items"])
    if isinstance(found, dict):
        return [found]
    if isinstance(found, list):
        return found
    raise ValueError(f"[records] items {rules.records['items']!r} is not a list or object here")


def _drop(item: Any, path: str) -> bool:
    *parents, last = path.split(".")
    parent = resolve(item, ".".join(parents)) if parents else item
    if isinstance(parent, dict) and last in parent:
        del parent[last]
        return True
    return False


def redact(body: bytes, rules: Rules) -> tuple[bytes, list[str]]:
    """Return (bytes to store, drop_paths actually removed). Runs in memory; nothing is written.

    If no declared path is present in the response, the body is returned exactly as received
    (and the list is empty), so stored == raw whenever there was nothing to remove.
    """
    if not rules.drop_paths:
        return body, []
    doc = json.loads(body)
    removed = set()
    for item in _items(doc, rules):
        if isinstance(item, dict):
            removed |= {p for p in rules.drop_paths if _drop(item, p)}
    if not removed:
        return body, []
    out = json.dumps(doc, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return out, [p for p in rules.drop_paths if p in removed]


# --------------------------------------------------------------------------- #
# Keys by regime.
# --------------------------------------------------------------------------- #
def _as_text(v: Any) -> str | None:
    if v is None or isinstance(v, (dict, list)):
        return None
    if isinstance(v, bool):
        return str(v).lower()
    return v if isinstance(v, str) else str(v)


def _code(v: Any) -> str | None:
    """A platform or curated code, verbatim except for invisible characters and outer spaces
    (the form anchorkey.labels accepts for these regimes)."""
    s = _as_text(v)
    if s is None:
        return None
    s = "".join(ch for ch in s if unicodedata.category(ch) not in ("Cc", "Cf")).strip()
    return s or None


def version_tokens(s: str | None) -> set[tuple[int, int]]:
    """Version numbers like 2.1 or 2,1 in a string: {(2, 1)}. `sck:2,2` -> {(2, 2)}."""
    return {(int(a), int(b)) for a, b in _VERSION.findall(s or "")}


def _observe(f: IdentityField, obj: Any) -> dict:
    if f.regime == "user_typed":
        raw = _as_text(resolve(obj, f.path))
        key = None if raw is None or raw in f.missing else natural_key(raw)
        label_raw = _as_text(resolve(obj, f.label)) if f.label else None
        return {"raw": raw, "key": key, "label": clean_label(label_raw), "label_raw": label_raw,
                "status": "ok" if key else "missing"}

    raw = _as_text(resolve(obj, f.key))
    key = None if raw is None or raw in f.missing_keys else _code(raw)
    label = label_raw = _as_text(resolve(obj, f.label)) if f.label else None
    if label is not None and (label in f.missing_labels or not label.strip()):
        label = None
    status = "ok" if key else "missing"
    if key and f.regime == "platform_keyed" and f.conflict_check == "version_token":
        k, l = version_tokens(key), version_tokens(label)
        if k and l and not (k & l):
            status = "conflict"
    if key and f.regime == "curated" and f.vocabulary is not None and key not in f.vocabulary:
        status = "unseen"
    return {"raw": raw, "key": key, "label": label, "label_raw": label_raw, "status": status}


# --------------------------------------------------------------------------- #
# Extraction.
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class Extract:
    readings: list[dict]
    observations: list[dict]


def extract(body: bytes | Any, rules: Rules) -> Extract:
    """Readings and identity observations from one (already redacted) response."""
    doc = json.loads(body) if isinstance(body, (bytes, str)) else body
    rec = rules.records
    readings, obs = [], []
    item_fields = [f for f in rules.identity if f.scope == "item"]
    sensor_fields = [f for f in rules.identity if f.scope == "sensor"]
    for item in _items(doc, rules):
        if not isinstance(item, dict):
            continue
        entity = _as_text(resolve(item, rec["entity_id"]))
        for f in item_fields:
            obs.append({"source": rules.source_id, "field": f.name, "regime": f.regime,
                        "entity_id": entity, "sensor_id": None, **_observe(f, item)})
        if "sensors" in rec:
            sensors = resolve(item, rec["sensors"])
            for s in sensors if isinstance(sensors, list) else []:
                if not isinstance(s, dict):
                    continue
                sid = _as_text(resolve(s, rec["sensor_id"]))
                for f in sensor_fields:
                    obs.append({"source": rules.source_id, "field": f.name, "regime": f.regime,
                                "entity_id": entity, "sensor_id": sid, **_observe(f, s)})
                readings.append(_reading(rules, entity, sid, s, item))
        elif "observed_at" in rec or "value" in rec:
            readings.append(_reading(rules, entity, None, item, item))
    return Extract(readings, obs)


def _reading(rules: Rules, entity: str | None, sensor: str | None, obj: Any, item: Any) -> dict:
    rec = rules.records
    at_obj = item if rec.get("observed_at_scope") == "item" else obj
    return {"source": rules.source_id, "entity_id": entity, "sensor_id": sensor,
            "observed_at": _as_text(resolve(at_obj, rec["observed_at"])) if "observed_at" in rec else None,
            "value": _as_text(resolve(obj, rec["value"])) if "value" in rec else None}


# --------------------------------------------------------------------------- #
# The identity report.
# --------------------------------------------------------------------------- #
def identity_report(observations: list[dict]) -> dict:
    """Per field: what a person needs to see. Deterministic (sorted) so it can be diffed."""
    by_field: dict[str, list[dict]] = defaultdict(list)
    for o in observations:
        by_field[o["field"]].append(o)
    report = {}
    for name in sorted(by_field):
        rows = by_field[name]
        regime = rows[0]["regime"]
        raws_by_key: dict[str, Counter] = defaultdict(Counter)
        labels_by_key: dict[str, Counter] = defaultdict(Counter)
        keys_by_label: dict[str, set] = defaultdict(set)
        status = Counter(r["status"] for r in rows)
        for r in rows:
            if r["key"] is None:
                continue
            raws_by_key[r["key"]][r["raw"]] += 1
            if r["label"] is not None:
                labels_by_key[r["key"]][r["label"]] += 1
                keys_by_label[r["label"]].add(r["key"])
        f = {"regime": regime, "observations": len(rows), "status": dict(sorted(status.items())),
             "distinct_raw": len({r["raw"] for r in rows if r["key"] is not None}),
             "distinct_keys": len(raws_by_key),
             "spelling_families": {k: sorted(c) for k, c in sorted(raws_by_key.items()) if len(c) > 1}}
        if regime == "user_typed":
            f["review_pairs"] = [list(p) for p in candidate_pairs(sorted(raws_by_key))]
        else:
            f["labels_by_key"] = {k: dict(sorted(c.items())) for k, c in sorted(labels_by_key.items())}
            f["keys_with_several_labels"] = sorted(k for k, c in labels_by_key.items() if len(c) > 1)
            f["labels_with_several_keys"] = {l: sorted(ks) for l, ks in sorted(keys_by_label.items())
                                             if len(ks) > 1}
            f["conflicts"] = sorted({(r["key"], r["label"]) for r in rows if r["status"] == "conflict"})
            f["unseen"] = sorted({r["key"] for r in rows if r["status"] == "unseen"})
        report[name] = f
    return report
