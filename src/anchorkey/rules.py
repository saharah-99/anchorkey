# anchorkey: research/educational reference implementation for a technical paper series.
# Provided as-is under Apache-2.0 (no warranty); a personal learning project, not a commercial product.
"""
anchorkey.rules: one TOML file per source says where identity lives in its data, and how to read it.

A rules file is declarative and closed. Every table and key is listed below; **anything else is a
load error**. That is deliberate: there is no way to write `fuzzy_threshold = 0.9` or
`auto_merge = true` and believe it is doing something. Identity keys are derived
deterministically; similar keys are only ever *proposed* for review (`anchorkey.candidates`) and
decided by a person in the label ledger (`anchorkey.labels`).

THE THREE IDENTITY REGIMES (one per identity field)
    user_typed       a person typed the identifier (openSenseMap `sensorType`). The only key is
                     the natural key of the string; spellings that normalize alike collapse,
                     everything else stays apart until a person decides.
                     Fields: path, [missing]
    platform_keyed   the platform assigns a code and a person types a name beside it (Smart
                     Citizen `hardware.slug` + `hardware.name`). The code is the key, kept
                     verbatim; the name is recorded as a label under it and never mints a key.
                     Fields: key, label, [missing_keys], [missing_labels], [conflict_check]
    curated          a controlled vocabulary assigned by firmware or an agency (Sensor.Community
                     `sensor_type`). The code is the key, kept verbatim; a code outside the
                     declared `vocabulary` is flagged for review, never accepted silently.
                     Fields: key, [label], [vocabulary], [missing_keys]
    Every identity field also takes `scope`: "item" (default) or "sensor".

THE FILE
    schema_version = 1
    [source]       id, base_url, [name]
    [governance]   data_license, redistributable, drop_paths, [note]
                   drop_paths are removed from every item in memory, before anything is stored
                   (see anchorkey.pipeline.redact)
    [records]      items, entity_id, [sensors, sensor_id], [observed_at], [value],
                   [observed_at_scope]
                   `items` is the path to the list of items in a response ("" = the body; an
                   object there counts as one item); `sensors` is the path, inside an item, of
                   a list to expand into one row per sensor. Sensor-scope paths are relative to
                   the sensor element, item-scope paths to the item. With sensors, readings
                   take `observed_at` from the sensor unless observed_at_scope = "item" (one
                   timestamp for every value in the item, as Sensor.Community sends it).
    [identity.<field>]   one table per identity field, as above

PATHS are dotted keys into JSON objects (`hardware.slug`). There are no wildcards or indexes:
the only lists that are walked are `items` and `sensors`, declared once.
"""

from __future__ import annotations

import hashlib
import re
import tomllib
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Any, Mapping

from .labels import REGIMES

__all__ = ["SCHEMA_VERSION", "SCOPES", "CONFLICT_CHECKS", "Rules", "IdentityField", "RulesError",
           "load_rules", "parse_rules"]

SCHEMA_VERSION = 1
SCOPES = ("item", "sensor")
CONFLICT_CHECKS = ("none", "version_token")

_PATH = re.compile(r"^[A-Za-z0-9_\-]+(\.[A-Za-z0-9_\-]+)*$")
_NAME = re.compile(r"^[a-z][a-z0-9_]*$")
_SOURCE_ID = re.compile(r"^[a-z0-9][a-z0-9_\-]*$")

# table -> {key: (type, required)}
_TOP = {"schema_version": (int, True), "source": (dict, True), "governance": (dict, True),
        "records": (dict, True), "identity": (dict, True)}
_SOURCE = {"id": (str, True), "base_url": (str, True), "name": (str, False)}
_GOVERNANCE = {"data_license": (str, True), "redistributable": (bool, True),
               "drop_paths": (list, True), "note": (str, False)}
_RECORDS = {"items": (str, True), "entity_id": (str, True), "sensors": (str, False),
            "sensor_id": (str, False), "observed_at": (str, False), "value": (str, False),
            "observed_at_scope": (str, False)}
_REGIME_KEYS = {
    "user_typed": {"regime": (str, True), "scope": (str, False), "path": (str, True),
                   "missing": (list, False)},
    "platform_keyed": {"regime": (str, True), "scope": (str, False), "key": (str, True),
                       "label": (str, True), "missing_keys": (list, False),
                       "missing_labels": (list, False), "conflict_check": (str, False)},
    "curated": {"regime": (str, True), "scope": (str, False), "key": (str, True),
                "label": (str, False), "vocabulary": (list, False), "missing_keys": (list, False)},
}
_NO_SIMILARITY = ("identity keys are derived deterministically and cannot merge by similarity; "
                  "similar keys are proposed for review by anchorkey.candidates and decided in "
                  "the label ledger")


class RulesError(ValueError):
    """A rules file that does not load. `problems` lists every reason, not just the first."""

    def __init__(self, problems: list[str], name: str = "rules"):
        self.problems = problems
        super().__init__(f"{name}: {len(problems)} problem(s):\n  " + "\n  ".join(problems))


@dataclass(frozen=True)
class IdentityField:
    name: str
    regime: str
    scope: str = "item"
    path: str | None = None              # user_typed
    key: str | None = None               # platform_keyed, curated
    label: str | None = None
    missing: tuple[str, ...] = ()        # user_typed: raw values that mean "no value"
    missing_keys: tuple[str, ...] = ()
    missing_labels: tuple[str, ...] = ()
    conflict_check: str = "none"
    vocabulary: frozenset[str] | None = None

    @property
    def paths(self) -> tuple[str, ...]:
        return tuple(p for p in (self.path, self.key, self.label) if p)


@dataclass(frozen=True)
class Rules:
    source_id: str
    base_url: str
    name: str | None
    data_license: str
    redistributable: bool
    drop_paths: tuple[str, ...]
    records: Mapping[str, str]
    identity: tuple[IdentityField, ...]
    sha256: str                          # of the rules file bytes; pin it in a run manifest

    def field(self, name: str) -> IdentityField:
        for f in self.identity:
            if f.name == name:
                return f
        raise KeyError(name)


def _check_table(where: str, table: Any, spec: dict, problems: list[str], *, hint: str = "") -> bool:
    if not isinstance(table, dict):
        problems.append(f"{where} must be a table")
        return False
    ok = True
    for k in table:
        if k not in spec:
            problems.append(f"{where}: unknown key {k!r}" + (f" ({hint})" if hint else ""))
            ok = False
    for k, (t, required) in spec.items():
        if k not in table:
            if required:
                problems.append(f"{where}: missing {k!r}")
                ok = False
        elif not isinstance(table[k], t) or (t is int and isinstance(table[k], bool)):
            problems.append(f"{where}: {k!r} must be {t.__name__}, got {type(table[k]).__name__}")
            ok = False
    return ok


def _check_path(where: str, value: str, problems: list[str], *, allow_root: bool = False) -> None:
    if value == "" and allow_root:
        return
    if not _PATH.match(value):
        problems.append(f"{where}: {value!r} is not a dotted path (letters, digits, _ and - "
                        "between dots; no wildcards or indexes)")


def _check_strings(where: str, values: list, problems: list[str]) -> tuple[str, ...]:
    if not all(isinstance(v, str) for v in values):
        problems.append(f"{where}: every entry must be a string")
        return ()
    if len(set(values)) != len(values):
        problems.append(f"{where}: duplicate entries")
    return tuple(values)


def parse_rules(text: str | bytes, *, name: str = "rules") -> Rules:
    """Parse and validate a rules file. Raises RulesError listing every problem."""
    raw = text.encode("utf-8") if isinstance(text, str) else text
    if raw.startswith(b"\xef\xbb\xbf"):
        raise RulesError(["file starts with a byte-order mark; save it as UTF-8 without one"], name)
    try:
        doc = tomllib.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, tomllib.TOMLDecodeError) as e:
        raise RulesError([f"not valid TOML: {e}"], name) from None

    problems: list[str] = []
    if not _check_table("top level", doc, _TOP, problems):
        raise RulesError(problems, name)
    if doc["schema_version"] != SCHEMA_VERSION:
        problems.append(f"schema_version {doc['schema_version']} is not {SCHEMA_VERSION}")

    src, gov, rec, ident = doc["source"], doc["governance"], doc["records"], doc["identity"]
    if _check_table("[source]", src, _SOURCE, problems):
        if not _SOURCE_ID.match(src["id"]):
            problems.append(f"[source]: id {src['id']!r} must be lower-case letters, digits, _ or -")
        if not src["base_url"].startswith(("https://", "http://")):
            problems.append("[source]: base_url must be an http(s) URL")

    drop: tuple[str, ...] = ()
    if _check_table("[governance]", gov, _GOVERNANCE, problems):
        drop = _check_strings("[governance] drop_paths", gov["drop_paths"], problems)
        for p in drop:
            _check_path("[governance] drop_paths", p, problems)

    has_sensors = False
    if _check_table("[records]", rec, _RECORDS, problems):
        _check_path("[records] items", rec["items"], problems, allow_root=True)
        for k in ("entity_id", "sensors", "sensor_id", "observed_at", "value"):
            if k in rec:
                _check_path(f"[records] {k}", rec[k], problems)
        has_sensors = "sensors" in rec
        if has_sensors != ("sensor_id" in rec):
            problems.append("[records]: sensors and sensor_id go together")
        if "observed_at_scope" in rec and (rec["observed_at_scope"] not in SCOPES or not has_sensors
                                           or "observed_at" not in rec):
            problems.append("[records]: observed_at_scope is \"item\" or \"sensor\", and only "
                            "with sensors and observed_at")

    fields: list[IdentityField] = []
    if not isinstance(ident, dict) or not ident:
        problems.append("[identity] needs at least one field table")
        ident = {}
    for fname, t in ident.items():
        where = f"[identity.{fname}]"
        if not _NAME.match(fname):
            problems.append(f"{where}: field names are lower-case snake_case")
        if not isinstance(t, dict):
            problems.append(f"{where} must be a table")
            continue
        regime = t.get("regime")
        if regime not in REGIMES:
            problems.append(f"{where}: regime must be one of {', '.join(REGIMES)}, got {regime!r}")
            continue
        if not _check_table(where, t, _REGIME_KEYS[regime], problems, hint=_NO_SIMILARITY):
            continue
        scope = t.get("scope", "item")
        if scope not in SCOPES:
            problems.append(f"{where}: scope must be one of {', '.join(SCOPES)}")
        elif scope == "sensor" and not has_sensors:
            problems.append(f"{where}: scope = \"sensor\" needs [records] sensors")
        conflict = t.get("conflict_check", "none")
        if conflict not in CONFLICT_CHECKS:
            problems.append(f"{where}: conflict_check must be one of {', '.join(CONFLICT_CHECKS)}")
        for k in ("path", "key", "label"):
            if k in t:
                _check_path(f"{where} {k}", t[k], problems)
        vocab = None
        if "vocabulary" in t:
            v = _check_strings(f"{where} vocabulary", t["vocabulary"], problems)
            if not v:
                problems.append(f"{where}: vocabulary, when given, lists at least one code")
            vocab = frozenset(v)
        fields.append(IdentityField(
            name=fname, regime=regime, scope=scope, path=t.get("path"), key=t.get("key"),
            label=t.get("label"),
            missing=_check_strings(f"{where} missing", t.get("missing", []), problems),
            missing_keys=_check_strings(f"{where} missing_keys", t.get("missing_keys", []), problems),
            missing_labels=_check_strings(f"{where} missing_labels", t.get("missing_labels", []), problems),
            conflict_check=conflict, vocabulary=vocab))

    # Redaction must never remove what identity or the records depend on.
    needed = {(f"identity.{f.name}", f.scope, p) for f in fields for p in f.paths}
    if isinstance(rec, dict):
        needed |= {(f"records.{k}", "item", rec[k]) for k in ("entity_id", "sensors")
                   if isinstance(rec.get(k), str)}
        needed |= {(f"records.{k}", "sensor" if has_sensors else "item", rec[k])
                   for k in ("sensor_id", "value") if isinstance(rec.get(k), str)}
        if isinstance(rec.get("observed_at"), str):
            needed.add(("records.observed_at", rec.get("observed_at_scope", "sensor" if has_sensors
                                                                       else "item"), rec["observed_at"]))
    sensors_path = rec.get("sensors") if isinstance(rec, dict) else None
    for d in drop:
        for owner, scope, p in sorted(needed):
            full = f"{sensors_path}.{p}" if scope == "sensor" and sensors_path else p
            if full == d or full.startswith(d + ".") or d.startswith(full + "."):
                problems.append(f"[governance] drop_paths: {d!r} would remove {owner} ({full!r})")

    if problems:
        raise RulesError(problems, name)
    return Rules(source_id=src["id"], base_url=src["base_url"], name=src.get("name"),
                 data_license=gov["data_license"], redistributable=gov["redistributable"],
                 drop_paths=drop, records=MappingProxyType(dict(rec)), identity=tuple(fields),
                 sha256=hashlib.sha256(raw).hexdigest())


def load_rules(path: str | Path) -> Rules:
    path = Path(path)
    return parse_rules(path.read_bytes(), name=path.name)
