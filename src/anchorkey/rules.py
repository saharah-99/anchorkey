# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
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
                     everything else stays apart until a person decides. An optional
                     `label` path reads text typed beside it (openSenseMap's channel `title`):
                     evidence a verdict can be scoped to, never a key. A blank label is none.
                     Fields: path, [missing], [label]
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
    [cadence]      mode, interval_seconds, dormant_after_seconds, dormant_interval_seconds,
                   [dormant_probe]                                        (optional table)
                   How often to ask the source. `mode` is "range_catchup" (ask each sensor for
                   every reading since the last poll: nothing is lost, the interval only sets
                   how late readings are seen) or "latest_state" (ask for the newest reading:
                   polling slower than the sensor reports loses the readings in between).
                   Once nothing new has arrived for dormant_after_seconds, poll every
                   dormant_interval_seconds; new data returns the schedule to interval_seconds.
                   `dormant_probe` = "per_sensor" (default) or "per_box".
                   LATE DATA (readings uploaded after their time window was fetched):
                   `recheck_previous_day` = true fetches the whole previous UTC day again, once a
                   day, for every sensor that reported on or after it; `sweep_days` = N (0 = off)
                   fetches the previous N days again once every N days. Catch-up alone cannot see
                   a reading whose time is before the point already caught up to.
                   The back-off is driven only by the ABSENCE of new readings, never by their
                   values: slowing down because values look flat delays spike detection by hours
                   (Paper 3), so there is no key for it.
    [requests]     detail, range, range_max_seconds, min_seconds_between_requests,
                   initial_lookback_seconds, range_observed_at, range_value  (optional table)
                   What `anchorkey run` asks for. `detail` and `range` are URL paths under
                   base_url with placeholders {entity_id}, {sensor_id}, {from}, {to} (detail: no
                   {from}/{to}; range: all four). A range is split into requests of at most
                   range_max_seconds (sources cap rows per response). range_observed_at lists the
                   time fields a range row may carry (the first present is used). Optional
                   row_cap: the source's maximum rows per response; a range response that reaches
                   it is flagged possible_truncation in the capture.
    [noise_filter] mode = "deadband", and one [[noise_filter.bound]] per sensor kind:
                   match, bound, source, [range_min], [range_max]           (optional table)
                   A reading is kept only if it differs from the last kept reading of that
                   sensor by more than `bound` (in the sensor's own unit). `match` maps identity
                   field names to the keys (or lists of keys) it applies to, e.g.
                   { sensor_model = "hdc1080", unit = ["°c", "c°"] }: the filter works on
                   identity keys, so it can only be applied once identity is resolved. Every
                   bound uses the same match fields, and no two bounds may match the same keys.
                   Readings at or beyond range_min / range_max are flagged (a pinned sensor
                   looks perfectly stable to a deadband), not dropped.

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

from .labels import REGIMES, _check_key

__all__ = ["SCHEMA_VERSION", "SCOPES", "CONFLICT_CHECKS", "CADENCE_MODES", "DORMANT_PROBES",
           "Rules", "IdentityField", "Cadence", "NoiseBound", "Requests", "RulesError", "load_rules",
           "parse_rules"]

SCHEMA_VERSION = 1
SCOPES = ("item", "sensor")
CONFLICT_CHECKS = ("none", "version_token")
CADENCE_MODES = ("range_catchup", "latest_state")
DORMANT_PROBES = ("per_sensor", "per_box")
NOISE_MODES = ("deadband",)

_PATH = re.compile(r"^[A-Za-z0-9_\-]+(\.[A-Za-z0-9_\-]+)*$")
_NAME = re.compile(r"^[a-z][a-z0-9_]*$")
_SOURCE_ID = re.compile(r"^[a-z0-9][a-z0-9_\-]*$")

# table -> {key: (type, required)}
_TOP = {"schema_version": (int, True), "source": (dict, True), "governance": (dict, True),
        "records": (dict, True), "identity": (dict, True), "cadence": (dict, False),
        "noise_filter": (dict, False), "requests": (dict, False)}
_REQUESTS = {"detail": (str, True), "range": (str, True), "range_max_seconds": ((int, float), True),
             "min_seconds_between_requests": ((int, float), True),
             "initial_lookback_seconds": ((int, float), True), "range_observed_at": (list, True),
             "range_value": (str, True), "row_cap": (int, False)}
_PLACEHOLDER = re.compile(r"\{([^{}]*)\}")
_NUM = (int, float)
_CADENCE = {"mode": (str, True), "interval_seconds": (_NUM, True), "dormant_after_seconds": (_NUM, True),
            "dormant_interval_seconds": (_NUM, True), "dormant_probe": (str, False),
            "recheck_previous_day": (bool, False), "sweep_days": (int, False)}
_NOISE = {"mode": (str, True), "bound": (list, True)}
_BOUND = {"match": (dict, True), "bound": (_NUM, True), "source": (str, True),
          "range_min": (_NUM, False), "range_max": (_NUM, False)}
_NO_VALUE_BACKOFF = ("the back-off is driven only by the absence of new readings, never by their "
                     "values; value-driven back-off delays spike detection by hours")
_SOURCE = {"id": (str, True), "base_url": (str, True), "name": (str, False)}
_GOVERNANCE = {"data_license": (str, True), "redistributable": (bool, True),
               "drop_paths": (list, True), "note": (str, False)}
_RECORDS = {"items": (str, True), "entity_id": (str, True), "sensors": (str, False),
            "sensor_id": (str, False), "observed_at": (str, False), "value": (str, False),
            "observed_at_scope": (str, False)}
_REGIME_KEYS = {
    "user_typed": {"regime": (str, True), "scope": (str, False), "path": (str, True),
                   "missing": (list, False), "label": (str, False)},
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
class Cadence:
    mode: str
    interval_seconds: float
    dormant_after_seconds: float
    dormant_interval_seconds: float
    dormant_probe: str = "per_sensor"
    recheck_previous_day: bool = False
    sweep_days: int = 0


@dataclass(frozen=True)
class NoiseBound:
    match: Mapping[str, frozenset]       # identity field -> keys it applies to
    bound: float
    source: str
    range_min: float | None = None
    range_max: float | None = None

    def matches(self, keys: Mapping[str, str | None]) -> bool:
        return all(keys.get(f) in allowed for f, allowed in self.match.items())


@dataclass(frozen=True)
class Requests:
    detail: str
    range: str
    range_max_seconds: float
    min_seconds_between_requests: float
    initial_lookback_seconds: float
    range_observed_at: tuple[str, ...]
    range_value: str
    row_cap: int | None = None              # the source's maximum rows per response, if known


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
    cadence: Cadence | None = None
    noise_bounds: tuple[NoiseBound, ...] = ()
    requests: Requests | None = None

    def noise_bound(self, keys: Mapping[str, str | None]) -> NoiseBound | None:
        """The bound whose match covers these identity keys (at most one can), else None."""
        return next((b for b in self.noise_bounds if b.matches(keys)), None)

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
        elif not isinstance(table[k], t) or (t in (int, _NUM) and isinstance(table[k], bool)):
            tname = "number" if t is _NUM else t.__name__
            problems.append(f"{where}: {k!r} must be {tname}, got {type(table[k]).__name__}")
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

    cadence = _parse_cadence(doc.get("cadence"), problems)
    noise = _parse_noise(doc.get("noise_filter"), {f.name: f for f in fields}, problems)
    requests = _parse_requests(doc.get("requests"), problems)

    if problems:
        raise RulesError(problems, name)
    return Rules(source_id=src["id"], base_url=src["base_url"], name=src.get("name"),
                 data_license=gov["data_license"], redistributable=gov["redistributable"],
                 drop_paths=drop, records=MappingProxyType(dict(rec)), identity=tuple(fields),
                 sha256=hashlib.sha256(raw).hexdigest(), cadence=cadence, noise_bounds=noise,
                 requests=requests)


def _parse_requests(t: Any, problems: list[str]) -> Requests | None:
    if t is None:
        return None
    if not _check_table("[requests]", t, _REQUESTS, problems):
        return None
    ok = True
    for k, need in (("detail", {"entity_id"}), ("range", {"entity_id", "sensor_id", "from", "to"})):
        v = t[k]
        names = set(_PLACEHOLDER.findall(v))
        if not v.startswith("/") or "://" in v:
            problems.append(f"[requests]: {k} must be a path under base_url, starting with /")
            ok = False
        if names != need:
            problems.append(f"[requests]: {k} must use exactly the placeholders "
                            f"{', '.join('{' + n + '}' for n in sorted(need))}")
            ok = False
    for k in ("range_max_seconds", "min_seconds_between_requests", "initial_lookback_seconds"):
        if isinstance(t[k], bool) or t[k] <= 0:
            problems.append(f"[requests]: {k} must be a positive number")
            ok = False
    if "row_cap" in t and t["row_cap"] <= 0:
        problems.append("[requests]: row_cap must be a positive number of rows")
        ok = False
    obs = t["range_observed_at"]
    if not obs or not all(isinstance(x, str) and x for x in obs):
        problems.append("[requests]: range_observed_at lists at least one field name")
        ok = False
    if not ok:
        return None
    return Requests(t["detail"], t["range"], float(t["range_max_seconds"]),
                    float(t["min_seconds_between_requests"]), float(t["initial_lookback_seconds"]),
                    tuple(obs), t["range_value"], t.get("row_cap"))


def _parse_cadence(t: Any, problems: list[str]) -> Cadence | None:
    if t is None:
        return None
    if not _check_table("[cadence]", t, _CADENCE, problems, hint=_NO_VALUE_BACKOFF):
        return None
    ok = True
    if t["mode"] not in CADENCE_MODES:
        problems.append(f"[cadence]: mode must be one of {', '.join(CADENCE_MODES)}")
        ok = False
    probe = t.get("dormant_probe", "per_sensor")
    if probe not in DORMANT_PROBES:
        problems.append(f"[cadence]: dormant_probe must be one of {', '.join(DORMANT_PROBES)}")
        ok = False
    iv, after, dorm = t["interval_seconds"], t["dormant_after_seconds"], t["dormant_interval_seconds"]
    if min(iv, after, dorm) <= 0:
        problems.append("[cadence]: intervals must be positive")
        ok = False
    elif not (iv <= after and iv <= dorm):
        problems.append("[cadence]: interval_seconds must not exceed dormant_after_seconds or "
                        "dormant_interval_seconds (dormancy can only slow polling down)")
        ok = False
    sweep = t.get("sweep_days", 0)
    if sweep < 0 or sweep == 1:
        problems.append("[cadence]: sweep_days is 0 (off) or at least 2 (the previous day is "
                        "recheck_previous_day's job)")
        ok = False
    return Cadence(t["mode"], float(iv), float(after), float(dorm), probe,
                   bool(t.get("recheck_previous_day", False)), int(sweep)) if ok else None


def _parse_noise(t: Any, fields: dict, problems: list[str]) -> tuple[NoiseBound, ...]:
    if t is None:
        return ()
    if not _check_table("[noise_filter]", t, _NOISE, problems, hint=_NO_VALUE_BACKOFF):
        return ()
    if t["mode"] not in NOISE_MODES:
        problems.append(f"[noise_filter]: mode must be one of {', '.join(NOISE_MODES)}")
    out: list[NoiseBound] = []
    field_sets = set()
    for i, b in enumerate(t["bound"]):
        where = f"[[noise_filter.bound]] #{i + 1}"
        if not _check_table(where, b, _BOUND, problems):
            continue
        match = {}
        for fname, keys in b["match"].items():
            f = fields.get(fname)
            if f is None:
                problems.append(f"{where}: match field {fname!r} is not an [identity] field")
                continue
            keys = [keys] if isinstance(keys, str) else keys
            if not isinstance(keys, list) or not keys or not all(isinstance(k, str) for k in keys):
                problems.append(f"{where}: match.{fname} must be a key or a non-empty list of keys")
                continue
            for k in keys:
                if (bad := _check_key(k, f.regime, f"match.{fname}")):
                    problems.append(f"{where}: {bad}")
            match[fname] = frozenset(keys)
        if not match:
            problems.append(f"{where}: match names no identity field")
            continue
        if b["bound"] <= 0:
            problems.append(f"{where}: bound must be positive")
        lo, hi = b.get("range_min"), b.get("range_max")
        if lo is not None and hi is not None and lo >= hi:
            problems.append(f"{where}: range_min must be below range_max")
        field_sets.add(frozenset(match))
        out.append(NoiseBound(MappingProxyType(match), float(b["bound"]), b["source"],
                              None if lo is None else float(lo), None if hi is None else float(hi)))
    if len(field_sets) > 1:
        problems.append("[noise_filter]: every bound must match on the same identity fields")
    else:
        for i in range(len(out)):
            for j in range(i + 1, len(out)):
                if all(out[i].match[f] & out[j].match[f] for f in out[i].match):
                    problems.append(f"[noise_filter]: bounds #{i + 1} and #{j + 1} both match some keys")
    return tuple(out)


def load_rules(path: str | Path) -> Rules:
    path = Path(path)
    return parse_rules(path.read_bytes(), name=path.name)
