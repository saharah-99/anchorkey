# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
The deadband filter a rules file's `[noise_filter]` table describes. Pure functions.

    bounds_for_sensors(rules, observations) -> {(entity_id, sensor_id): NoiseBound}
    deadband(readings, bound)               -> DeadbandResult

WHICH BOUND (Paper 3)
    A deadband keeps a reading only if it moved by more than the sensor can repeat. The right
    figure is the datasheet's repeatability (or, where none is given, the larger of its RMS noise
    and its output resolution). Absolute accuracy is the wrong figure: it is a fixed offset, so it
    says nothing about whether a step between two readings is real, and using it lets real
    changes of up to the full accuracy go unrecorded.

    The filter only pays when a sensor reports more finely than it can repeat. A sensor that
    reports in steps already as coarse as its noise keeps most of its readings.

FAILURE MODE: PINNED SENSORS
    A humidity sensor stuck at the top of its range reports the same value for days, which a
    deadband reads as perfect stability. Readings at or beyond the bound's range_min / range_max
    are counted and flagged, so a report can show them instead of counting them as savings.

MATCHING
    Bounds are chosen by identity keys (for example the natural keys of the sensor model and the
    unit), so the filter runs after identity is resolved: a typed "SDS 011" and "SDS011" get the
    same bound because they have the same key.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Iterable

from ..rules import NoiseBound, Rules

__all__ = ["DeadbandResult", "bounds_for_sensors", "deadband"]


@dataclass
class DeadbandResult:
    kept: list[dict] = field(default_factory=list)   # readings kept, each with its flags
    total: int = 0
    at_range_limit: int = 0                          # readings at or beyond range_min / range_max
    not_numeric: int = 0                             # kept as they are: nothing to compare

    @property
    def kept_share(self) -> float:
        return len(self.kept) / self.total if self.total else 0.0


def bounds_for_sensors(rules: Rules, observations: Iterable[dict]) -> dict[tuple, NoiseBound]:
    """Join identity observations (from pipeline.extract) to the rules' noise bounds.

    Sensor-scope observations give each sensor its keys; item-scope observations apply to every
    sensor of that item. A sensor whose keys match no bound gets no entry (no filtering).
    """
    if not rules.noise_bounds:
        return {}
    item_keys: dict = {}
    sensor_keys: dict = {}
    for o in observations:
        if o["sensor_id"] is None:
            item_keys.setdefault(o["entity_id"], {})[o["field"]] = o["key"]
        else:
            sensor_keys.setdefault((o["entity_id"], o["sensor_id"]), {})[o["field"]] = o["key"]
    out = {}
    for (entity, sensor), keys in sensor_keys.items():
        b = rules.noise_bound({**item_keys.get(entity, {}), **keys})
        if b is not None:
            out[(entity, sensor)] = b
    return out


def _number(v) -> float | None:
    """The reading as a finite number, else None. NaN and infinities are not numbers to compare:
    a NaN taken as the reference would make every later difference NaN, and NaN > bound is
    False, so every later reading would be dropped."""
    if isinstance(v, bool):
        return None
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    return x if math.isfinite(x) else None


def deadband(readings: Iterable[dict], bound: NoiseBound) -> DeadbandResult:
    """Keep a reading if it differs from the last kept one by more than bound.bound.

    `readings` are dicts with at least "value" (number or numeric string), in time order. The
    first numeric reading is always kept. Non-numeric values (including NaN and infinities) are
    kept and counted; they never move the reference value. Kept readings at a range limit carry the flag "at_range_limit".
    """
    res = DeadbandResult()
    last = None
    for r in readings:
        res.total += 1
        v = _number(r.get("value"))
        if v is None:
            res.not_numeric += 1
            res.kept.append({**r, "flags": ["not_numeric"]})
            continue
        at_limit = ((bound.range_max is not None and v >= bound.range_max)
                    or (bound.range_min is not None and v <= bound.range_min))
        res.at_range_limit += at_limit
        if last is None or abs(v - last) > bound.bound:
            res.kept.append({**r, "flags": ["at_range_limit"] if at_limit else []})
            last = v
    return res
