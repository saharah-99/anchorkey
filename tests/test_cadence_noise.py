# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
Tests for the `[cadence]` and `[noise_filter]` rules tables and their pipeline functions.

Promises:
  * THE SCHEDULE REACTS ONLY TO WHETHER SOMETHING NEW ARRIVED: there is no key for value-driven
    back-off, and dormancy can only slow polling down.
  * A DEADBAND IS MATCHED ON IDENTITY KEYS: two spellings with one key get one bound; overlapping
    bounds are a load error.
  * PINNED READINGS ARE COUNTED, NOT HIDDEN.
  * SPEC AND ANALYSIS CANNOT DRIFT: when the held capture is present, `replay` makes exactly the
    polls the Paper 3 analysis script made.
"""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from anchorkey.pipeline import extract, load_source
from anchorkey.pipeline.cadence import is_dormant, next_interval, replay
from anchorkey.pipeline.noise import bounds_for_sensors, deadband
from anchorkey.rules import Cadence, NoiseBound, RulesError, parse_rules

_CAPTURE = Path(__file__).resolve().parents[1] / "data" / "capture"

BASE = """
schema_version = 1
[source]
id = "demo"
base_url = "https://example.invalid"
[governance]
data_license = "ODC-PDDL-1.0"
redistributable = true
drop_paths = []
[records]
items = ""
entity_id = "_id"
sensors = "sensors"
sensor_id = "_id"
observed_at = "at"
value = "value"
[identity.sensor_model]
regime = "user_typed"
scope = "sensor"
path = "sensorType"
[identity.unit]
regime = "user_typed"
scope = "sensor"
path = "unit"
"""
CADENCE = """
[cadence]
mode = "range_catchup"
interval_seconds = 3600
dormant_after_seconds = 3600
dormant_interval_seconds = 21600
"""
NOISE = """
[noise_filter]
mode = "deadband"
[[noise_filter.bound]]
match = { sensor_model = "sds011", unit = "μg/m3" }
bound = 0.3
range_max = 999.9
source = "datasheet"
"""


def errors(text: str) -> list[str]:
    with pytest.raises(RulesError) as e:
        parse_rules(text)
    return e.value.problems


# --------------------------------------------------------------------------- #
# [cadence]
# --------------------------------------------------------------------------- #
def test_cadence_loads_and_is_optional():
    assert parse_rules(BASE).cadence is None
    c = parse_rules(BASE + CADENCE).cadence
    assert c == Cadence("range_catchup", 3600.0, 3600.0, 21600.0, "per_sensor")


@pytest.mark.parametrize("line", ["backoff_on_unchanged_values = true", "value_threshold = 0.5",
                                  "adaptive = true"])
def test_no_value_driven_backoff_can_be_expressed(line):
    probs = errors(BASE + CADENCE + line + "\n")
    assert any("unknown key" in p and "never by their values" in p for p in probs), probs


@pytest.mark.parametrize("change, expect", [
    (('mode = "range_catchup"', 'mode = "fastest"'), "mode must be one of"),
    (("interval_seconds = 3600", "interval_seconds = 0"), "positive"),
    (("dormant_interval_seconds = 21600", "dormant_interval_seconds = 600"), "can only slow polling down"),
    (("dormant_after_seconds = 3600", "dormant_after_seconds = 60"), "can only slow polling down"),
    (("interval_seconds = 3600", "interval_seconds = true"), "must be number"),
    (("interval_seconds = 3600", 'interval_seconds = 3600\ndormant_probe = "per_city"'), "dormant_probe"),
    (("interval_seconds = 3600", "interval_seconds = 3600\nsweep_days = 1"), "sweep_days"),
    (("interval_seconds = 3600", "interval_seconds = 3600\nsweep_days = 7.5"), "must be int"),
    (("interval_seconds = 3600", 'interval_seconds = 3600\nrecheck_previous_day = "yes"'), "must be bool"),
])
def test_cadence_validation(change, expect):
    probs = errors(BASE + CADENCE.replace(*change))
    assert any(expect in p for p in probs), probs


C = Cadence("range_catchup", 3600.0, 3600.0, 21600.0)


def test_next_interval_backs_off_only_on_silence():
    assert next_interval(C, now=1000, last_new_at=1000) == 3600
    assert next_interval(C, now=1000 + 3599, last_new_at=1000) == 3600
    assert next_interval(C, now=1000 + 3600, last_new_at=1000) == 21600
    assert is_dormant(C, 10_000, 0) and not is_dormant(C, 100, 0)
    with pytest.raises(ValueError, match="future"):
        next_interval(C, now=0, last_new_at=10)


def test_replay_hourly_then_dormant_then_awake():
    # Readings every 150 s for 3 h, silence for 12 h, then readings again for 2 h.
    t = [i * 150.0 for i in range(72)] + [54_000 + i * 150.0 for i in range(48)]
    polls = replay(C, t, 0, 70_000)
    gaps = [b - a for a, b in zip([0.0] + polls, polls)]
    assert gaps[:4] == [3600] * 4                    # active: hourly
    assert 21600 in gaps                             # dormant: every 6 h
    assert any(p >= 54_000 for p in polls)           # it notices the wake-up...
    first_after = min(p for p in polls if p >= 54_000)
    assert first_after - 54_000 <= 21600             # ...within one dormant interval


@settings(max_examples=200, deadline=None)
@given(st.lists(st.floats(0, 200_000, allow_nan=False), max_size=60), st.integers(60, 7200))
def test_replay_polls_are_spaced_by_the_two_intervals_only(times, iv):
    c = Cadence("range_catchup", float(iv), float(iv), float(iv * 6))
    polls = replay(c, times, 0, 200_000)
    gaps = {round(b - a, 6) for a, b in zip([0.0] + polls, polls)}
    assert gaps <= {float(iv), float(iv * 6)}
    assert polls == sorted(polls) and all(0 < p < 200_000 for p in polls)


# --------------------------------------------------------------------------- #
# [noise_filter]
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("bound, expect", [
    ('match = { sensor_model = "SDS011", unit = "%" }', "not a natural key"),
    ('match = { sensor = "sds011" }', "not an [identity] field"),
    ('match = { sensor_model = [] }', "non-empty list"),
])
def test_bound_match_validation(bound, expect):
    text = BASE + NOISE.replace('match = { sensor_model = "sds011", unit = "μg/m3" }', bound)
    assert any(expect in p for p in errors(text)), errors(text)


def test_bounds_must_not_overlap_or_mix_fields():
    dup = NOISE + '[[noise_filter.bound]]\nmatch = { sensor_model = ["sds011", "pms5003"], unit = "μg/m3" }\nbound = 1\nsource = "x"\n'
    assert any("both match some keys" in p for p in errors(BASE + dup))
    mixed = NOISE + '[[noise_filter.bound]]\nmatch = { sensor_model = "bme280" }\nbound = 1\nsource = "x"\n'
    assert any("same identity fields" in p for p in errors(BASE + mixed))
    bad = NOISE.replace("bound = 0.3", "bound = -1")
    assert any("positive" in p for p in errors(BASE + bad))


def test_noise_filter_has_no_value_backoff_key_either():
    probs = errors(BASE + NOISE.replace('mode = "deadband"', 'mode = "deadband"\nadaptive_polling = true'))
    assert any("unknown key 'adaptive_polling'" in p for p in probs)


B = NoiseBound({"sensor_model": frozenset({"x"})}, 1.0, "test", range_max=99.9)


def test_deadband_keeps_moves_larger_than_the_bound():
    vals = [50, 50.5, 51.2, 51.0, 49.9, 52.4, "n/a", 52.5]
    res = deadband([{"value": v} for v in vals], B)
    # 50.5 and 51.0 are within 1 of the last kept value; 49.9 is 1.3 below 51.2; 52.5 is 0.1 above 52.4.
    assert [r["value"] for r in res.kept] == [50, 51.2, 49.9, 52.4, "n/a"]
    assert res.total == 8 and res.not_numeric == 1
    assert res.kept[-1]["flags"] == ["not_numeric"]


@pytest.mark.parametrize("bad", [float("nan"), "nan", "NaN", float("inf"), "-inf", "Infinity"])
def test_non_finite_values_are_not_numeric_and_never_become_the_reference(bad):
    # A leading NaN used to become the reference: |v - nan| > bound is False, so every later
    # reading was dropped.
    res = deadband([{"value": bad}, {"value": 10}, {"value": 20}, {"value": 30}], B)
    assert [r["value"] for r in res.kept if r["flags"] != ["not_numeric"]] == [10, 20, 30]
    assert res.not_numeric == 1 and res.total == 4
    mid = deadband([{"value": 10}, {"value": bad}, {"value": 10.5}, {"value": 12}], B)
    assert [r["value"] for r in mid.kept if r["flags"] != ["not_numeric"]] == [10, 12]


def test_pinned_readings_are_counted_and_flagged():
    res = deadband([{"value": "99.90"}] * 50 + [{"value": "80.0"}], B)
    assert res.at_range_limit == 50 and len(res.kept) == 2
    assert res.kept[0]["flags"] == ["at_range_limit"] and res.kept[1]["flags"] == []


def test_bounds_join_on_identity_keys_not_strings():
    rules = parse_rules(BASE + NOISE)
    body = json.dumps({"_id": "b1", "sensors": [
        {"_id": "s1", "sensorType": "SDS 011", "unit": "µg/m³"},      # micro sign, spaced name
        {"_id": "s2", "sensorType": "SDS011", "unit": "μg/m³"},       # Greek mu
        {"_id": "s3", "sensorType": "BME280", "unit": "°C"}]}).encode()
    got = bounds_for_sensors(rules, extract(body, rules).observations)
    assert set(got) == {("b1", "s1"), ("b1", "s2")}
    assert got[("b1", "s1")].bound == 0.3


def test_bundled_opensensemap_rules_carry_the_agreed_settings():
    r = load_source("opensensemap")
    assert r.cadence == Cadence("range_catchup", 3600.0, 3600.0, 21600.0, "per_box",
                                recheck_previous_day=True, sweep_days=7)
    assert r.noise_bound({"sensor_model": "dht22", "unit": "%"}).range_max == 99.9
    assert r.noise_bound({"sensor_model": "bme280", "unit": "hpa"}).bound == pytest.approx(0.013)
    assert all(b.source for b in r.noise_bounds)


def test_the_hdc1080_is_flagged_at_the_highest_reading_it_can_give():
    b = load_source("opensensemap").noise_bound({"sensor_model": "hdc1080", "unit": "%"})
    assert round(65532 / 65536 * 100, 2) == b.range_max == 99.99
    got = deadband([{"value": v} for v in (99.98, 99.99, 100.0)], b)
    assert got.at_range_limit == 2


@pytest.mark.parametrize("model, typed, meant, limit", [
    ("SDS011", "µg/cm³", "µg/m³", 999.9),
    ("SDS011", "um", "µg/m³", 999.9),
    ("BME280", "%RF", "%", 100),
    ("DHT22", "%RH", "%", 99.9),
])
def test_bundled_rules_read_mistyped_units_as_the_units_the_part_has(model, typed, meant, limit):
    r = load_source("opensensemap")
    body = json.dumps({"_id": "b1", "sensors": [
        {"_id": "typed", "sensorType": model, "unit": typed},
        {"_id": "meant", "sensorType": model, "unit": meant},
        {"_id": "other", "sensorType": "HDC1080", "unit": typed}]}).encode()
    got = bounds_for_sensors(r, extract(body, r).observations)
    assert set(got) == {("b1", "typed"), ("b1", "meant")}        # only on the part it was decided for
    assert got[("b1", "typed")] == got[("b1", "meant")]
    stuck = deadband([{"value": limit}] * 3, got[("b1", "typed")])
    assert stuck.at_range_limit == 3 and len(stuck.kept) == 1    # a channel stuck at the top is flagged


@pytest.mark.parametrize("model, unit, lo, hi", [
    ("bme280", "°c", -40, 85), ("bme280", "pa", 30000, 110000), ("bme280", "hpa", 300, 1100), ("bme280", "%", 0, 100),
    ("hdc1080", "°c", -40, 125), ("hdc1080", "%", 0, 99.99),
    ("dht22", "°c", -40, 80), ("dht22", "%", 0, 99.9),
    ("dps310", "hpa", 300, 1200), ("dps310", "mbar", 300, 1200),
    ("ds18b20", "°c", -55, 125), ("am2315", "°c", -40, 125), ("am2315", "%", 0, 99.9),
])
def test_readings_at_either_end_of_a_parts_range_are_flagged(model, unit, lo, hi):
    b = load_source("opensensemap").noise_bound({"sensor_model": model, "unit": unit})
    assert (b.range_min, b.range_max) == (lo, hi)
    got = deadband([{"value": v} for v in (lo - 1, lo, (lo + hi) / 2, hi, hi + 1)], b)
    assert got.at_range_limit == 4


def test_zero_dust_is_clean_air_not_a_limit():
    b = load_source("opensensemap").noise_bound({"sensor_model": "sds011", "unit": "μg/m3"})
    assert deadband([{"value": 0.0}], b).at_range_limit == 0


# --------------------------------------------------------------------------- #
# The Paper 3 analysis and the package agree (held capture only).
# --------------------------------------------------------------------------- #
@pytest.mark.skipif(not (_CAPTURE / "analyse_step_e.py").is_file(),
                    reason="data/capture/ is held until Paper 3 ships")
def test_replay_matches_the_paper3_analysis():
    spec = importlib.util.spec_from_file_location("analyse_step_e", _CAPTURE / "analyse_step_e.py")
    a = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(a)
    boxes = a.load()
    c = load_source("opensensemap").cadence
    n = 0
    for sensors in boxes.values():
        for t in sensors.values():
            ours = replay(c, t, a.W0, a.W1)
            theirs = a.rc_policy_polls(t, c.interval_seconds, c.dormant_after_seconds,
                                       c.dormant_interval_seconds)
            assert ours + [a.W1] == theirs          # the analysis adds a final catch-up at W1
            n += 1
    assert n == 335
