# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
Tests for the rules validator (anchorkey.rules).

The promise: a rules file is closed. Every key is known, every regime has exactly its own fields,
and nothing that looks like a similarity merge can load. Redaction can never remove a field that
identity depends on. A bad file reports every problem, not just the first.
"""

from __future__ import annotations

import pytest

from anchorkey.pipeline import load_source, source_ids
from anchorkey.rules import RulesError, parse_rules

BASE = """
schema_version = 1
[source]
id = "demo"
base_url = "https://example.invalid"
[governance]
data_license = "UNSTATED"
redistributable = false
drop_paths = ["owner"]
[records]
items = ""
entity_id = "id"
sensors = "sensors"
sensor_id = "id"
observed_at = "at"
value = "value"
"""
PLATFORM = """
[identity.hardware]
regime = "platform_keyed"
key = "hardware.slug"
label = "hardware.name"
"""


def errors(text: str) -> list[str]:
    with pytest.raises(RulesError) as e:
        parse_rules(text)
    return e.value.problems


def test_bundled_sources_load():
    assert source_ids() == ["opensensemap", "sensor_community", "smartcitizen"]
    regimes = {s: {f.regime for f in load_source(s).identity} for s in source_ids()}
    assert regimes == {"opensensemap": {"user_typed"}, "smartcitizen": {"platform_keyed", "user_typed"},
                       "sensor_community": {"curated"}}
    assert load_source("smartcitizen").sha256 == load_source("smartcitizen").sha256


def test_minimal_file_loads():
    r = parse_rules(BASE + PLATFORM)
    f = r.field("hardware")
    assert (f.regime, f.scope, f.key, f.label, f.conflict_check) == \
        ("platform_keyed", "item", "hardware.slug", "hardware.name", "none")


@pytest.mark.parametrize("line", ["fuzzy_threshold = 0.9", "auto_merge = true",
                                  "max_merge_distance = 2", "similarity = \"jaro\""])
def test_no_similarity_merge_can_be_expressed(line):
    probs = errors(BASE + PLATFORM + line + "\n")
    assert any("unknown key" in p and "cannot merge by similarity" in p for p in probs), probs


def test_unknown_top_level_table_is_an_error():
    assert any("unknown key 'merge'" in p for p in errors(BASE + PLATFORM + "[merge]\nall = true\n"))


@pytest.mark.parametrize("table, expect", [
    ('[identity.x]\nregime = "user_typed"\nkey = "a"\n', "unknown key 'key'"),
    ('[identity.x]\nregime = "user_typed"\n', "missing 'path'"),
    ('[identity.x]\nregime = "platform_keyed"\nkey = "a"\n', "missing 'label'"),
    ('[identity.x]\nregime = "curated"\npath = "a"\n', "unknown key 'path'"),
    ('[identity.x]\nregime = "free_text"\npath = "a"\n', "regime must be one of"),
    ('[identity.x]\nregime = "user_typed"\npath = "a"\nscope = "box"\n', "scope must be one of"),
    ('[identity.x]\nregime = "user_typed"\npath = "sensors[].unit"\n', "not a dotted path"),
    ('[identity.x]\nregime = "curated"\nkey = "a"\nvocabulary = []\n', "lists at least one code"),
    ('[identity.x]\nregime = "platform_keyed"\nkey = "a"\nlabel = "b"\nconflict_check = "fuzzy"\n',
     "conflict_check must be one of"),
    ('[identity.X]\nregime = "user_typed"\npath = "a"\n', "snake_case"),
])
def test_each_regime_takes_exactly_its_own_fields(table, expect):
    assert any(expect in p for p in errors(BASE + table)), errors(BASE + table)


def test_sensor_scope_needs_sensors():
    text = BASE.replace('sensors = "sensors"\nsensor_id = "id"\n', "") + \
        '[identity.u]\nregime = "user_typed"\nscope = "sensor"\npath = "unit"\n'
    assert any('needs [records] sensors' in p for p in errors(text))


@pytest.mark.parametrize("drop, owner", [
    ("hardware", "identity.hardware"), ("hardware.slug", "identity.hardware"),
    ("sensors", "records.sensors"), ("id", "records.entity_id"), ("sensors.value", "records.value"),
])
def test_redaction_cannot_remove_what_identity_needs(drop, owner):
    probs = errors(BASE.replace('drop_paths = ["owner"]', f'drop_paths = ["{drop}"]') + PLATFORM)
    assert any("would remove " + owner in p for p in probs), probs


def test_every_problem_is_reported():
    text = BASE.replace('id = "demo"', 'id = "Demo Source"').replace("redistributable = false",
                                                                    'redistributable = "no"') + \
        '[identity.x]\nregime = "user_typed"\npath = "a"\nthreshold = 1\n'
    assert len(errors(text)) >= 3


@pytest.mark.parametrize("text, expect", [
    ("﻿" + BASE + PLATFORM, "byte-order mark"),
    (BASE + PLATFORM + "[identity.y\n", "not valid TOML"),
    (BASE.replace("schema_version = 1", "schema_version = 2") + PLATFORM, "schema_version 2"),
    (BASE, "missing 'identity'"),
    (BASE + "[identity]\n", "at least one field"),
    (BASE.replace('base_url = "https://example.invalid"', 'base_url = "ftp://x"') + PLATFORM, "http(s)"),
    (BASE.replace('sensor_id = "id"\n', "") + PLATFORM, "sensors and sensor_id go together"),
    (BASE.replace('value = "value"', 'value = "value"\nobserved_at_scope = "box"') + PLATFORM,
     "observed_at_scope"),
])
def test_file_level_errors(text, expect):
    raw = text.encode("utf-8")
    with pytest.raises(RulesError) as e:
        parse_rules(raw)
    assert any(expect in p for p in e.value.problems), e.value.problems
