# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
Tests for the reference adapters (anchorkey.pipeline): three identity regimes through one engine.

The Smart Citizen and Sensor.Community responses here are SYNTHETIC. Both sources license their data
under the ODbL / DbCL, which asks for attribution and share-alike; this repository does not take
that on, so real responses never enter it. They copy the real shapes and the cases
that matter (aliases under one platform key, a key-versus-label conflict, a lookalike unit).

Promises:
  * REDACTION HAPPENS BEFORE STORAGE: declared fields are gone from the stored bytes; the manifest
    keeps the raw hash as an attestation and the stored hash as the verifiable one.
  * EACH REGIME DERIVES KEYS ITS OWN WAY, and nothing is merged: aliases are recorded under the
    platform key, conflicts and unseen codes are flagged for a person.
  * THE REPORT IS DETERMINISTIC: the order of items in a response does not change it.
"""

from __future__ import annotations

import copy
import hashlib
import json
from pathlib import Path

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from anchorkey.manifest import Attempt, Recorder, load_run, verify_run
from anchorkey.pipeline import extract, identity_report, load_source, redact, resolve, version_tokens
from anchorkey.rules import parse_rules

_CAPTURE = Path(__file__).resolve().parents[1] / "data" / "capture"
T0 = 1_796_000_000.0


def sc_device(i, slug, name, unit="°C", sensor=(4, "DHT22 - Temperature")):
    """A synthetic Smart Citizen device in the shape /v0/devices returns."""
    return {
        "id": i, "uuid": f"00000000-0000-0000-0000-{i:012d}", "name": f"Kit of person {i}",
        "description": "synthetic", "state": "has_published", "system_tags": ["outdoor"],
        "last_reading_at": "2026-12-01T10:00:00Z", "device_token": "[FILTERED]",
        "location": {"city": "Testville", "country_code": "ES", "latitude": 41.38879,
                     "longitude": 2.15899, "geohash": "sp3e3qe7"},
        "hardware": {"name": name, "type": "SCK", "version": "x", "slug": slug,
                     "last_status_message": "[FILTERED]"},
        "owner": {"id": 1000 + i, "username": f"person{i}", "url": "https://example.invalid/p",
                  "profile_picture": "https://example.invalid/p.png", "location": {"city": "Testville"}},
        "data": {"sensors": [{"id": sensor[0], "name": sensor[1], "unit": unit, "value": 21.5,
                              "last_reading_at": "2026-12-01T10:00:00Z", "uuid": "u"}]},
    }


SC_DEVICES = [
    sc_device(1, "sck:2,1", "SCK 2.1"),
    sc_device(2, "sck:2,1", "SmartCitizen Kit 2.1"),
    sc_device(3, "sck:2,1", "SCK 2.1 SFA30 and SCD30"),
    sc_device(4, "sck:2,2", "SmartCitizen Kit 2.2"),
    sc_device(5, "sck:2,2", "2.1 TwinAir #1"),                 # the key-versus-label conflict
    sc_device(6, "unknown", "Unknown"),
    sc_device(7, "sck:2,1", "SCK 2.1", unit="ºC"),             # U+00BA, not the degree sign
]
SC_BODY = json.dumps(SC_DEVICES).encode("utf-8")

OSM_BOX = {"_id": "box1", "name": "Balcony", "sensors": [
    {"_id": "s1", "sensorType": "SDS 011", "unit": "µg/m³", "title": "PM10",
     "lastMeasurement": {"createdAt": "2026-12-01T10:00:00.000Z", "value": "12.4"}},
    {"_id": "s2", "sensorType": "SDS011", "unit": "µg/m³", "title": "PM2.5",
     "lastMeasurement": {"createdAt": "2026-12-01T10:00:00.000Z", "value": "7.1"}},
    {"_id": "s3", "sensorType": "", "unit": "°C", "title": "Temperatur"},
]}

SCOM_RECORDS = [
    {"id": 1, "timestamp": "2026-12-08 06:49:32", "sampling_rate": None,
     "location": {"id": 10, "country": "DE", "latitude": "52.1", "longitude": "13.4",
                  "altitude": "40.0", "exact_location": 0, "indoor": 0},
     "sensor": {"id": 107, "pin": "1", "sensor_type": {"id": 14, "name": "SDS011", "manufacturer": "Nova Fitness"}},
     "sensordatavalues": [{"id": 1, "value": "5.10", "value_type": "P1"},
                          {"id": 2, "value": "3.20", "value_type": "P2"}]},
    {"id": 2, "timestamp": "2026-12-08 06:50:01", "sampling_rate": None,
     "location": {"id": 11, "country": "DE", "latitude": "52.2", "longitude": "13.5",
                  "altitude": "41.0", "exact_location": 0, "indoor": 0},
     "sensor": {"id": 108, "pin": "11", "sensor_type": {"id": 17, "name": "BME280", "manufacturer": "Bosch"}},
     "sensordatavalues": [{"id": 3, "value": "4.5", "value_type": "temperature"}]},
]


# --------------------------------------------------------------------------- #
# Redaction.
# --------------------------------------------------------------------------- #
def test_redaction_removes_declared_fields_and_keeps_identity():
    rules = load_source("smartcitizen")
    stored, applied = redact(SC_BODY, rules)
    assert applied == list(rules.drop_paths)
    for leaked in (b"person1", b"owner", b"device_token", b"41.38879", b"sp3e3qe7", b"Kit of person"):
        assert leaked not in stored
    doc = json.loads(stored)
    assert doc[0]["hardware"] == {"name": "SCK 2.1", "type": "SCK", "version": "x", "slug": "sck:2,1"}
    assert doc[0]["location"] == {"city": "Testville", "country_code": "ES"}
    assert extract(stored, rules).observations == extract(SC_BODY, rules).observations


def test_redaction_is_deterministic_and_leaves_public_domain_untouched():
    rules = load_source("smartcitizen")
    assert redact(SC_BODY, rules)[0] == redact(json.dumps(SC_DEVICES, indent=4).encode(), rules)[0]
    osm = json.dumps(OSM_BOX).encode()
    stored, applied = redact(osm, load_source("opensensemap"))
    assert stored is osm and applied == []


def test_opensensemap_account_fields_are_removed_and_absent_ones_change_nothing():
    """Since its migration a box detail carries the owner's account id; it is dropped. A response
    without those fields is stored byte for byte as received."""
    rules = load_source("opensensemap")
    box = dict(OSM_BOX, user={"id": "a" * 24}, userId="a" * 24, integrations={"mqtt": {"enabled": False}})
    raw = json.dumps(box).encode()
    stored, applied = redact(raw, rules)
    assert applied == ["user", "userId", "integrations"] and b"a" * 24 not in stored
    assert extract(stored, rules) == extract(raw, rules)
    partial = json.dumps(dict(OSM_BOX, userId="b" * 24)).encode()
    assert redact(partial, rules)[1] == ["userId"]


def test_two_hashes_in_the_manifest(tmp_path):
    """D-033: the raw hash is computed in memory and recorded; only the redacted copy is stored,
    and it is the one verify_run checks."""
    rules = load_source("smartcitizen")
    stored, applied = redact(SC_BODY, rules)
    rec = Recorder(tmp_path, "test", source={"id": rules.source_id}, tool={}, pace=1.1,
                   clock=lambda: T0, run_id="r")
    line = rec.record("https://api.smartcitizen.me/v0/devices", "list",
                      [Attempt(T0, T0 + 1, 200, {}, SC_BODY)], stored_body=stored, redaction=applied)
    rec.checkpoint()
    assert line["raw_sha256"] == hashlib.sha256(SC_BODY).hexdigest() != line["stored_sha256"]
    assert line["raw_bytes"] == len(SC_BODY) and line["redaction"] == applied
    on_disk = (rec.dir / line["stored_path"]).read_bytes()
    assert on_disk == stored and b"person1" not in on_disk
    assert verify_run(rec.dir) == []


# --------------------------------------------------------------------------- #
# platform_keyed: Smart Citizen.
# --------------------------------------------------------------------------- #
def test_platform_key_anchors_identity_and_names_are_aliases():
    rep = identity_report(extract(redact(SC_BODY, load_source("smartcitizen"))[0],
                                  load_source("smartcitizen")).observations)
    hw = rep["hardware"]
    assert hw["status"] == {"conflict": 1, "missing": 1, "ok": 5}
    assert hw["labels_by_key"] == {
        "sck:2,1": {"SCK 2.1": 2, "SCK 2.1 SFA30 and SCD30": 1, "SmartCitizen Kit 2.1": 1},
        "sck:2,2": {"2.1 TwinAir #1": 1, "SmartCitizen Kit 2.2": 1}}
    assert hw["distinct_keys"] == 2                   # three names did not make three kits
    assert hw["conflicts"] == [("sck:2,2", "2.1 TwinAir #1")]
    assert hw["keys_with_several_labels"] == ["sck:2,1", "sck:2,2"]


def test_lookalike_unit_stays_a_separate_key_and_is_not_proposed():
    """'ºC' (U+00BA) and '°C' are different keys; normalization cannot merge them, and at two
    characters they fall below the review queue's length floor, so no pair is proposed either.
    A blind spot worth knowing about: such units need a curated list, not string distance."""
    rep = identity_report(extract(SC_BODY, load_source("smartcitizen")).observations)
    assert rep["unit"]["distinct_keys"] == 2 and rep["unit"]["spelling_families"] == {}
    assert rep["unit"]["review_pairs"] == []


def test_platform_keys_are_kept_verbatim():
    """A platform code is not a typed string: case and separators are part of it. A real slug,
    `sck:XIAO-ESP32S3-SEN55`, would become `sck:xiaoesp32s3sen55` under typed-string
    normalization. Only invisible characters and outer spaces are removed."""
    rules = load_source("smartcitizen")
    body = json.dumps([sc_device(1, "sck:XIAO-ESP32S3-SEN55", "SmartCitizen Kit XIAO-ESP32S3-SEN55"),
                       sc_device(2, " sck:2,1​", "SCK 2.1")]).encode()
    hw = [o["key"] for o in extract(body, rules).observations if o["field"] == "hardware"]
    assert hw == ["sck:XIAO-ESP32S3-SEN55", "sck:2,1"]


@pytest.mark.parametrize("s, tokens", [
    ("sck:2,1", {(2, 1)}), ("SCK 2.1 SFA30 and SCD30", {(2, 1)}), ("2.1 TwinAir #1", {(2, 1)}),
    ("Smart Citizen Kit v2.2", {(2, 2)}), ("sck:2,0,1:decode", {(2, 0)}), ("iSCAPE Citizen Kit", set()),
    ("PM2.5", {(2, 5)}), (None, set()),
])
def test_version_tokens(s, tokens):
    assert version_tokens(s) == tokens


def test_version_check_can_flag_a_different_version_namespace():
    """A known false positive, kept visible: a project slug versions the project, the name versions
    the kit. It costs one review item; nothing is merged or split."""
    rules = load_source("smartcitizen")
    body = json.dumps([sc_device(1, "ms:0,4", "Smart Citizen Kit 1.5 Expanded")]).encode()
    assert identity_report(extract(body, rules).observations)["hardware"]["conflicts"] == \
        [("ms:0,4", "Smart Citizen Kit 1.5 Expanded")]


def test_platform_sensor_catalogue_ids_are_keys():
    obs = [o for o in extract(SC_BODY, load_source("smartcitizen")).observations if o["field"] == "sensor"]
    assert {(o["key"], o["label"]) for o in obs} == {("4", "DHT22 - Temperature")}
    assert {o["entity_id"] for o in obs} == {str(d["id"]) for d in SC_DEVICES}


# --------------------------------------------------------------------------- #
# user_typed: openSenseMap.
# --------------------------------------------------------------------------- #
def test_user_typed_spellings_collapse_and_missing_has_no_key():
    out = extract(json.dumps(OSM_BOX).encode(), load_source("opensensemap"))
    model = [o for o in out.observations if o["field"] == "sensor_model"]
    assert [(o["raw"], o["key"], o["status"]) for o in model] == [
        ("SDS 011", "sds011", "ok"), ("SDS011", "sds011", "ok"), ("", None, "missing")]
    assert identity_report(out.observations)["sensor_model"]["spelling_families"] == \
        {"sds011": ["SDS 011", "SDS011"]}
    assert out.readings[0] == {"source": "opensensemap", "entity_id": "box1", "sensor_id": "s1",
                               "observed_at": "2026-12-01T10:00:00.000Z", "value": "12.4"}
    assert out.readings[2]["observed_at"] is None          # no lastMeasurement: no invented time


def test_a_list_response_and_a_detail_response_read_the_same():
    rules = load_source("opensensemap")
    one = extract(json.dumps(OSM_BOX).encode(), rules)
    many = extract(json.dumps([OSM_BOX]).encode(), rules)
    assert one == many


# --------------------------------------------------------------------------- #
# curated: Sensor.Community.
# --------------------------------------------------------------------------- #
def test_curated_codes_and_item_timestamps():
    rules = load_source("sensor_community")
    stored, _ = redact(json.dumps(SCOM_RECORDS).encode(), rules)
    assert b"latitude" not in stored and b"altitude" not in stored and b'"country":"DE"' in stored
    out = extract(stored, rules)
    rep = identity_report(out.observations)
    assert rep["sensor_type"]["labels_by_key"] == {"14": {"SDS011": 1}, "17": {"BME280": 1}}
    assert rep["sensor_type"]["keys_with_several_labels"] == [] and rep["sensor_type"]["unseen"] == []
    assert [(r["sensor_id"], r["observed_at"]) for r in out.readings] == [
        ("P1", "2026-12-08 06:49:32"), ("P2", "2026-12-08 06:49:32"), ("temperature", "2026-12-08 06:50:01")]


def test_curated_code_outside_the_vocabulary_is_flagged():
    text = load_source.__globals__["resources"].files("anchorkey.pipeline").joinpath(
        "sources", "sensor_community.toml").read_text(encoding="utf-8")
    text = text.replace('label = "sensor.sensor_type.name"',
                        'label = "sensor.sensor_type.name"\nvocabulary = ["14"]')
    rules = parse_rules(text)
    rep = identity_report(extract(json.dumps(SCOM_RECORDS).encode(), rules).observations)
    assert rep["sensor_type"]["unseen"] == ["17"] and rep["sensor_type"]["status"] == {"ok": 1, "unseen": 1}


def test_a_code_with_two_names_is_visible():
    recs = copy.deepcopy(SCOM_RECORDS)
    recs[1]["sensor"]["sensor_type"] = {"id": 14, "name": "SDS-011", "manufacturer": "Nova Fitness"}
    rep = identity_report(extract(json.dumps(recs).encode(), load_source("sensor_community")).observations)
    assert rep["sensor_type"]["keys_with_several_labels"] == ["14"]


# --------------------------------------------------------------------------- #
# Paths and determinism.
# --------------------------------------------------------------------------- #
def test_resolve():
    doc = {"a": {"b": {"c": 1}}, "l": [1]}
    assert resolve(doc, "a.b.c") == 1 and resolve(doc, "") is doc
    assert resolve(doc, "a.x.c") is None and resolve(doc, "l.0") is None


@settings(max_examples=60, deadline=None)
@given(st.permutations(range(len(SC_DEVICES))))
def test_report_does_not_depend_on_item_order(order):
    rules = load_source("smartcitizen")
    shuffled = json.dumps([SC_DEVICES[i] for i in order]).encode()
    assert identity_report(extract(shuffled, rules).observations) == \
        identity_report(extract(SC_BODY, rules).observations)


# --------------------------------------------------------------------------- #
# Real data, when the held capture folder is present.
# --------------------------------------------------------------------------- #
_COHORT = _CAPTURE / "step_a" / "cohort" / "20261206T204351Z-199cc7a3"


@pytest.mark.skipif(not _COHORT.is_dir(), reason="data/capture/ is held until Paper 3 ships")
def test_opensensemap_cohort_identity_report():
    """200 boxes from the step-a cohort: typed sensor names drift; normalization collapses
    84 spellings to 76 keys and proposes 21 pairs for a person, merging none of them."""
    assert verify_run(_COHORT) == []
    rules = load_source("opensensemap")
    obs = []
    for f in sorted(_COHORT.glob("*_detail.json")):
        obs += extract(f.read_bytes(), rules).observations
    rep = identity_report(obs)["sensor_model"]
    assert (rep["distinct_raw"], rep["distinct_keys"], len(rep["spelling_families"]),
            len(rep["review_pairs"])) == (84, 76, 8, 21)
    assert rep["spelling_families"]["sds011"] == ["SDS 011", "SDS011"]


# --------------------------------------------------------------------------- #
# K3: the channel title is read as a label of the typed model (D-075, D-102).
# --------------------------------------------------------------------------- #
def _titles(*titles):
    box = {"_id": "box1", "sensors": [{"_id": f"s{i}", "sensorType": "SDS011", "unit": "µg/m³", **t}
                                      for i, t in enumerate(titles)]}
    return [o for o in extract(json.dumps(box).encode(), load_source("opensensemap")).observations
            if o["field"] == "sensor_model"]


def test_the_title_is_the_label_of_the_typed_model_and_never_a_key():
    pm10 = _titles({"title": "PM10"})
    assert [(o["key"], o["label"], o["label_raw"]) for o in pm10] == [("sds011", "PM10", "PM10")]


def test_blank_or_missing_titles_are_no_label():
    obs = _titles({"title": ""}, {"title": "   "}, {}, {"title": None})
    assert [o["label"] for o in obs] == [None, None, None, None]
    assert [o["label_raw"] for o in obs] == ["", "   ", None, None]


def test_invisible_characters_are_cleaned_from_titles_and_the_raw_title_is_kept(tmp_path):
    from anchorkey.labels import Ledger, append, load
    from anchorkey.pipeline.sink import write_identity
    obs = _titles({"title": "﻿PM2.5​"}, {"title": "PM\r\n10\t"}, {"title": "​"})
    assert [o["label"] for o in obs] == ["PM2.5", "PM  10", None]
    assert obs[0]["label_raw"] == "﻿PM2.5​"
    write_identity(tmp_path, obs)
    stored = [json.loads(l) for l in (tmp_path / "identity/opensensemap/box1.jsonl").read_text("utf-8").splitlines()]
    assert {(s["label"], s["label_raw"]) for s in stored} == {
        ("PM2.5", "﻿PM2.5​"), ("PM  10", "PM\r\n10\t"), (None, "​")}
    # Every cleaned title can be named in a verdict exactly as observed.
    led = tmp_path / "labels.jsonl"
    for o in obs:
        if o["label"]:
            append(led, {"source": "opensensemap", "action": "is_entity", "regime": "user_typed",
                         "key": "sds011", "label": o["label"], "entity_id": "box1",
                         "evidence": "https://example.invalid/datasheet"},
                   recorded_at="2026-12-14T00:00:00Z")
    assert len(load(led).entries) == 2


def test_label_is_allowed_on_user_typed_and_its_path_is_checked():
    from anchorkey.rules import RulesError
    base = load_source("opensensemap")
    assert base.field("sensor_model").label == "title" and base.field("unit").label is None
    text = (Path(__file__).resolve().parents[1] / "src/anchorkey/pipeline/sources/opensensemap.toml").read_text("utf-8")
    with pytest.raises(RulesError, match="label"):
        parse_rules(text.replace('label = "title"', 'label = "ti tle"'))
