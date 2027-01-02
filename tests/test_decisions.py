# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
Tests for recording the review page's decisions (pipeline.decisions, `anchorkey labels record`).

Promises:
  * AN ITEM IS WRITTEN WHOLE OR NOT AT ALL, with one recorded_at.
  * EACH CHANNEL CAN BE WITHDRAWN ALONE: one batch per channel; a line with a wider scope keeps its
    item in one batch.
  * A REFUSED ITEM WRITES NOTHING, with the ledger's own message; the other items are recorded.
  * DEFERRED ITEMS RECORD NOTHING; RULES CHANGES ARE PRINTED AS EDITS, NEVER WRITTEN.
  * THE WHY IS KEPT: CORRECTION or CHANGE, justification and evidence date go into the line's note.
  * recorded_at COMES FROM A CHECKED CLOCK, and a dry run touches nothing.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from anchorkey import labels
from anchorkey.cli import main
from anchorkey.pipeline import load_source, transport
from anchorkey.pipeline.decisions import record

RULES = load_source("opensensemap")
EV = "https://example.invalid/datasheet"
T = "2026-12-14T08:00:00Z"


def line(action, key, **kw):
    return {"source": "opensensemap", "action": action, "regime": "user_typed", "key": key, "evidence": EV,
            "evidence_grade": "High", **kw}


def doc(items=(), rules_changes=(), deferred=()):
    return {"format": "anchorkey-decisions/1", "source": "opensensemap", "items": list(items),
            "rules_changes": list(rules_changes), "deferred": list(deferred)}


def item(keys, lines, **kw):
    return {"item": "id-" + keys[0], "kind": "no_verdict", "keys": keys, "correction_or_change": "CORRECTION",
            "justification": "the manufacturer lists it", "evidence_accessed": "2026-12-14", "lines": lines, **kw}


def test_each_channel_is_one_batch_and_keeps_its_why(tmp_path):
    led = tmp_path / "labels.jsonl"
    d = doc([item(["bme280"], [line("is_entity", "bme280")]),
             item(["pms7003"], [line("is_entity", "pms7003", entity_id="b1", sensor_id=s) for s in ("s1", "s2")])])
    res = record(d, led, RULES, recorded_at=T)
    assert [r["seqs"] for r in res["recorded"]] == [[1], [2, 3]] and res["refused"] == []
    es = labels.load(led).entries
    assert [e.batch for e in es] == [1, 2, 3] and len({e.recorded_at for e in es}) == 1
    assert es[1].note == "CORRECTION; the manufacturer lists it; evidence accessed 2026-12-14"
    assert all(e.evidence == EV and e.evidence_grade == "High" for e in es)


def test_who_decided_goes_into_every_line_of_the_item(tmp_path):
    led = tmp_path / "labels.jsonl"
    at = lambda s: {"entity_id": "b1", "sensor_id": s}
    d = doc([item(["pms7003"], [line("is_entity", "pms7003", **at(s)) for s in ("s1", "s2")], decided_by=" R.S. "),
             item(["sps30"], [line("is_entity", "sps30", decided_by="J.D.", **at("s3"))], decided_by="R.S."),
             item(["bme280"], [line("is_entity", "bme280")])])
    assert record(d, led, RULES, recorded_at=T)["refused"] == []
    assert [e.decided_by for e in labels.load(led).entries] == ["R.S.", "R.S.", "J.D.", None]   # a line's own name wins


def test_one_channel_can_be_corrected_without_the_others(tmp_path):
    led = tmp_path / "labels.jsonl"
    at = lambda s: {"entity_id": "b1", "sensor_id": s}
    record(doc([item(["ds18b20"], [line("is_entity", "ds18b20", **at(s)) for s in ("s1", "s2", "s3")])]), led, RULES, recorded_at=T)
    assert [e.seq for e in labels.withdrawn_by(led, 2)] == [2] and labels.withdrawn_by(led, 9) == []
    labels.append(led, {"source": "opensensemap", "action": "retract", "retracts": 2, "reason": "x"}, recorded_at=T)
    of = lambda s: labels.load(led).resolve("ds18b20", valid_at=T, as_of=T, entity_id="b1", sensor_id=s)
    assert of("s2") is None and of("s1").seq == 1 and of("s3").seq == 3


def test_lines_that_belong_together_share_a_batch(tmp_path):
    led, swap = tmp_path / "labels.jsonl", "2026-12-11T06:00:00Z"
    at = lambda s: {"entity_id": "b1", "sensor_id": s}
    d = doc([item(["a"], [line("is_entity", "sds018", valid_to=swap, **at("s1")), line("is_entity", "bh1750", **at("s2")),
                          line("is_entity", "pms7003", valid_from=swap, **at("s1"))]),       # s1: a swap, two lines
             item(["b"], [line("same_as", "bbme280", canonical="bme280"),                     # a name-wide line
                          line("is_entity", "sps30", **at("s3")), line("is_entity", "sps30", **at("s4"))])])
    res = record(d, led, RULES, recorded_at=T)
    es = labels.load(led).entries
    assert [(e.key, e.batch) for e in es] == [("sds018", 1), ("pms7003", 1), ("bh1750", 3), ("bbme280", 4), ("sps30", 4), ("sps30", 4)]
    assert [r["batches"] for r in res["recorded"]] == [[1, 3], [4]] and labels.validate(led) == []


def test_one_bad_channel_refuses_the_whole_item(tmp_path):
    led = tmp_path / "labels.jsonl"
    labels.append(led, line("same_as", "hhdc1080", canonical="hdc1080"), recorded_at="2026-12-13T00:00:00Z")
    before = led.read_bytes()
    d = doc([item(["x"], [line("is_entity", "bh1750", entity_id="b1", sensor_id="s1"),
                          line("same_as", "hdc1080", canonical="sds011", entity_id="b1", sensor_id="s2")])])
    res = record(d, led, RULES, recorded_at=T)
    assert len(res["refused"]) == 1 and led.read_bytes() == before


def test_cli_retract_names_the_lines_that_would_go_too(tmp_path, capsys):
    led = tmp_path / "labels.jsonl"
    labels.append_batch(led, [line("is_entity", "sps30", entity_id="b1", sensor_id=s) for s in ("s1", "s2")], recorded_at=T)
    labels.append_batches(led, [[line("is_entity", "bh1750", entity_id="b1", sensor_id=s)] for s in ("s3", "s4")], recorded_at=T)
    before = led.read_bytes()
    cmd = lambda n, *more: main(["labels", "add", str(led), "--source", "opensensemap", "--action", "retract",
                                 "--retracts", str(n), "--reason", "x", "--recorded-at", T, *more])
    assert cmd(1) == 1 and led.read_bytes() == before
    err = capsys.readouterr().err
    assert "seq 2: is_entity sps30 box b1 channel s2" in err and "seq 3" not in err and "--whole-batch" in err
    assert cmd(3) == 0 and [e.seq for e in labels.load(led).view(as_of=None)] == [1, 2, 4]     # a batch of one
    assert cmd(1, "--whole-batch") == 0 and [e.seq for e in labels.load(led).view(as_of=None)] == [4]


def test_a_refused_item_writes_nothing_and_the_others_are_recorded(tmp_path):
    led = tmp_path / "labels.jsonl"
    labels.append(led, line("same_as", "hhdc1080", canonical="hdc1080"), recorded_at="2026-12-13T00:00:00Z")
    before = led.read_bytes()
    d = doc([item(["hdc1080"], [line("same_as", "hdc1080", canonical="sds011", entity_id="b1")]),   # alias not fixed
             item(["sds011"], [line("is_entity", "sds011")])])
    res = record(d, led, RULES, recorded_at=T)
    [bad] = res["refused"]
    assert bad["keys"] == ["hdc1080"] and any("one hop only" in p for p in bad["problems"])
    assert led.read_bytes().startswith(before) and len(labels.load(led)) == 2     # only sds011 added
    assert res["recorded"][0]["keys"] == ["sds011"]


def test_deferred_items_record_nothing_and_are_listed(tmp_path):
    led = tmp_path / "labels.jsonl"
    d = doc(deferred=[{"item": "x", "kind": "no_verdict", "keys": ["tsl45315"], "unit": None,
                       "reason": "no primary source found", "deferred_on": "2026-12-14"}])
    res = record(d, led, RULES, recorded_at=T)
    assert not led.exists() and res["deferred"][0]["reason"] == "no primary source found"


def test_unit_spellings_become_printed_rules_edits_never_writes(tmp_path):
    led = tmp_path / "labels.jsonl"
    rc = [{"item": "x", "change": "unit_spelling", "field": "unit", "part": "bme280", "spelling": "%rf", "means": "%",
           "evidence": EV},
          {"item": "y", "change": "unit_spelling", "field": "unit", "part": "pms7003", "spelling": "ug", "means": "μg/m3",
           "evidence": EV}]
    rules_file = Path(__file__).resolve().parents[1] / "src/anchorkey/pipeline/sources/opensensemap.toml"
    before = rules_file.read_bytes()
    res = record(doc(rules_changes=rc), led, RULES, recorded_at=T)
    assert "set unit = ['%', '%rf']" in res["rules_edits"][0]
    assert "no [[noise_filter.bound]] lists unit" in res["rules_edits"][1]
    assert rules_file.read_bytes() == before and not led.exists()


def test_a_dry_run_checks_everything_and_touches_nothing(tmp_path):
    led = tmp_path / "labels.jsonl"
    labels.append(led, line("is_entity", "sds011"), recorded_at="2026-12-13T00:00:00Z")
    before = led.read_bytes()
    res = record(doc([item(["bme280"], [line("is_entity", "bme280")])]), led, RULES, recorded_at=T, dry_run=True)
    assert res["dry_run"] and res["recorded"][0]["seqs"] == [2] and led.read_bytes() == before


def test_wrong_files_and_a_backwards_clock_are_refused(tmp_path):
    led = tmp_path / "labels.jsonl"
    with pytest.raises(ValueError, match="not a decisions file"):
        record({"format": "something else"}, led, RULES, recorded_at=T)
    with pytest.raises(ValueError, match="source"):
        record({**doc(), "source": "smartcitizen"}, led, RULES, recorded_at=T)
    labels.append(led, line("is_entity", "sds011"), recorded_at="2026-12-20T00:00:00Z")
    with pytest.raises(ValueError, match="before the ledger's last line"):
        record(doc([item(["bme280"], [line("is_entity", "bme280")])]), led, RULES, recorded_at=T)


def test_cli_records_with_a_checked_clock_and_refuses_an_unresolved_one(tmp_path, monkeypatch, capsys):
    led, dec = tmp_path / "labels.jsonl", tmp_path / "decisions.json"
    dec.write_text(json.dumps(doc([item(["bme280"], [line("is_entity", "bme280")])])), encoding="utf-8")
    monkeypatch.setattr(transport, "http_offset", lambda url, ua: None)          # the source gives no time
    assert main(["labels", "record", str(dec), "--ledger", str(led), "--source", "opensensemap"]) == 2
    assert "clock could not be checked" in capsys.readouterr().err and not led.exists()
    monkeypatch.setattr(transport, "http_offset", lambda url, ua: 0.4)           # within 2 minutes
    assert main(["labels", "record", str(dec), "--ledger", str(led), "--source", "opensensemap"]) == 0
    out = capsys.readouterr().out
    assert "clock local_ok" in out and "recorded no_verdict bme280: seq 1-1 (1 batch)" in out
    assert labels.validate(led) == []


def test_every_answer_the_page_gives_is_a_batch_the_ledger_takes(tmp_path):
    """The line shapes the page writes per answer (queue_html buildLines), on a ledger where the parts
    of the odd units are already confirmed by name."""
    led = tmp_path / "labels.jsonl"
    for key in ("dht22", "hdc1080"):
        labels.append(led, line("is_entity", key), recorded_at=T)
    at = lambda s: {"entity_id": "b1", "sensor_id": s}
    swap = "2026-12-11T06:00:00Z"
    answers = {
        "different": [line("distinct_from", "bme280", other="bmp280")],
        "same": [line("same_as", "bbme280", canonical="bme280")],
        "yes": [line("is_entity", "bh1750", **at("s1")), line("is_entity", "bh1750", **at("s2"))],
        "other": [line("same_as", "hdc1080", canonical="sds011", **at("s3"))],
        "none": [line("not_an_entity", "dht22", **at("s4"))],
        "swapped": [line("is_entity", "sds018", valid_to=swap, **at("s5")), line("is_entity", "pms7003", valid_from=swap, **at("s5"))],
        "label": [line("same_as", "sds021", canonical="sps30", **at("s6")), line("is_entity", "sps30", **at("s6"))]}
    got = record(doc(items=[{"item": a, "kind": "x", "keys": [a], "lines": ls} for a, ls in answers.items()]), led, RULES, recorded_at=T)
    assert got["refused"] == [] and [r["item"] for r in got["recorded"]] == list(answers)
    of = lambda key, sensor, when=T: labels.load(led).resolve(key, valid_at=when, as_of=T, entity_id="b1", sensor_id=sensor)
    assert of("dht22", "s4").action == "not_an_entity" and of("dht22", "s9").action == "is_entity"     # that channel only
    assert of("hdc1080", "s3").canonical == "sds011" and of("sds018", "s5", swap) is None
