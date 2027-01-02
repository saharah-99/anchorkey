# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
Tests for the review queue (pipeline.queue) on small synthetic stores.

Promises:
  * ONE ITEM PER QUESTION, sorted by rows affected, ties in a fixed order; each says why.
  * DECIDED OVER THE OBSERVED SPAN: a verdict that starts mid-span leaves the item queued.
  * THE GUARD answers pass / mismatch / unknown, never treats unknown as pass, and suggests a
    box-wide scope only when every channel with the key passes.
  * VALUES THAT DO NOT FIT THE UNIT give misfit where a range is recorded, unknown where none is.
  * missing_key channels are listed apart.
"""

from __future__ import annotations

import datetime as dt
import json
import re
from pathlib import Path

from anchorkey import labels
from anchorkey.cli import main
from anchorkey.pipeline import load_source
from anchorkey.pipeline import store
from anchorkey.pipeline.queue import build_queue
from anchorkey.pipeline.sink import write_identity, write_readings
from anchorkey.rules import parse_rules

RULES = load_source("opensensemap")
TOML = (Path(__file__).resolve().parents[1] / "src/anchorkey/pipeline/sources/opensensemap.toml").read_text("utf-8")
EV = "https://example.invalid/datasheet"
D0 = dt.datetime(2026, 12, 10, tzinfo=dt.timezone.utc)


def channel(root, box, sensor, model, unit, title, n=10, value=1.0, days=1, start=D0):
    """n readings spread over `days` days, plus the channel's identity rows."""
    step = dt.timedelta(days=days) / max(n, 1)
    write_readings(root, [{"source": "opensensemap", "entity_id": box, "sensor_id": sensor,
                           "observed_at": (start + i * step).strftime("%Y-%m-%dT%H:%M:%S.000Z"),
                           "value": value if not callable(value) else value(i)} for i in range(n)])
    key = lambda s: (s.lower().replace(" ", "") or None) if s is not None else None
    write_identity(root, [
        {"source": "opensensemap", "entity_id": box, "sensor_id": sensor, "field": "sensor_model",
         "regime": "user_typed", "raw": model, "key": key(model) if model not in ("-",) else None,
         "label": title, "status": "ok"},
        {"source": "opensensemap", "entity_id": box, "sensor_id": sensor, "field": "unit",
         "regime": "user_typed", "raw": unit, "key": unit.lower().replace("µ", "μ").replace("³", "3"),
         "label": None, "status": "ok"}])


def items(doc, kind=None):
    return [i for i in doc["items"] if kind is None or i["kind"] == kind]


def test_one_item_per_question_sorted_by_rows_and_each_says_why(tmp_path):
    channel(tmp_path, "b1", "s1", "HDC1080", "%", "Feuchte", n=30)
    channel(tmp_path, "b2", "s1", "HHDC1080", "%", "Feuchte", n=5)
    channel(tmp_path, "b3", "s1", "HHDC1080", "%", "Feuchte", n=5)
    channel(tmp_path, "b4", "s1", "-", "%", "Feuchte", n=3)
    doc = build_queue(RULES, tmp_path)
    [pair] = items(doc, "candidate_pair")
    assert pair["keys"] == ["hdc1080", "hhdc1080"] and pair["impact"]["rows"] == 40
    assert pair["impact"]["boxes"] == 3 and pair["impact"]["spellings"] == ["HDC1080", "HHDC1080"]
    rows = [i["impact"]["rows"] for i in doc["items"]]
    assert rows == sorted(rows, reverse=True) and all(i["why"] for i in doc["items"])
    assert doc["missing_key"] == [{"entity_id": "b4", "sensor_id": "s1", "typed": "-", "title": "Feuchte",
                                   "unit": "%", "rows": 3}]
    assert all(i["proposal"]["verdict"] is None for i in doc["items"])      # nobody decides here
    assert build_queue(RULES, tmp_path) == doc                               # deterministic


def test_a_verdict_starting_mid_span_leaves_the_question_open(tmp_path):
    channel(tmp_path, "b1", "s1", "HDC1080", "%", "Feuchte", n=60, days=6)   # Dec 10 to 15
    channel(tmp_path, "b2", "s1", "HHDC1080", "%", "Feuchte", n=6, days=6)
    led = tmp_path / "labels.jsonl"
    v = lambda **kw: {"source": "opensensemap", "regime": "user_typed", "evidence": EV, **kw}
    labels.append(led, v(action="is_entity", key="hdc1080", valid_from="2026-12-13T00:00:00Z"),
                  recorded_at="2026-12-16T00:00:00Z")
    labels.append(led, v(action="same_as", key="hhdc1080", canonical="hdc1080", valid_from="2026-12-13T00:00:00Z"),
                  recorded_at="2026-12-16T00:00:00Z")
    doc = build_queue(RULES, tmp_path, ledger=led)
    assert {tuple(i["keys"]) for i in items(doc, "no_verdict")} == {("hdc1080",), ("hhdc1080",)}
    [pair] = items(doc, "candidate_pair")
    assert "2026-12-10T00:00:00Z" in pair["why"]          # open before the verdicts start
    # The same verdicts with no start decide everything.
    led2 = tmp_path / "labels2.jsonl"
    labels.append(led2, v(action="is_entity", key="hdc1080"), recorded_at="2026-12-16T00:00:00Z")
    labels.append(led2, v(action="same_as", key="hhdc1080", canonical="hdc1080"), recorded_at="2026-12-16T00:00:00Z")
    assert items(build_queue(RULES, tmp_path, ledger=led2)) == []


def test_scoped_verdicts_count_for_the_channels_they_cover(tmp_path):
    channel(tmp_path, "b1", "s1", "HDC1080", "%", "Feuchte")
    channel(tmp_path, "b1", "s2", "HDC1080", "µg/m³", "PM10")
    led = tmp_path / "labels.jsonl"
    labels.append(led, {"source": "opensensemap", "action": "is_entity", "regime": "user_typed",
                        "key": "hdc1080", "entity_id": "b1", "sensor_id": "s1", "evidence": EV},
                  recorded_at="2026-12-16T00:00:00Z")
    [nv] = items(build_queue(RULES, tmp_path, ledger=led), "no_verdict")
    assert [c["sensor_id"] for b in nv["boxes"] for c in b["channels"]] == ["s2"]


def test_the_guard_never_treats_unknown_as_pass(tmp_path):
    channel(tmp_path, "b1", "s1", "HDC1080", "%", "Feuchte")
    channel(tmp_path, "b1", "s2", "HDC1080", "°C", "Temperatur")
    channel(tmp_path, "b1", "s3", "HDC1080", "µg/m³", "PM10")                # box 6681af... in the cohort
    channel(tmp_path, "b2", "s1", "PMS7003", "°C", "Temperatur")             # no unit list for pms7003
    doc = build_queue(RULES, tmp_path)
    [nv_hdc] = [i for i in items(doc, "no_verdict") if i["keys"] == ["hdc1080"]]
    [b1] = nv_hdc["boxes"]
    assert {c["sensor_id"]: c["guard"]["hdc1080"] for c in b1["channels"]} == {"s1": "pass", "s2": "pass", "s3": "mismatch"}
    assert b1["suggested_scope"]["hdc1080"] == "channel"
    [nv_pms] = [i for i in items(doc, "no_verdict") if i["keys"] == ["pms7003"]]
    assert nv_pms["boxes"][0]["channels"][0]["guard"] == {"pms7003": "unknown"}
    assert nv_pms["boxes"][0]["suggested_scope"] == {"pms7003": "channel"}
    [mm] = items(doc, "unit_mismatch")
    assert (mm["keys"], mm["unit"], mm["impact"]["channels"]) == (["hdc1080"], "μg/m3", 1)
    assert mm["part_units"] == ["%", "c°", "oc", "°c"]   # what a unit-spelling decision can point at (D-107)


def test_a_box_wide_scope_is_suggested_only_when_every_channel_passes(tmp_path):
    channel(tmp_path, "b1", "s1", "SDS011", "µg/m³", "PM10")
    channel(tmp_path, "b1", "s2", "SDS011", "µg/m³", "PM2.5")
    [nv] = items(build_queue(RULES, tmp_path), "no_verdict")
    assert nv["boxes"][0]["suggested_scope"] == {"sds011": "box"}
    assert nv["boxes"][0]["notes"] == []                  # two channels of one unit: PM10 and PM2.5


def test_a_repeated_model_unit_and_title_is_a_possible_second_unit(tmp_path):
    channel(tmp_path, "b1", "s1", "DHT22", "°C", "Temperatur")
    channel(tmp_path, "b1", "s2", "DHT22", "°C", "Temperatur")
    [nv] = items(build_queue(RULES, tmp_path), "no_verdict")
    assert nv["boxes"][0]["notes"] == ["possible second unit: 2 channels typed dht22 with unit °c and title "
                                       "'Temperatur' (s1, s2)"]


def test_values_that_do_not_fit_the_unit(tmp_path):
    pa_range = "range_min = 30000\nrange_max = 110000\n"
    assert TOML.count(pa_range) == 1
    ranged = parse_rules(TOML.replace(pa_range, ""))                                 # hPa has a range, Pa has none
    bare = parse_rules("".join(l for l in TOML.splitlines(keepends=True) if not l.startswith(("range_min", "range_max ="))))
    channel(tmp_path, "b1", "s1", "BME280", "hPa", "Luftdruck", n=40, value=lambda i: 99_500 + i)   # pascals
    channel(tmp_path, "b2", "s1", "BME280", "hPa", "Luftdruck", n=40, value=lambda i: 1013 + i / 10)
    channel(tmp_path, "b3", "s1", "BME280", "Pa", "Luftdruck", n=40, value=99_500.0)                # no range
    channel(tmp_path, "b4", "s1", "BME280", "hPa", "Luftdruck", n=40,                                # 2 spikes only
            value=lambda i: 1013.0 if i > 1 else 99_000.0)
    doc = build_queue(ranged, tmp_path)
    [vr] = items(doc, "value_range")
    assert vr["boxes"][0]["entity_id"] == "b1" and "99501 to 99537" in vr["why"]   # nearest rank: 2nd and 38th of 40
    assert doc["value_range"] == {"fit": 2, "misfit": 1, "unknown": 1}
    assert build_queue(bare, tmp_path)["value_range"] == {"fit": 0, "misfit": 0, "unknown": 4}


def test_a_range_is_compared_at_the_precision_the_channel_reports(tmp_path):
    """The HDC1080's full scale is 99.994 %: a box sending one decimal says 100.0, and that fits. The
    AM2302's is 99.9, and 100.0 there is not the part's own reading."""
    from anchorkey.pipeline import load_source
    channel(tmp_path, "b1", "s1", "HDC1080", "%", "rel. Luftfeuchte", n=40, value=100.0)
    channel(tmp_path, "b2", "s1", "HDC1080", "%", "rel. Luftfeuchte", n=40, value=99.99)
    channel(tmp_path, "b3", "s1", "HDC1080", "%", "rel. Luftfeuchte", n=40, value=100.2)
    channel(tmp_path, "b4", "s1", "DHT22", "%", "rel. Luftfeuchte", n=40, value=100.0)
    channel(tmp_path, "b5", "s1", "DHT22", "%", "rel. Luftfeuchte", n=40, value=99.9)
    doc = build_queue(load_source("opensensemap"), tmp_path)
    assert sorted(i["boxes"][0]["entity_id"] for i in items(doc, "value_range")) == ["b3", "b4"]
    assert doc["value_range"] == {"fit": 3, "misfit": 2, "unknown": 0}


def test_an_identity_change_is_an_item_with_its_bracket(tmp_path):
    channel(tmp_path, "b1", "s1", "SDS011", "µg/m³", "PM10")
    found = lambda model: {("opensensemap", "b1", "s1"): {"observed": {"sensor_model": model, "unit": "µg/m³"},
                                                         "labels": {"sensor_model": "PM10"},
                                                         "natural_keys": {"sensor_model": model.lower(), "unit": "μg/m3"}}}
    lines = [{"source": "opensensemap", "entity_id": "b1", "sensor_id": "s1", **found("SDS011")[("opensensemap", "b1", "s1")],
              "seen_at": "2026-12-01T00:00:00.000Z", "prev_confirmed_at": None},
             {"source": "opensensemap", "entity_id": "b1", "sensor_id": "s1", **found("PMS7003")[("opensensemap", "b1", "s1")],
              "seen_at": "2026-12-11T06:00:00.000Z", "prev_confirmed_at": "2026-12-10T06:00:00.000Z"}]
    (tmp_path / store.TIMELINE).write_text("".join(json.dumps(l) + "\n" for l in lines), encoding="utf-8")
    [ch] = items(build_queue(RULES, tmp_path), "identity_change")
    assert ch["keys"] == ["sds011", "pms7003"]
    assert ch["change"] == {"last_confirmed_old": "2026-12-10T06:00:00.000Z",
                            "first_seen_new": "2026-12-11T06:00:00.000Z", "changes": 1}
    assert ch["proposal"]["correction_or_change"] == "CHANGE" and ch["proposal"]["valid_from"] == "2026-12-11T06:00:00.000Z"


def test_cli_writes_the_queue(tmp_path, capsys):
    channel(tmp_path, "b1", "s1", "HDC1080", "%", "Feuchte")
    out = tmp_path / "queue.json"
    assert main(["queue", "--source", "opensensemap", "--out", str(tmp_path), "--write", str(out)]) == 0
    assert capsys.readouterr().out.startswith("1 item(s), 0 missing-key channel(s)")
    assert json.loads(out.read_text("utf-8"))["items"][0]["kind"] == "no_verdict"


# --------------------------------------------------------------------------- #
# The page to read and decide on (D-106).
# --------------------------------------------------------------------------- #
def _embedded(html: str) -> dict:
    start = html.index('<script type="application/json" id="queue">') + len('<script type="application/json" id="queue">')
    return json.loads(html[start:html.index("</script>", start)])


def test_the_page_embeds_the_queue_and_no_title_can_break_out(tmp_path):
    from anchorkey.pipeline.queue_html import DECISIONS_FORMAT, render
    hostile = '</script><script>alert("x")</script><!-- & "quotes"'
    channel(tmp_path, "b1", "s1", "HDC1080", "%", hostile)
    doc = build_queue(RULES, tmp_path)
    html = render(doc)
    assert html.count("</script>") == 2                    # the data block's and the code block's own
    assert _embedded(html) == json.loads(json.dumps(doc, default=str))
    assert _embedded(html)["items"][0]["boxes"][0]["channels"][0]["title"] == hostile
    assert DECISIONS_FORMAT in html and "innerHTML" not in html
    assert "http://" not in html.replace("http://www.w3.org", "") and "<link" not in html   # nothing fetched


def test_the_page_asks_who_decided_and_never_fills_it_in(tmp_path):
    from anchorkey.pipeline.queue_html import render
    channel(tmp_path, "b1", "s1", "HDC1080", "%", "Feuchte")
    html = render(build_queue(RULES, tmp_path))
    [box] = re.findall(r'<input id="who"[^>]*>', html)
    assert "value=" not in box and "base.decided_by = by" in html


def test_items_have_stable_ids_and_carry_the_ledger_warnings_that_name_their_keys(tmp_path):
    channel(tmp_path, "b1", "s1", "HHDC1080", "%", "Feuchte")
    channel(tmp_path, "b1", "s2", "HDC1080", "%", "Feuchte")
    led = tmp_path / "labels.jsonl"
    v = lambda **kw: {"source": "opensensemap", "regime": "user_typed", "evidence": EV, **kw}
    labels.append(led, v(action="same_as", key="hhdc1080", canonical="hdc1080"), recorded_at="2026-12-16T00:00:00Z")
    labels.append(led, v(action="same_as", key="hhdc1080", canonical="sds011", entity_id="b1"), recorded_at="2026-12-16T00:00:00Z")
    labels.append(led, v(action="is_entity", key="hdc1080", entity_id="b1", sensor_id="s2"), recorded_at="2026-12-16T00:00:00Z")
    doc = build_queue(RULES, tmp_path, ledger=led)
    assert len(doc["ledger_warnings"]) >= 1
    ids = [i["id"] for i in doc["items"]]
    assert len(set(ids)) == len(ids) and ids == [i["id"] for i in build_queue(RULES, tmp_path, ledger=led)["items"]]
    assert all(i["warnings"] for i in doc["items"] if "hhdc1080" in i["keys"])


def test_cli_writes_the_page(tmp_path, capsys):
    channel(tmp_path, "b1", "s1", "HDC1080", "%", "Feuchte")
    page = tmp_path / "queue.html"
    assert main(["queue", "--source", "opensensemap", "--out", str(tmp_path), "--html", str(page)]) == 0
    assert "queue.html" in capsys.readouterr().out
    assert _embedded(page.read_text("utf-8"))["items"][0]["kind"] == "no_verdict"


def test_a_confirmed_channel_without_readings_is_not_asked_again(tmp_path):
    channel(tmp_path, "b1", "s1", "HDC1080", "%", "Feuchte", n=0)
    led = tmp_path / "labels.jsonl"
    assert [i["impact"]["rows"] for i in items(build_queue(RULES, tmp_path), "no_verdict")] == [0]
    labels.append(led, {"source": "opensensemap", "action": "is_entity", "regime": "user_typed", "key": "hdc1080",
                        "entity_id": "b1", "sensor_id": "s1", "evidence": EV}, recorded_at="2026-12-16T00:00:00Z")
    assert items(build_queue(RULES, tmp_path, ledger=led)) == []


def test_an_odd_unit_is_settled_by_a_verdict_that_the_channel_is_not_that_part(tmp_path):
    channel(tmp_path, "b1", "s1", "DHT22", "hPa", "Luftdruck")
    v = {"source": "opensensemap", "regime": "user_typed", "key": "dht22", "evidence": EV}
    here = {"entity_id": "b1", "sensor_id": "s1"}
    for i, (line, asked) in enumerate([({"action": "is_entity"}, 1), ({"action": "is_entity", **here}, 1),
                                       ({"action": "not_an_entity", **here}, 0),
                                       ({"action": "same_as", "canonical": "bmp280", **here}, 0)]):
        led = tmp_path / f"labels{i}.jsonl"
        labels.append(led, {**v, **line}, recorded_at="2026-12-16T00:00:00Z")
        assert len(items(build_queue(RULES, tmp_path, ledger=led), "unit_mismatch")) == asked


def test_a_new_box_with_a_known_part_brings_the_earlier_evidence(tmp_path):
    channel(tmp_path, "b1", "s1", "HDC1080", "%", "Feuchte")
    channel(tmp_path, "b2", "s1", "HDC1080", "%", "Feuchte")
    led = tmp_path / "labels.jsonl"
    assert items(build_queue(RULES, tmp_path), "no_verdict")[0]["earlier_evidence"] is None
    labels.append(led, {"source": "opensensemap", "action": "is_entity", "regime": "user_typed", "key": "hdc1080",
                        "entity_id": "b1", "sensor_id": "s1", "evidence": EV, "evidence_grade": "High",
                        "note": "CORRECTION; humidity; evidence accessed 2026-12-14"}, recorded_at="2026-12-16T00:00:00Z")
    [nv] = items(build_queue(RULES, tmp_path, ledger=led), "no_verdict")
    assert [b["entity_id"] for b in nv["boxes"]] == ["b2"] and nv["boxes"][0]["channels"][0]["key"] == "hdc1080"
    assert nv["earlier_evidence"] == {"seq": 1, "evidence": EV, "evidence_grade": "High", "evidence_accessed": "2026-12-14"}


def test_two_stores_of_one_source_keep_their_page_work_apart(tmp_path):
    # Found on the kept store's page: a half-made decision saved by the step 0 page (same source,
    # same questions) replaced the kept page's proposal and disabled its download. Pages opened from
    # disk share one browser storage, so the saved set is keyed by store, never by source alone.
    from anchorkey.pipeline.queue import store_id
    from anchorkey.pipeline.queue_html import render
    a, b = tmp_path / "step0", tmp_path / "kept"
    for root in (a, b):
        channel(root, "b1", "s1", "HDC1080", "%", "Feuchte")
    qa, qb = build_queue(RULES, a), build_queue(RULES, b)
    assert [i["keys"] for i in qa["items"]] == [i["keys"] for i in qb["items"]]     # the same questions
    assert qa["store_id"] == store_id(a) != qb["store_id"] == store_id(b)
    assert build_queue(RULES, a)["store_id"] == qa["store_id"]                      # stable across rebuilds
    assert store_id(tmp_path / "step0" / ".." / "step0") == qa["store_id"]           # one folder, one id
    page = render(qa)
    assert str(a) not in page and json.dumps(str(a))[1:-1] not in page               # the path stays off the page
    assert 'Q.source + "|" + (Q.store_id' in page
    assert 'localStorage.getItem(SKEY) || "{}"' in page                              # no fallback to another key


def test_step_4_proposals_prefill_items_by_kind_keys_and_unit(tmp_path):
    channel(tmp_path, "b1", "s1", "HDC1080", "%", "Feuchte")
    channel(tmp_path, "b1", "s2", "HDC1080", "µg/m³", "PM10")
    props = {"format": "anchorkey-proposals/1", "items": [
        {"kind": "no_verdict", "keys": ["hdc1080"], "proposal": {"evidence": EV, "evidence_grade": "High",
                                                                 "lines": [{"action": "is_entity", "key": "hdc1080"}]}},
        {"kind": "unit_mismatch", "keys": ["hdc1080"], "unit": "μg/m3", "proposal": {"justification": "x"}},
        {"kind": "no_verdict", "keys": ["nothing"], "proposal": {}}]}
    doc = build_queue(RULES, tmp_path, proposals=props)
    [nv] = items(doc, "no_verdict")
    assert nv["proposal"]["evidence_grade"] == "High" and nv["proposal"]["verdict"] is None
    assert items(doc, "unit_mismatch")[0]["proposal"]["justification"] == "x"
    assert doc["unmatched_proposals"] == [props["items"][2]]
