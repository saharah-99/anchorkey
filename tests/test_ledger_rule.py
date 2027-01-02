# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
Tests for the ledger's scoped verdicts and its one-step rule (anchorkey.labels).

Promises:
  * CHANNEL SCOPE: a verdict can name one channel (entity_id + sensor_id), the most specific
    scope; sensor_id needs entity_id and does not combine with label.
  * EVIDENCE GRADE: optional High / Medium / Low on a verdict, exported with it.
  * ONE STEP: wherever a's winning verdict is `same_as a -> x`, x's winning verdict there is
    nothing or `is_entity x`. Checked over a finite set of cells, which must agree with a
    brute-force check over every record; scopes that do not meet never refuse each other.
  * WARNINGS, NOT ERRORS: a misspelling alias that resolves differently from its canonical in
    some cell is reported by warnings() and never fails validate().
  * BATCHES: append_batch() writes all lines or none, with one recorded_at and a `batch` stamp;
    no as_of sees half a batch; retracting one line of a batch retracts all of it.
"""

from __future__ import annotations

import json
import random
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from anchorkey import labels
from anchorkey.cli import main as cli_main
from anchorkey.labels import Ledger, LedgerError

T1 = "2026-01-01T00:00:00Z"
T2 = "2026-02-01T00:00:00Z"
T3 = "2026-03-01T00:00:00Z"
EV = "https://example.invalid/datasheet"

# a = a misspelling, b = the part it was meant to be, c = the part some boxes really have.
A, B, C = "hhdc1080", "hdc1080", "sds011"
BOX, CH = "box1", "s1"


def v(action, key, **kw):
    rec = {"source": "opensensemap", "action": action, "regime": "user_typed", "key": key, "evidence": EV}
    rec.update(kw)
    return rec


def same(a, b, **kw):
    return v("same_as", a, canonical=b, **kw)


def lines(*records, ts=T1):
    """Ledger lines, seq assigned, all recorded at `ts` (one recorded_at boundary)."""
    out = []
    for i, r in enumerate(records, start=1):
        out.append((json.dumps({"seq": i, "recorded_at": ts, **r}) + "\n").encode())
    return out


def problems(*records) -> list[str]:
    try:
        Ledger.from_lines(lines(*records))
    except LedgerError as exc:
        return exc.problems
    return []


FIVE = [same(A, B), same(B, C, entity_id=BOX), same(A, C, entity_id=BOX),
        v("is_entity", B, entity_id=BOX, sensor_id=CH), same(A, B, entity_id=BOX, sensor_id=CH)]


# --------------------------------------------------------------------------- #
# K5: channel scope; K1: evidence grade.
# --------------------------------------------------------------------------- #
def test_a_channel_verdict_is_the_most_specific_and_needs_its_box():
    led = Ledger.from_lines(lines(v("is_entity", B), v("is_entity", B, entity_id=BOX, label="PM10"),
                                  v("not_an_entity", B, entity_id=BOX, sensor_id=CH)))
    at = dict(valid_at=T2, as_of=T2)
    assert led.resolve(B, entity_id=BOX, sensor_id=CH, label="PM10", **at).specificity == 4
    assert led.resolve(B, entity_id=BOX, sensor_id=CH, label="PM10", **at).action == "not_an_entity"
    assert led.resolve(B, entity_id=BOX, sensor_id="s2", label="PM10", **at).specificity == 3
    assert led.resolve(B, entity_id="box2", sensor_id=CH, **at).specificity == 0
    assert any("sensor_id needs entity_id" in p for p in problems(v("is_entity", B, sensor_id=CH)))
    assert any("do not combine" in p for p in problems(v("is_entity", B, entity_id=BOX, sensor_id=CH, label="PM10")))


def test_evidence_grade_is_optional_checked_and_exported(tmp_path):
    p = tmp_path / "l.jsonl"
    labels.append(p, v("is_entity", B, evidence_grade="High"), recorded_at=T1)
    labels.append(p, v("is_entity", C), recorded_at=T1)
    rows = labels.export_mapping(p, as_of=T2)
    assert [r["evidence_grade"] for r in rows] == ["High", None]
    assert all(tuple(r) == labels.MAPPING_COLUMNS for r in rows)
    assert any("evidence_grade" in x for x in problems(v("is_entity", B, evidence_grade="high")))


def test_decided_by_is_optional_on_every_action_and_exported(tmp_path):
    p = tmp_path / "l.jsonl"
    labels.append(p, v("is_entity", B), recorded_at=T1)
    old = p.read_bytes()
    assert b"decided_by" not in old                               # a line without a name is written as before
    labels.append(p, v("distinct_from", B, other=C, decided_by="R.S."), recorded_at=T1)
    labels.append(p, v("is_entity", C, decided_by="R.S."), recorded_at=T1)
    labels.append(p, {"source": "opensensemap", "action": "retract", "retracts": 1, "reason": "x",
                      "decided_by": "J.D."}, recorded_at=T2)
    assert p.read_bytes().startswith(old)
    assert [e.decided_by for e in labels.load(p).entries] == [None, "R.S.", "R.S.", "J.D."]
    assert [(r["key"], r["decided_by"]) for r in labels.export_mapping(p, as_of=T1)] == [(B, None), (C, "R.S.")]
    for bad in ("", "  ", 7, "a\u200bb"):
        assert any("decided_by" in x for x in problems(v("is_entity", B, decided_by=bad)))


def test_decided_by_from_the_command_line(tmp_path):
    p = tmp_path / "l.jsonl"
    assert cli_main(["labels", "add", str(p), "--source", "opensensemap", "--action", "is_entity", "--regime",
                     "user_typed", "--key", B, "--evidence", EV, "--decided-by", "R.S."]) == 0
    assert labels.load(p).entries[0].decided_by == "R.S."


def test_channel_scope_and_grade_round_trip_through_the_file_and_the_mapping(tmp_path):
    p = tmp_path / "l.jsonl"
    labels.append(p, same(B, C, entity_id=BOX, sensor_id=CH, evidence_grade="Medium"), recorded_at=T1)
    line = json.loads(p.read_text("utf-8"))
    assert list(line) == ["seq", "recorded_at", "source", "action", "regime", "key", "entity_id",
                          "sensor_id", "canonical", "valid_from", "valid_to", "evidence", "evidence_grade"]
    [row] = labels.export_mapping(p, as_of=T2)
    assert (row["sensor_id"], row["specificity"], row["canonical_key"]) == (CH, 4, C)


# --------------------------------------------------------------------------- #
# K2 + K6: the one-step rule, by the work order's cases.
# --------------------------------------------------------------------------- #
def test_the_five_line_ledger_is_accepted_with_no_warning_and_one_without_its_last_line():
    assert problems(*FIVE) == []
    assert labels.warnings(Ledger.from_lines(lines(*FIVE))) == []
    assert problems(*FIVE[:4]) == []
    [w] = labels.warnings(Ledger.from_lines(lines(*FIVE[:4])))
    assert "sensor_id='s1'" in w and A in w


def test_a_lone_channel_fix_gives_no_warning():
    # Box 6681af...: two PM channels typed hdc1080 beside a genuine HDC1080.
    led = Ledger.from_lines(lines(v("is_entity", B), same(B, C, entity_id=BOX, sensor_id="s3"),
                                  same(B, C, entity_id=BOX, sensor_id="s4")))
    assert labels.warnings(led) == []


def test_a_key_alias_plus_a_box_fix_needs_the_alias_fixed_in_that_box():
    found = problems(same(A, B), same(B, C, entity_id=BOX), same(A, C, entity_id=BOX, sensor_id=CH))
    assert found and all("one hop only" in p for p in found)
    assert "record same_as 'hhdc1080' -> 'sds011' for entity_id='box1'" in found[0]
    assert problems(same(A, B), same(B, C, entity_id=BOX), same(A, C, entity_id=BOX)) == []


def test_a_title_alias_plus_a_channel_fix_needs_a_channel_alias_line():
    base = [same(A, B, label="PM10"), same(B, C, entity_id=BOX, sensor_id=CH)]
    assert problems(*base)
    assert problems(*base, same(A, C, entity_id=BOX, sensor_id=CH)) == []


def test_cycles_are_refused():
    assert any("cycle" in p for p in problems(same(A, B), same(B, A)))
    assert problems(same(A, B, entity_id=BOX), same(B, A, entity_id="box2")) == []   # disjoint: no cycle
    assert problems(same(A, B), same(B, A, entity_id=BOX))                            # meets in box1


def test_a_box_not_an_entity_on_the_canonical_needs_one_on_the_alias():
    found = problems(same(A, B), v("not_an_entity", B, entity_id=BOX))
    assert found and "record not_an_entity 'hhdc1080' for entity_id='box1'" in found[0]
    assert problems(same(A, B), v("not_an_entity", B, entity_id=BOX), v("not_an_entity", A, entity_id=BOX)) == []


def test_an_alias_of_a_confirmed_part_is_accepted():
    assert problems(same(A, B), v("is_entity", B)) == []


def test_a_fix_on_a_box_named_nowhere_else_is_still_checked():
    assert problems(same(A, B), same(B, C, entity_id="never-named-elsewhere"))


@pytest.mark.parametrize("fix", [same(C, "pms7003", entity_id=BOX), v("not_an_entity", C, entity_id=BOX)])
def test_scope_blind_refusals_are_gone_where_scopes_do_not_meet(fix):
    # Before K6 both were refused whatever the scope ("an alias cannot also be a canonical").
    assert problems(fix, same("sds11", C, entity_id="box2")) == []
    assert problems(fix, same("sds11", C))                          # key-level alias meets box1


def test_a_spelling_recorded_later_is_refused_naming_each_missing_line(tmp_path):
    p = tmp_path / "l.jsonl"
    labels.append(p, v("is_entity", B), recorded_at=T1)
    labels.append(p, same(B, C, entity_id=BOX), recorded_at=T1)
    labels.append(p, same(B, C, entity_id="box2", sensor_id="s9"), recorded_at=T1)
    with pytest.raises(LedgerError) as e:
        labels.append(p, same(A, B), recorded_at=T2)
    text = "\n".join(e.value.problems)
    assert "for entity_id='box1'" in text and "for entity_id='box2', sensor_id='s9'" in text
    before = p.read_bytes()
    labels.append_batch(p, [same(A, B), same(A, C, entity_id=BOX),
                            same(A, C, entity_id="box2", sensor_id="s9")], recorded_at=T2)
    assert p.read_bytes().startswith(before)


def test_valid_time_splits_are_checked_per_interval():
    # The box fix holds only from T2; the alias fix in that box only until T3: refused from T3.
    found = problems(same(A, B), same(B, C, entity_id=BOX, valid_from=T2),
                     same(A, C, entity_id=BOX, valid_from=T2, valid_to=T3))
    assert found and "from 2026-03-01T00:00:00Z" in found[0]
    assert problems(same(A, B), same(B, C, entity_id=BOX, valid_from=T2),
                    same(A, C, entity_id=BOX, valid_from=T2)) == []


def test_every_prefix_an_as_of_can_see_is_checked():
    # Valid at the end, but the first recorded_at boundary (T1) ends between the two lines.
    recs = [same(A, B), same(B, C, entity_id=BOX)]
    split = [(json.dumps({"seq": 1, "recorded_at": T1, **recs[0]}) + "\n").encode(),
             (json.dumps({"seq": 2, "recorded_at": T2, **recs[1]}) + "\n").encode(),
             (json.dumps({"seq": 3, "recorded_at": T3, **same(A, C, entity_id=BOX)}) + "\n").encode()]
    with pytest.raises(LedgerError, match=r"line 2 \(recorded_at 2026-02-01T00:00:00Z\)"):
        Ledger.from_lines(split)


# --------------------------------------------------------------------------- #
# The cell check agrees with a brute-force check over every record.
# --------------------------------------------------------------------------- #
def _brute(entries: list) -> bool:
    """True if every record in a generous finite universe resolves in one step."""
    res = [e for e in entries if e.action in ("is_entity", "not_an_entity", "same_as")]
    keys = {e.key for e in res} | {e.canonical for e in res if e.canonical}
    boxes = {e.entity_id for e in res if e.entity_id} | {"zz-box"}
    chans = {e.sensor_id for e in res if e.sensor_id} | {"zz-ch"}
    titles = {e.label for e in res if e.label} | {"zz-title", None}
    cuts = {t for e in res for t in (e.valid_from, e.valid_to) if t}
    base = datetime(2000, 1, 1, tzinfo=timezone.utc)
    times = {base} | cuts | {t - timedelta(seconds=1) for t in cuts} | {t + timedelta(seconds=1) for t in cuts}

    def win(k, title, box, ch, at):
        cands = [e for e in res if e.key == k and (e.valid_from is None or e.valid_from <= at)
                 and (e.valid_to is None or at < e.valid_to) and e.label in (None, title)
                 and e.entity_id in (None, box) and e.sensor_id in (None, ch)]
        return max(cands, key=lambda e: e.specificity, default=None)

    for k in keys:
        for box in boxes:
            for ch in chans:
                for title in titles:
                    for at in times:
                        w = win(k, title, box, ch, at)
                        if w is not None and w.action == "same_as":
                            wx = win(w.canonical, title, box, ch, at)
                            if wx is not None and wx.action != "is_entity":
                                return False
    return True


def _random_ledger(rnd: random.Random) -> list[dict]:
    keys, boxes, chans, titles = ["aaaa", "bbbb", "cccc", "dddd"], ["b1", "b2", "b3"], ["c1", "c2"], ["PM10", "PM2.5"]
    days = ["2026-01-01T00:00:00Z", "2026-02-01T00:00:00Z", "2026-03-01T00:00:00Z"]
    used, recs = set(), []
    for _ in range(rnd.randint(1, 9)):
        if recs and rnd.random() < 0.15:
            live = [i for i, r in enumerate(recs, 1) if r["action"] != "retract"
                    and not any(x.get("retracts") == i for x in recs)]
            if live:
                recs.append({"source": "opensensemap", "action": "retract", "retracts": rnd.choice(live), "reason": "r"})
                continue
        k = rnd.choice(keys)
        scope = rnd.choice(["key", "title", "box", "boxtitle", "channel"])
        kw = {}
        if scope in ("title", "boxtitle"):
            kw["label"] = rnd.choice(titles)
        if scope in ("box", "boxtitle", "channel"):
            kw["entity_id"] = rnd.choice(boxes)
        if scope == "channel":
            kw["sensor_id"] = rnd.choice(chans)
        target = (k, kw.get("label"), kw.get("entity_id"), kw.get("sensor_id"))
        if target in used:
            continue
        used.add(target)
        if rnd.random() < 0.3:
            i = rnd.randrange(3)
            kw["valid_from"] = days[i]
            if i < 2 and rnd.random() < 0.5:
                kw["valid_to"] = days[i + 1]
        act = rnd.choice(["same_as", "same_as", "is_entity", "not_an_entity"])
        if act == "same_as":
            kw["canonical"] = rnd.choice([x for x in keys if x != k])
        recs.append(v(act, k, **kw))
    return recs


def test_the_cell_check_agrees_with_brute_force_on_random_scoped_ledgers():
    rnd = random.Random(20261214)
    agree = refused = 0
    for _ in range(600):
        recs = _random_ledger(rnd)
        try:
            led = Ledger.from_lines(lines(*recs))
            ok = True
        except LedgerError as exc:
            if not all("one hop only" in p for p in exc.problems):
                continue                                 # a per-line problem: not this rule
            ok = False
        live = Ledger.__new__(Ledger)
        entries = []
        for i, r in enumerate(recs, 1):
            entries.append(labels.Entry.from_record({"seq": i, "recorded_at": T1, **r}))
        live.entries, live._lines = tuple(entries), tuple(lines(*recs))
        assert ok == _brute(live.view(as_of=None)), recs
        agree += 1
        refused += not ok
    assert agree > 400 and 50 < refused < agree - 50      # both outcomes well exercised


def test_a_2000_verdict_200_box_ledger_validates_in_under_a_second():
    recs = [v("is_entity", f"part{i:03d}") for i in range(40)]
    recs += [same(f"part{i:03d}x", f"part{i:03d}") for i in range(40)]
    for b in range(200):
        for j in range(4):
            p = f"part{(b * 4 + j) % 40:03d}"
            # the alias's fix first, so every recorded_at boundary is valid on its own
            recs.append(same(p + "x", f"part{(b * 4 + j + 1) % 40:03d}", entity_id=f"box{b:03d}", sensor_id=f"s{j}"))
            recs.append(same(p, f"part{(b * 4 + j + 1) % 40:03d}", entity_id=f"box{b:03d}", sensor_id=f"s{j}"))
    recs += [v("is_entity", f"part{i:03d}", entity_id=f"box{i:03d}", label="T") for i in range(2000 - len(recs))]
    assert len(recs) == 2000
    raw = [(json.dumps({"seq": i, "recorded_at": f"2026-01-01T00:{(i // 60) % 60:02d}:{i % 60:02d}Z", **r}) + "\n").encode()
           for i, r in enumerate(recs, 1)]
    start = time.perf_counter()
    led = Ledger.from_lines(raw)
    assert len(led) == 2000 and time.perf_counter() - start < 1.0


# --------------------------------------------------------------------------- #
# Batches.
# --------------------------------------------------------------------------- #
def test_a_batch_is_stamped_shares_one_recorded_at_and_no_as_of_sees_half(tmp_path):
    p = tmp_path / "l.jsonl"
    labels.append(p, same(A, B), recorded_at=T1)
    [x] = labels.append_batch(p, [v("is_entity", B)], recorded_at=T1)
    assert x.batch == x.seq == 2                       # a one-line batch is still stamped
    es = labels.append_batch(p, [same(B, C, entity_id=BOX), same(A, C, entity_id=BOX)], recorded_at=T2)
    assert [(e.seq, e.batch) for e in es] == [(3, 3), (4, 3)]
    led = labels.load(p)
    assert len({e.recorded_at for e in led.entries[2:]}) == 1
    assert len(led.view(as_of="2026-01-31T23:59:59Z")) == 2 and len(led.view(as_of=T2)) == 4
    assert labels.load(p).entries[0].batch is None      # a single append() carries no batch


def test_a_batch_breaking_the_rule_is_refused_whole(tmp_path):
    p = tmp_path / "l.jsonl"
    labels.append(p, same(A, B), recorded_at=T1)
    before = p.read_bytes()
    with pytest.raises(LedgerError, match="one hop only"):
        labels.append_batch(p, [v("is_entity", C), same(B, C, entity_id=BOX)], recorded_at=T2)
    assert p.read_bytes() == before


def test_a_failed_swap_leaves_the_ledger_unchanged_and_no_temp_file(tmp_path, monkeypatch):
    from anchorkey import manifest
    p = tmp_path / "l.jsonl"
    labels.append(p, same(A, B), recorded_at=T1)
    before = p.read_bytes()

    def crash(tmp, path, **kw):
        raise OSError("power cut during the swap")
    monkeypatch.setattr(manifest, "replace_file", crash)
    with pytest.raises(OSError):
        labels.append_batch(p, [v("is_entity", B), same(B, C, entity_id=BOX), same(A, C, entity_id=BOX)], recorded_at=T2)
    assert p.read_bytes() == before and list(tmp_path.iterdir()) == [p]


def test_retracting_one_line_of_a_batch_retracts_all_of_it(tmp_path):
    p = tmp_path / "l.jsonl"
    labels.append(p, v("is_entity", B), recorded_at=T1)
    labels.append_batch(p, [same(A, B), same(B, C, entity_id=BOX), same(A, C, entity_id=BOX)], recorded_at=T1)
    labels.append(p, {"source": "opensensemap", "action": "retract", "retracts": 3, "reason": "wrong box"},
                  recorded_at=T2)
    assert [e.seq for e in labels.load(p).view(as_of=T2)] == [1]


def test_batch_fields_are_assigned_never_supplied_and_must_be_contiguous(tmp_path):
    p = tmp_path / "l.jsonl"
    with pytest.raises(ValueError, match="batch is assigned"):
        labels.append(p, {**v("is_entity", B), "batch": 1}, recorded_at=T1)
    labels.append(p, v("is_entity", B), recorded_at=T1)
    [r] = labels.append_batch(p, [{"source": "opensensemap", "action": "retract", "retracts": 1, "reason": "x"}],
                              recorded_at=T1)
    assert r.batch == 2                                  # allowed on a retract line
    with pytest.raises(ValueError):
        labels.append_batch(p, [], recorded_at=T1)
    rec = lambda seq, batch, ts=T1, key=B: (json.dumps({"seq": seq, "batch": batch, "recorded_at": ts,
                                                         **v("is_entity", key)}) + "\n").encode()
    one = (json.dumps({"seq": 1, "recorded_at": T1, **v("is_entity", "aaaa")}) + "\n").encode()
    with pytest.raises(LedgerError, match="contiguous"):              # batch 1 continued after a gap
        Ledger.from_lines([one, rec(2, 1)])
    with pytest.raises(LedgerError, match="contiguous"):              # a mixed recorded_at
        Ledger.from_lines([rec(1, 1, key="aaaa"), rec(2, 1, ts=T2)])
    with pytest.raises(LedgerError, match="batch must be"):           # a batch later than its line
        Ledger.from_lines([rec(1, 2, key="aaaa")])


# --------------------------------------------------------------------------- #
# The command line.
# --------------------------------------------------------------------------- #
def test_cli_records_a_channel_verdict_with_a_grade_and_lists_warnings(tmp_path, capsys):
    p = str(tmp_path / "l.jsonl")
    base = ["labels", "add", p, "--source", "opensensemap", "--regime", "user_typed", "--evidence", EV,
            "--recorded-at", T1]
    for extra in (["--action", "same_as", "--key", A, "--canonical", B],
                  ["--action", "is_entity", "--key", B, "--entity-id", BOX, "--sensor-id", CH,
                   "--evidence-grade", "High"],
                  ["--action", "same_as", "--key", A, "--canonical", C, "--entity-id", BOX],
                  ["--action", "same_as", "--key", B, "--canonical", C, "--entity-id", BOX]):
        assert cli_main(base + extra) == 0
    capsys.readouterr()
    assert cli_main(["labels", "warnings", p]) == 0
    out = capsys.readouterr().out
    assert out.startswith("1 warning(s)") and "sensor_id='s1'" in out
    assert cli_main(["labels", "validate", p]) == 0


def test_line_by_line_rechecks_agree_with_brute_force_on_every_prefix():
    # Each line its own recorded_at: every prefix is a boundary, so the incremental re-check
    # (only the boxes a box-scoped change can affect) must refuse exactly when some prefix breaks.
    rnd = random.Random(1214)
    seen = {True: 0, False: 0}
    for _ in range(400):
        recs = _random_ledger(rnd)
        raw = [(json.dumps({"seq": i, "recorded_at": f"2026-01-01T00:00:{i:02d}Z", **r}) + "\n").encode()
               for i, r in enumerate(recs, 1)]
        try:
            Ledger.from_lines(raw)
            ok = True
        except LedgerError as exc:
            if not all("one hop only" in p for p in exc.problems):
                continue
            ok = False
        entries = [labels.Entry.from_record(json.loads(r)) for r in raw]
        every_prefix = True
        for n in range(1, len(entries) + 1):
            led = Ledger.__new__(Ledger)
            led.entries, led._lines = tuple(entries[:n]), tuple(raw[:n])
            every_prefix &= _brute(led.view(as_of=None))
        assert ok == every_prefix, recs
        seen[ok] += 1
    assert seen[True] > 100 and seen[False] > 50
