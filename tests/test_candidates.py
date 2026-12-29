# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
Tests for the candidate index (anchorkey.candidates).

Three promises:
  * LOSSLESS: the deletion-neighbourhood index returns exactly the pairs the O(n^2) definition
    does, for any keys and parameters (a Hypothesis property), and on the real snapshot it
    reproduces Paper 2's 30-pair review queue.
  * PROPOSES, NEVER DECIDES: suppression comes only from ledger verdicts, and every suppressed
    pair can be traced to the verdicts that caused it.
  * TWO REAL PARTS ARE NOT ASSUMED DISTINCT: only an explicit distinct_from decides that.
"""

from __future__ import annotations

import importlib.util
from math import comb
from pathlib import Path

import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st

from anchorkey import labels
from anchorkey.candidates import (CandidateIndex, _brute_force, _deletions, candidate_pairs,
                                  levenshtein, split_decided)

_ROOT = Path(__file__).resolve().parents[1]
NOW = "2026-12-01T00:00:00Z"


def _load_script(name: str):
    spec = importlib.util.spec_from_file_location(name, _ROOT / "data" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


# --------------------------------------------------------------------------- #
# The distance and the neighbourhoods.
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("a, b, d", [
    ("hdc1080", "hdc1080", 0), ("hdc1080", "hhdc1080", 1), ("bme280", "bmp280", 1),
    ("sds011", "sds1001", 2), ("dht22", "am2302", 5), ("", "abc", 3), ("ab", "ba", 2),
])
def test_levenshtein(a, b, d):
    assert levenshtein(a, b) == levenshtein(b, a) == d


@given(st.text("ab1.", max_size=8), st.text("ab1.", max_size=8), st.integers(0, 4))
@example("1aaaa11", "1111aaaa", 3)     # distance 5; no row exceeds 3, so the old early exit missed it
def test_levenshtein_limit_is_exact_below_and_capped_above(a, b, limit):
    full = levenshtein(a, b)
    assert levenshtein(a, b, limit) == (full if full <= limit else limit + 1)


def test_deletion_neighbourhood_size():
    # All 7 characters distinct, so no two deletions coincide: 1 + C(7,1) + C(7,2).
    assert len(_deletions("abcdefg", 2)) == 1 + comb(7, 1) + comb(7, 2)
    assert _deletions("aa", 2) == {"aa", "a", ""}


# --------------------------------------------------------------------------- #
# Lossless: the index equals the brute-force definition.
# --------------------------------------------------------------------------- #
@settings(max_examples=300, deadline=None)
@given(st.lists(st.text("ab1.", min_size=1, max_size=7), max_size=25),
       st.integers(0, 3), st.integers(0, 5))
def test_index_matches_brute_force_exactly(keys, max_distance, min_length):
    idx = CandidateIndex(max_distance, min_length)
    idx.add_many(keys)
    assert idx.pairs() == list(_brute_force(keys, max_distance, min_length))


@settings(max_examples=100, deadline=None)
@given(st.lists(st.text("ab1", min_size=1, max_size=6), min_size=1, max_size=20, unique=True))
def test_add_returns_exactly_the_pairs_the_new_key_creates(keys):
    idx = CandidateIndex()
    for k in keys:
        before = set(idx.pairs())
        new = idx.add(k)
        assert set(new) == set(idx.pairs()) - before
        assert all(k in p for p in new)
    assert idx.add(keys[0]) == []          # re-adding is a no-op


@pytest.mark.parametrize("bad", [None, "", 7])
def test_missing_keys_are_refused(bad):
    with pytest.raises(ValueError, match="missing keys are never paired"):
        CandidateIndex().add(bad)


def test_short_keys_are_indexed_but_never_proposed():
    idx = CandidateIndex()
    idx.add_many(["co2", "co", "pm10", "pm1"])
    assert "co2" in idx and len(idx) == 4
    assert idx.pairs() == []


# --------------------------------------------------------------------------- #
# Paper 2: the 30-pair review queue, reproduced from the archived snapshot.
# --------------------------------------------------------------------------- #
@pytest.fixture(scope="module")
def snapshot_keys():
    rq = _load_script("review_queue_sample")
    keys, _ = rq.load()
    return rq, keys


def test_index_reproduces_paper2_review_queue(snapshot_keys):
    rq, keys = snapshot_keys
    assert len(keys) == 99
    reference = sorted(tuple(sorted(p)) for p in rq.candidates(keys, rq.STRATEGIES[rq.CHOSEN]))
    pairs = candidate_pairs(keys)
    assert len(pairs) == 30
    assert pairs == reference
    assert rq.KNOWN_TYPO_PAIRS <= set(pairs)    # every verified typo is proposed


def test_alias_blind_spot_is_unchanged(snapshot_keys):
    """The index is a faster way to apply the same rule, so it has the same blind spot: a
    part sold under two unrelated names (DHT22 / AM2302) is never proposed."""
    assert candidate_pairs(["dht22", "am2302"]) == []


# --------------------------------------------------------------------------- #
# Suppression by the ledger (D-023).
# --------------------------------------------------------------------------- #
def test_catalog_verdicts_decide_11_of_the_30_pairs(snapshot_keys, paper2_ledger):
    _, keys = snapshot_keys
    led = labels.load(paper2_ledger)
    open_pairs, decided = split_decided(candidate_pairs(keys), led, as_of=NOW, valid_at=NOW)
    assert len(open_pairs) + len(decided) == 30
    assert len(decided) == 11 and len(open_pairs) == 19

    # The three verified typos, and the seven verified distinct pairs that are in the queue.
    assert {p for p, (why, _) in decided.items() if why == "same"} == {
        ("hdc1080", "hhdc1080"), ("hc1080", "hdc1080"), ("sds011", "sds1001"),
        ("hc1080", "hhdc1080"),     # implied: both typos resolve to hdc1080; no verdict names this pair
    }
    assert {p for p, (why, _) in decided.items() if why == "distinct"} == {
        ("bme280", "bme680"), ("bme280", "bmp280"), ("bmp085", "bmp280"), ("dht11", "dht22"),
        ("hdc1008", "hdc1080"), ("scd30", "sgp30"), ("sgp30", "sps30"),
    }

    # Every suppression is traceable to ledger lines that say what the reason says.
    by_seq = {e.seq: e for e in led.entries}
    for (a, b), (why, seqs) in decided.items():
        assert seqs and all(s in by_seq for s in seqs)
        if why == "distinct":
            assert any(by_seq[s].action == "distinct_from" for s in seqs)

    # UNCERTAIN stays open: bmp200 was never decided, so its pairs still need a person.
    assert ("bmp200", "bmp280") in open_pairs and ("bme280", "bmp200") in open_pairs
    # Two verified real parts with no distinct_from verdict stay open too (see the next test).
    assert ("bme680", "bmp280") in open_pairs and ("scd30", "sps30") in open_pairs


def test_two_real_parts_are_not_assumed_distinct(tmp_path):
    """dht22 and am2302 are both real part names and the same part. So is_entity on both
    sides must not suppress the pair; only distinct_from does."""
    p = tmp_path / "l.jsonl"
    for k in ("bme680", "bmp280"):
        labels.append(p, {"source": "s", "action": "is_entity", "regime": "user_typed", "key": k,
                          "evidence": "datasheet"}, recorded_at=NOW)
    led = labels.load(p)
    assert split_decided([("bme680", "bmp280")], led, as_of=NOW, valid_at=NOW)[0] == [("bme680", "bmp280")]


def _ledger(tmp_path, *records, when=NOW):
    p = tmp_path / "l.jsonl"
    for r in records:
        labels.append(p, {"source": "s", "regime": "user_typed", "evidence": "x", **r}, recorded_at=when)
    return labels.load(p)


def test_not_an_entity_decides_every_pair_it_is_in(tmp_path):
    led = _ledger(tmp_path, {"action": "not_an_entity", "key": "test"})
    open_pairs, decided = split_decided([("tesst", "test"), ("test", "text")], led, as_of=NOW, valid_at=NOW)
    assert open_pairs == [] and {why for why, _ in decided.values()} == {"not_an_entity"}


def test_scoped_verdicts_do_not_decide_key_pairs(tmp_path):
    led = _ledger(tmp_path,
                  {"action": "same_as", "key": "hhdc1080", "canonical": "hdc1080", "entity_id": "device-1"},
                  {"action": "distinct_from", "key": "hdc1008", "other": "hdc1080", "label": "lab rig"})
    pairs = [("hdc1080", "hhdc1080"), ("hdc1008", "hdc1080")]
    assert split_decided(pairs, led, as_of=NOW, valid_at=NOW)[0] == pairs


def test_suppression_respects_both_time_axes(tmp_path):
    led = _ledger(tmp_path, {"action": "distinct_from", "key": "hdc1008", "other": "hdc1080",
                             "valid_from": "2026-06-01T00:00:00Z"}, when="2026-08-09T00:00:00Z")
    pair = [("hdc1008", "hdc1080")]
    # Recorded 8/9: a queue built as of 8/1 still shows the pair.
    assert split_decided(pair, led, as_of="2026-08-01T00:00:00Z", valid_at=NOW)[0] == pair
    # Valid from 6/1: readings from before then are not covered by the verdict.
    assert split_decided(pair, led, as_of=NOW, valid_at="2026-05-01T00:00:00Z")[0] == pair
    assert split_decided(pair, led, as_of=NOW, valid_at=NOW)[0] == []


def test_ledger_needs_both_times_and_times_need_a_ledger(tmp_path):
    led = _ledger(tmp_path, {"action": "is_entity", "key": "hdc1080"})
    with pytest.raises(ValueError, match="both required"):
        candidate_pairs(["hdc1080", "hdc1008"], ledger=led, as_of=NOW)
    with pytest.raises(ValueError, match="only mean something with a ledger"):
        candidate_pairs(["hdc1080", "hdc1008"], as_of=NOW)
    assert candidate_pairs(["hdc1080", "hdc1008"], ledger=led, as_of=NOW, valid_at=NOW) == [("hdc1008", "hdc1080")]
