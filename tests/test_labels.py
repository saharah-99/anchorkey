# anchorkey: research/educational reference implementation for a technical paper series.
# Provided as-is under Apache-2.0 (no warranty); a personal learning project, not a commercial product.
"""
Tests for the effective-dated label ledger (anchorkey.labels) and its CLI.

The ledger's promises, each pinned below:
  * it is append-only and every PREFIX is valid, so any `as_of` sees a consistent set of verdicts;
  * `as_of` (transaction time) and `valid_at` (valid time) are separate axes;
  * the hash of what was visible at `as_of` survives later appends and catches rewrites;
  * keys are checked by identity regime;
  * the Paper 2 ground-truth catalog loads as a ledger without contradiction (dogfood).
"""

from __future__ import annotations

import csv
import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

from anchorkey import labels
from anchorkey.cli import main as cli_main
from anchorkey.labels import LedgerError

_ROOT = Path(__file__).resolve().parents[1]

T1 = "2026-01-01T00:00:00Z"
T2 = "2026-02-01T00:00:00Z"
T3 = "2026-03-01T00:00:00Z"
T4 = "2026-04-01T00:00:00Z"


def verdict(action="is_entity", key="hdc1080", **kw):
    rec = {"source": "opensensemap", "action": action, "regime": "user_typed", "key": key,
           "evidence": "https://www.ti.com/lit/gpn/HDC1080"}
    rec.update(kw)
    return rec


@pytest.fixture
def ledger_path(tmp_path):
    return tmp_path / "opensensemap.jsonl"


def write_lines(path: Path, objs, eol="\n"):
    path.write_bytes("".join(json.dumps(o) + eol for o in objs).encode("utf-8"))


# --------------------------------------------------------------------------- #
# Appending and reading back.
# --------------------------------------------------------------------------- #
def test_append_assigns_seq_and_recorded_at_and_reads_back(ledger_path):
    e1 = labels.append(ledger_path, verdict(), recorded_at=T1)
    e2 = labels.append(ledger_path, verdict("same_as", "hhdc1080", canonical="hdc1080"), recorded_at=T2)
    assert (e1.seq, e2.seq) == (1, 2)
    led = labels.load(ledger_path)
    assert led.entries == (e1, e2)
    first = json.loads(ledger_path.read_text(encoding="utf-8").splitlines()[0])
    assert first["recorded_at"] == T1
    assert first["valid_from"] is None and first["valid_to"] is None  # unbounded is written out


def test_append_defaults_recorded_at_to_now_utc(ledger_path):
    before = datetime.now(timezone.utc).replace(microsecond=0)
    e = labels.append(ledger_path, verdict())
    assert before <= e.recorded_at <= datetime.now(timezone.utc)


def test_append_refuses_caller_supplied_seq(ledger_path):
    with pytest.raises(ValueError):
        labels.append(ledger_path, {**verdict(), "seq": 5})


def test_refused_append_writes_nothing(ledger_path):
    labels.append(ledger_path, verdict(), recorded_at=T1)
    before = ledger_path.read_bytes()
    with pytest.raises(LedgerError):
        labels.append(ledger_path, verdict("not_an_entity"), recorded_at=T2)  # same target, overlapping
    assert ledger_path.read_bytes() == before


def test_written_file_has_no_bom_and_lf_endings(ledger_path):
    labels.append(ledger_path, verdict(), recorded_at=T1)
    data = ledger_path.read_bytes()
    assert not data.startswith(b"\xef\xbb\xbf")
    assert b"\r" not in data and data.endswith(b"\n")


# --------------------------------------------------------------------------- #
# Line-level contract.
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("record, fragment", [
    (verdict("merge_if_close"), "not one of"),                 # the enum is closed
    ({**verdict(), "threshold": 0.9}, "not allowed"),          # no unknown fields
    ({k: v for k, v in verdict().items() if k != "evidence"}, "requires: evidence"),
    (verdict("same_as", "hhdc1080"), "requires: canonical"),
    (verdict("distinct_from", "hdc1008"), "requires: other"),
    (verdict("same_as", "hdc1080", canonical="hdc1080"), "canonical is the key itself"),
    (verdict(valid_from=T2, valid_to=T1), "earlier than valid_to"),
    (verdict(valid_from="2026-01-01"), "UTC timestamp"),
    (verdict(regime="fuzzy"), "regime"),
])
def test_bad_entries_are_refused(ledger_path, record, fragment):
    with pytest.raises(LedgerError) as exc:
        labels.append(ledger_path, record, recorded_at=T1)
    assert fragment in str(exc.value)
    assert not ledger_path.exists()


def test_validate_reports_every_problem_with_line_numbers(ledger_path):
    write_lines(ledger_path, [
        {"seq": 1, "recorded_at": T2, **verdict()},
        {"seq": 3, "recorded_at": T1, **verdict("is_entity", "hdc1008")},   # gap + time goes back
        {"seq": 3, "recorded_at": T3, **verdict(), "source": "smartcitizen"},
    ])
    problems = labels.validate(ledger_path)
    text = "\n".join(problems)
    assert "line 2: seq is 3, expected 2" in text
    assert "line 2: recorded_at" in text and "never decreases" in text
    assert "line 3: source 'smartcitizen'" in text


def test_bom_is_refused_with_a_useful_message(ledger_path):
    ledger_path.write_bytes(b"\xef\xbb\xbf" + json.dumps({"seq": 1, "recorded_at": T1, **verdict()}).encode())
    assert "byte-order mark" in labels.validate(ledger_path)[0]


def test_blank_and_non_json_lines_are_refused(ledger_path):
    ledger_path.write_bytes(b'{"seq": 1}\n\nnot json\n')
    text = "\n".join(labels.validate(ledger_path))
    assert "line 2: blank line" in text and "line 3: not valid JSON" in text


# --------------------------------------------------------------------------- #
# Keys by regime (D-037).
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("key", ["HDC1080", "hdc 1080", "hdc-1080", "", "   "])
def test_user_typed_keys_must_already_be_natural_keys(ledger_path, key):
    with pytest.raises(LedgerError):
        labels.append(ledger_path, verdict(key=key), recorded_at=T1)


@pytest.mark.parametrize("regime", ["platform_keyed", "curated"])
@pytest.mark.parametrize("key", ["sck:2,1", "SDS_011", "PMS-5003", "Sensor Kit 2.1"])
def test_platform_and_curated_keys_are_kept_verbatim(ledger_path, regime, key):
    e = labels.append(ledger_path, verdict(key=key, regime=regime), recorded_at=T1)
    assert labels.load(ledger_path).entries[0].key == key == e.key


@pytest.mark.parametrize("key", [" sck:2,1", "sck:2,1\t", "sck:​2,1", "sck:2,1\x00"])
def test_verbatim_keys_still_refuse_padding_and_invisible_characters(ledger_path, key):
    with pytest.raises(LedgerError):
        labels.append(ledger_path, verdict(key=key, regime="platform_keyed"), recorded_at=T1)


# --------------------------------------------------------------------------- #
# Valid time: overlap, corrections, acyclicity, contradictions.
# --------------------------------------------------------------------------- #
def test_adjacent_ranges_do_not_overlap_because_valid_to_is_exclusive(ledger_path):
    labels.append(ledger_path, verdict(valid_to=T2), recorded_at=T1)
    labels.append(ledger_path, verdict("not_an_entity", valid_from=T2), recorded_at=T1)
    led = labels.load(ledger_path)
    assert led.resolve("hdc1080", valid_at=T1, as_of=T4).action == "is_entity"
    assert led.resolve("hdc1080", valid_at=T2, as_of=T4).action == "not_an_entity"


def test_overlapping_verdicts_for_one_target_are_refused(ledger_path):
    labels.append(ledger_path, verdict(valid_from=T1, valid_to=T3), recorded_at=T1)
    with pytest.raises(LedgerError, match="already has a live is_entity"):
        labels.append(ledger_path, verdict("same_as", canonical="hdc1008", valid_from=T2), recorded_at=T2)


def test_correction_is_retract_then_readd(ledger_path):
    labels.append(ledger_path, verdict("same_as", "hhdc1080", canonical="hdc1008"), recorded_at=T1)
    labels.append(ledger_path, {"source": "opensensemap", "action": "retract", "retracts": 1,
                                "reason": "wrong canonical; the extra h is next to the d"}, recorded_at=T2)
    labels.append(ledger_path, verdict("same_as", "hhdc1080", canonical="hdc1080"), recorded_at=T2)
    led = labels.load(ledger_path)
    # Before the correction was recorded, the ledger said hdc1008; afterwards, hdc1080.
    assert led.resolve("hhdc1080", valid_at=T1, as_of=T1).canonical == "hdc1008"
    assert led.resolve("hhdc1080", valid_at=T1, as_of=T3).canonical == "hdc1080"


def test_readd_before_retract_is_refused_because_every_prefix_must_be_valid(ledger_path):
    write_lines(ledger_path, [
        {"seq": 1, "recorded_at": T1, **verdict("same_as", "hhdc1080", canonical="hdc1008")},
        {"seq": 2, "recorded_at": T2, **verdict("same_as", "hhdc1080", canonical="hdc1080")},
        {"seq": 3, "recorded_at": T2, "source": "opensensemap", "action": "retract", "retracts": 1,
         "reason": "wrong"},
    ])
    # The final state is consistent, but a run with as_of between lines 2 and 3 would not be.
    assert any("line 2" in p and "retract it first" in p for p in labels.validate(ledger_path))


@pytest.mark.parametrize("retracts, fragment", [(7, "does not exist"), (2, "itself a retract"), (1, "already retracted")])
def test_bad_retracts(ledger_path, retracts, fragment):
    labels.append(ledger_path, verdict(), recorded_at=T1)
    labels.append(ledger_path, {"source": "opensensemap", "action": "retract", "retracts": 1, "reason": "x"}, recorded_at=T1)
    with pytest.raises(LedgerError, match=fragment):
        labels.append(ledger_path, {"source": "opensensemap", "action": "retract", "retracts": retracts,
                                    "reason": "x"}, recorded_at=T1)


def test_one_hop_only_no_alias_chains_either_way(ledger_path):
    labels.append(ledger_path, verdict("same_as", "hhdc1080", canonical="hdc1080"), recorded_at=T1)
    with pytest.raises(LedgerError, match="one hop only"):   # canonical is itself an alias
        labels.append(ledger_path, verdict("same_as", "hhhdc1080", canonical="hhdc1080"), recorded_at=T1)
    with pytest.raises(LedgerError, match="one hop only"):   # alias would become a canonical
        labels.append(ledger_path, verdict("same_as", "hdc1080", canonical="hdc1008"), recorded_at=T1)
    with pytest.raises(LedgerError, match="one hop only"):   # a two-cycle
        labels.append(ledger_path, verdict("same_as", "hdc1080", canonical="hhdc1080"), recorded_at=T1)


def test_canonical_cannot_be_not_an_entity(ledger_path):
    labels.append(ledger_path, verdict("not_an_entity", "test"), recorded_at=T1)
    with pytest.raises(LedgerError, match="not_an_entity"):
        labels.append(ledger_path, verdict("same_as", "tset", canonical="test"), recorded_at=T1)


def test_same_as_and_distinct_from_on_one_pair_contradict(ledger_path):
    labels.append(ledger_path, verdict("distinct_from", "hdc1008", other="hdc1080"), recorded_at=T1)
    with pytest.raises(LedgerError, match="contradicts"):
        labels.append(ledger_path, verdict("same_as", "hdc1080", canonical="hdc1008"), recorded_at=T1)
    with pytest.raises(LedgerError, match="already marked distinct"):
        labels.append(ledger_path, verdict("distinct_from", "hdc1080", other="hdc1008"), recorded_at=T1)


def test_device_scoped_conflict_verdict_coexists_with_key_level_distinct(ledger_path):
    """A Smart Citizen style conflict: one device's platform key says one kit, its name another.
    The kits are still distinct models; only this device is re-keyed."""
    kw = dict(regime="platform_keyed")
    labels.append(ledger_path, verdict("distinct_from", "sck:2,2", other="sck:2,1", **kw), recorded_at=T1)
    labels.append(ledger_path, verdict("is_entity", "sck:2,2", **kw), recorded_at=T1)
    labels.append(ledger_path, verdict("same_as", "sck:2,2", canonical="sck:2,1", label="2.1 TwinAir #1",
                                       entity_id="device-0042", **kw), recorded_at=T1)
    led = labels.load(ledger_path)
    this_one = led.resolve("sck:2,2", valid_at=T2, as_of=T2, label="2.1 TwinAir #1", entity_id="device-0042")
    any_other = led.resolve("sck:2,2", valid_at=T2, as_of=T2, label="2.2 Kit", entity_id="device-0099")
    assert this_one.canonical == "sck:2,1" and this_one.specificity == 3
    assert any_other.action == "is_entity"


# --------------------------------------------------------------------------- #
# Transaction time (as_of) and hashing.
# --------------------------------------------------------------------------- #
def test_as_of_hides_later_verdicts(ledger_path):
    labels.append(ledger_path, verdict(), recorded_at=T1)
    labels.append(ledger_path, verdict("same_as", "hhdc1080", canonical="hdc1080"), recorded_at=T3)
    led = labels.load(ledger_path)
    assert led.resolve("hhdc1080", valid_at=T1, as_of=T2) is None          # not yet recorded
    assert led.resolve("hhdc1080", valid_at=T1, as_of=T3).canonical == "hdc1080"


def test_as_of_must_be_unambiguous(ledger_path):
    labels.append(ledger_path, verdict(), recorded_at=T1)
    led = labels.load(ledger_path)
    with pytest.raises(ValueError, match="timezone-aware"):
        led.view(as_of=datetime(2026, 1, 2))
    with pytest.raises(ValueError, match="UTC timestamp"):
        led.view(as_of="2026-01-02")
    with pytest.raises(TypeError):
        led.view()  # as_of is mandatory


def test_prefix_hash_survives_appends_and_catches_rewrites(ledger_path):
    labels.append(ledger_path, verdict(), recorded_at=T1)
    pinned = labels.load(ledger_path).sha256(as_of=T2)
    labels.append(ledger_path, verdict("same_as", "hhdc1080", canonical="hdc1080"), recorded_at=T3)
    assert labels.load(ledger_path).sha256(as_of=T2) == pinned          # later append: unchanged
    assert labels.load(ledger_path).sha256() != pinned                  # whole file: changed

    text = ledger_path.read_text(encoding="utf-8").replace("HDC1080", "HDC1008", 1)
    ledger_path.write_text(text, encoding="utf-8", newline="\n")       # rewrite history
    assert labels.load(ledger_path).sha256(as_of=T2) != pinned


def test_hash_ignores_crlf_checkouts(tmp_path):
    objs = [{"seq": 1, "recorded_at": T1, **verdict()}]
    lf, crlf = tmp_path / "lf.jsonl", tmp_path / "crlf.jsonl"
    write_lines(lf, objs, "\n")
    write_lines(crlf, objs, "\r\n")
    assert lf.read_bytes() != crlf.read_bytes()
    assert labels.load(lf).sha256() == labels.load(crlf).sha256()


# --------------------------------------------------------------------------- #
# export_mapping (D-031).
# --------------------------------------------------------------------------- #
def test_export_mapping_is_a_plain_table_of_resolutions(ledger_path):
    labels.append(ledger_path, verdict(), recorded_at=T1)
    labels.append(ledger_path, verdict("same_as", "hhdc1080", canonical="hdc1080", valid_from=T1), recorded_at=T1)
    labels.append(ledger_path, verdict("not_an_entity", "test"), recorded_at=T1)
    labels.append(ledger_path, verdict("distinct_from", "hdc1008", other="hdc1080"), recorded_at=T1)
    labels.append(ledger_path, verdict("is_entity", "sds011"), recorded_at=T3)

    rows = labels.export_mapping(ledger_path, as_of=T2)
    assert all(tuple(r) == labels.MAPPING_COLUMNS for r in rows)
    by_key = {r["key"]: r for r in rows}
    assert set(by_key) == {"hdc1080", "hhdc1080", "test"}       # no distinct_from row, no later row
    assert by_key["hdc1080"]["canonical_key"] == "hdc1080"
    assert by_key["hhdc1080"]["canonical_key"] == "hdc1080"
    assert by_key["hhdc1080"]["valid_from"] == T1 and by_key["hhdc1080"]["valid_to"] is None
    assert by_key["test"]["canonical_key"] is None
    digest = labels.load(ledger_path).sha256(as_of=T2)
    assert {(r["as_of"], r["ledger_sha256"]) for r in rows} == {(T2, digest)}
    # Plain scalars only, so it can go straight to CSV / DuckDB / a DataFrame.
    assert all(v is None or isinstance(v, (str, int)) for r in rows for v in r.values())


# --------------------------------------------------------------------------- #
# CLI (D-026, D-038).
# --------------------------------------------------------------------------- #
def test_cli_add_and_validate(ledger_path, capsys):
    base = ["labels", "add", str(ledger_path), "--source", "opensensemap", "--regime", "user_typed",
            "--evidence", "https://www.ti.com/lit/gpn/HDC1080", "--recorded-at", T1]
    assert cli_main(base + ["--action", "is_entity", "--key", "hdc1080"]) == 0
    assert cli_main(base + ["--action", "same_as", "--key", "hhdc1080", "--canonical", "hdc1080"]) == 0
    assert cli_main(["labels", "validate", str(ledger_path)]) == 0
    out = capsys.readouterr().out
    assert "added seq 2 (same_as)" in out and f"OK {ledger_path}: 2 entries (2 live)" in out

    before = ledger_path.read_bytes()
    assert cli_main(base + ["--action", "is_entity", "--key", "HDC1080"]) == 1
    assert "REFUSED" in capsys.readouterr().err
    assert ledger_path.read_bytes() == before


def test_cli_validate_fails_on_an_invalid_ledger(ledger_path, capsys):
    ledger_path.write_bytes(b"not json\n")
    assert cli_main(["labels", "validate", str(ledger_path)]) == 1
    assert "INVALID" in capsys.readouterr().out


def test_console_script_is_declared():
    import tomllib
    meta = tomllib.loads((_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    assert meta["project"]["scripts"]["anchorkey"] == "anchorkey.cli:main"


# --------------------------------------------------------------------------- #
# Dogfood: Paper 2's datasheet-verified catalog as a ledger (D-031).
# --------------------------------------------------------------------------- #
def _catalog_rows():
    with open(_ROOT / "data" / "ground_truth_catalog.csv", newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def _accessed(row) -> str:
    return datetime.strptime(row["accessed"], "%m/%d/%Y").strftime("%Y-%m-%dT00:00:00Z")


def catalog_to_records():
    """Translate the catalog into verdicts. Derived from the verdict columns only; the
    `pair_role` column is then used as an independent check on the translation."""
    rows = {r["normalized_key"]: r for r in _catalog_rows()}
    decided = {k: r for k, r in rows.items() if r["verdict"] == "CONFIRMED"}
    real = {k for k, r in decided.items() if r["claimed_status"] == "REAL"}
    src = "paper2-catalog"
    out = []
    for k in sorted(real):
        out.append((_accessed(rows[k]), {"source": src, "action": "is_entity", "regime": "user_typed",
                                         "key": k, "evidence": rows[k]["datasheet_url"]}))
    pairs = {tuple(sorted(p.split("|"))) for r in rows.values()
             for p in (s.strip() for s in r["used_in_pair"].split(";")) if p}
    for a, b in sorted(pairs):
        if a not in decided or b not in decided:
            continue                                  # an undecided side stays undecided
        when = max(_accessed(rows[a]), _accessed(rows[b]))
        if a in real and b in real:
            out.append((when, {"source": src, "action": "distinct_from", "regime": "user_typed",
                               "key": a, "other": b, "evidence": "data/ground_truth_catalog.csv"}))
        else:
            typo, part = (a, b) if b in real else (b, a)
            out.append((_accessed(rows[typo]), {"source": src, "action": "same_as", "regime": "user_typed",
                                                "key": typo, "canonical": part,
                                                "evidence": "data/ground_truth_catalog.csv"}))
    out.sort(key=lambda t: t[0])                      # recorded_at never decreases
    return out, rows


def test_paper2_catalog_loads_as_a_valid_ledger(tmp_path):
    path = tmp_path / "paper2-catalog.jsonl"
    records, rows = catalog_to_records()
    for when, rec in records:
        labels.append(path, rec, recorded_at=when)
    assert labels.validate(path) == []

    led = labels.load(path)
    actions = [e.action for e in led.entries]
    assert actions.count("is_entity") == 12          # 12 real parts
    assert actions.count("same_as") == 3             # 3 confirmed non-parts, each a typo of a real part
    assert actions.count("distinct_from") == 7

    # The translation agrees with the catalog's own pair_role column.
    for e in led.entries:
        if e.action == "distinct_from":
            assert "DISTINCT" in rows[e.key]["pair_role"] and "DISTINCT" in rows[e.other]["pair_role"]
        if e.action == "same_as":
            assert "TYPO" in rows[e.key]["pair_role"]

    now = "2026-12-01T00:00:00Z"
    assert led.resolve("hhdc1080", valid_at=now, as_of=now).canonical == "hdc1080"
    assert led.resolve("sds1001", valid_at=now, as_of=now).canonical == "sds011"
    assert led.resolve("bmp200", valid_at=now, as_of=now) is None    # UNCERTAIN: never guessed
    # Transaction time is real here: the typo verdicts were recorded (7/18) before the datasheets
    # for most real parts were checked (8/3 onwards).
    early = "2026-07-19T00:00:00Z"
    assert {e.action for e in led.view(as_of=early)} == {"same_as"}
    mapping = labels.export_mapping(led, as_of=now)
    assert len(mapping) == 15 and {r["canonical_key"] for r in mapping if r["resolution"] == "same_as"} == {"hdc1080", "sds011"}
