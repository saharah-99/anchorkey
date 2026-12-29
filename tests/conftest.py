# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
Shared fixtures. The Paper 2 ground-truth catalog, translated into label-ledger verdicts, is used
by both the ledger tests and the candidate-queue tests, so the translation lives here once.
"""

from __future__ import annotations

import csv
from datetime import datetime
from pathlib import Path

import pytest

from anchorkey import labels

ROOT = Path(__file__).resolve().parents[1]
CATALOG = ROOT / "data" / "ground_truth_catalog.csv"


def _accessed(row) -> str:
    return datetime.strptime(row["accessed"], "%m/%d/%Y").strftime("%Y-%m-%dT00:00:00Z")


def catalog_rows() -> dict[str, dict]:
    with open(CATALOG, newline="", encoding="utf-8") as fh:
        return {r["normalized_key"]: r for r in csv.DictReader(fh)}


def catalog_to_records(rows: dict[str, dict]) -> list[tuple[str, dict]]:
    """Translate the catalog into (recorded_at, verdict) pairs, in recorded order.

    Derived from the verdict columns only (claimed_status, verdict, used_in_pair). The
    `pair_role` column is left out so the tests can use it as an independent check.
      * REAL + CONFIRMED                       -> is_entity, recorded when the datasheet was read
      * a pair of two such parts               -> distinct_from
      * a pair of a CONFIRMED non-part and a part -> same_as (the typo refers to the part)
      * anything with an UNCERTAIN side        -> no verdict: undecided stays undecided
    """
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
            continue
        if a in real and b in real:
            out.append((max(_accessed(rows[a]), _accessed(rows[b])),
                        {"source": src, "action": "distinct_from", "regime": "user_typed",
                         "key": a, "other": b, "evidence": "data/ground_truth_catalog.csv"}))
        else:
            typo, part = (a, b) if b in real else (b, a)
            out.append((_accessed(rows[typo]), {"source": src, "action": "same_as", "regime": "user_typed",
                                                "key": typo, "canonical": part,
                                                "evidence": "data/ground_truth_catalog.csv"}))
    out.sort(key=lambda t: t[0])                      # recorded_at never decreases
    return out


@pytest.fixture
def paper2_catalog() -> dict[str, dict]:
    return catalog_rows()


@pytest.fixture
def paper2_ledger(tmp_path, paper2_catalog) -> Path:
    """A ledger file holding the catalog's verdicts, written through labels.append()."""
    path = tmp_path / "paper2-catalog.jsonl"
    for when, rec in catalog_to_records(paper2_catalog):
        labels.append(path, rec, recorded_at=when)
    return path
