# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
The DuckDB example runs, and its join does what the README says: two typed spellings of one part
resolve to that part; a key nobody has adjudicated shows as "(awaiting review)". Skipped when the
`duckdb` extra is not installed.
"""

from __future__ import annotations

import runpy
from pathlib import Path

import pytest

duckdb = pytest.importorskip("duckdb")

from anchorkey.pipeline.sink import write_identity, write_readings  # noqa: E402

EXAMPLES = Path(__file__).resolve().parents[1] / "examples"


def sensor(box, sid, typed, unit, values, minute0=0):
    obs = [{"source": "opensensemap", "field": "sensor_model", "regime": "user_typed", "entity_id": box,
            "sensor_id": sid, "raw": typed, "key": typed.replace(" ", "").lower(), "label": None, "status": "ok"},
           {"source": "opensensemap", "field": "unit", "regime": "user_typed", "entity_id": box,
            "sensor_id": sid, "raw": unit, "key": unit.lower(), "label": None, "status": "ok"}]
    rows = [{"source": "opensensemap", "entity_id": box, "sensor_id": sid,
             "observed_at": f"2026-12-05T10:{minute0 + i:02d}:00.000Z", "value": v} for i, v in enumerate(values)]
    return obs, rows


def test_typed_spellings_join_to_one_part_and_unknowns_await_review(tmp_path, capsys):
    obs, rows = [], []
    for o, r in (sensor("b1", "s1", "SDS 011", "µg/m³", ["10.00", "12.00"]),
                 sensor("b2", "s2", "SDS011", "µg/m³", [14.0, 16.0]),
                 sensor("b3", "s3", "PMS7003", "µg/m³", ["5.0"])):
        obs += o
        rows += r
    write_identity(tmp_path, obs)
    write_readings(tmp_path, rows)
    ns = runpy.run_path(str(EXAMPLES / "duckdb_join.py"))
    assert ns["main"]([str(tmp_path)]) == 0
    con = duckdb.connect()
    con.execute("SET VARIABLE out = ?", [tmp_path.resolve().as_posix()])
    res = con.sql((EXAMPLES / "sql" / "what_was_measured.sql").read_text(encoding="utf-8")).fetchall()
    parts = {(r[0], r[2]): (r[4], r[5], r[6]) for r in res}       # (typed, part) -> sensors, readings, mean
    assert parts[("SDS 011", "sds011")] == (1, 2, 11.0)           # text values become numbers
    assert parts[("SDS011", "sds011")] == (1, 2, 15.0)
    assert parts[("PMS7003", "(awaiting review)")][1] == 1
    assert (tmp_path / "mapping" / "opensensemap.csv").is_file()
