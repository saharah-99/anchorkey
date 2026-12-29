# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
Tests for the Parquet export (pipeline.export): the file holds exactly silver's rows, says which build it
came from, and a refused export leaves the previous file alone. Skipped without the `duckdb` extra.
"""

from __future__ import annotations

import datetime as dt
import json
import sys

import pytest

duckdb = pytest.importorskip("duckdb")

from anchorkey import cli  # noqa: E402
from anchorkey.pipeline import silver, store  # noqa: E402
from anchorkey.pipeline.export import COLUMNS, ExportRefused, export  # noqa: E402

from test_silver import is_sds, two_boxes  # noqa: E402

TIMES = ("observed_at", "server_time")


@pytest.fixture
def world(tmp_path):
    w = two_boxes(tmp_path)
    w.say(is_sds)
    w.pull()
    w.build()
    return w


def silver_rows(root) -> list[dict]:
    """Silver's rows read without DuckDB, as the export should give them back."""
    out = []
    for f in sorted((root / "silver" / "readings").rglob("*.jsonl")):
        for line in f.read_text(encoding="utf-8").splitlines():
            r = json.loads(line)
            v = r["value"]
            r["value"], r["value_text"] = (None, v) if isinstance(v, str) else (None if v is None else float(v), None)
            for t in TIMES:
                r[t] = r[t] and dt.datetime.fromisoformat(r[t].replace("Z", "+00:00")).timestamp()
            out.append(r)
    return sorted(out, key=lambda r: r["record_key"])


def parquet_rows(path) -> list[dict]:
    times = ", ".join(f"epoch({t}) AS {t}" for t in TIMES)
    cur = duckdb.execute(f"SELECT * REPLACE ({times}) FROM read_parquet(?) ORDER BY record_key", [str(path)])
    names = [d[0] for d in cur.description]
    return [dict(zip(names, r)) for r in cur.fetchall()]


def test_every_row_and_value_is_silvers(world, tmp_path):
    f = next((world.root / "silver" / "readings").rglob("*.jsonl"))
    lines = [json.loads(l) for l in f.read_text(encoding="utf-8").splitlines()]
    lines[0]["value"], lines[1]["value"], lines[2]["value"], lines[3]["value"] = "Lautst\u00e4rke 'x'", None, 7, "12"
    f.write_text("".join(json.dumps(l, ensure_ascii=False) + "\n" for l in lines), encoding="utf-8")

    to = tmp_path / "it's here" / "silver.parquet"
    out = export(world.root, to)
    want, got = silver_rows(world.root), parquet_rows(to)
    assert got == want and out["rows"] == len(want) > 100
    assert {"Lautst\u00e4rke 'x'", "12"} == {r["value_text"] for r in got} - {None}
    assert set(got[0]) == {*COLUMNS, "value_text"}
    meta = dict(duckdb.execute("SELECT decode(key), decode(value) FROM parquet_kv_metadata(?)", [str(to)]).fetchall())
    assert json.loads(meta["anchorkey_build"]) == silver.read_builds(world.root)[-1]


def test_a_refused_export_leaves_the_old_file_alone(world, tmp_path):
    to = tmp_path / "silver.parquet"
    export(world.root, to)
    before = to.read_bytes()

    store.write_marker(world.root, {"as_of": "x"}, silver.BUILDING)
    with pytest.raises(ExportRefused, match="did not finish"):
        export(world.root, to)
    store.remove_marker(world.root, silver.BUILDING)

    f = next((world.root / "silver" / "readings").rglob("*.jsonl"))
    good = f.read_text(encoding="utf-8")
    f.write_text(good.replace("{", '{"new_field":1,', 1), encoding="utf-8")
    with pytest.raises(ExportRefused, match="new_field"):                 # never dropped without a word
        export(world.root, to)
    f.write_text(good, encoding="utf-8")

    with pytest.raises(ExportRefused, match="outside"):
        export(world.root, world.root / "silver" / "silver.parquet")
    assert to.read_bytes() == before and not list(tmp_path.glob("*.tmp"))


def test_the_command_exports_and_refuses(world, tmp_path, monkeypatch, capsys):
    to = tmp_path / "s.parquet"
    assert cli.main(["export", "--out", str(world.root), "--to", str(to)]) == 0
    assert json.loads(capsys.readouterr().out)["rows"] == len(silver_rows(world.root)) and to.is_file()
    assert cli.main(["export", "--out", str(tmp_path / "typo"), "--to", str(to)]) == 1
    assert "not a store" in capsys.readouterr().err
    monkeypatch.setitem(sys.modules, "duckdb", None)                      # as if it were not installed
    assert cli.main(["export", "--out", str(world.root), "--to", str(to)]) == 1
    assert "[duckdb]" in capsys.readouterr().err
