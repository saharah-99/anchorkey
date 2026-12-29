# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
Silver as one Parquet file (`anchorkey export`). Needs the `duckdb` extra; nothing else here does.

    export(root, dest)

An EXPORT, not the store. The JSON Lines files stay the record: they need no library to read, and the
promise that a build can be made again byte for byte rests on them. A Parquet file holds the same rows
in a fraction of the space and is much faster to query, but its bytes depend on the DuckDB version. Make
it again after a build; it is replaced whole.

COLUMNS are silver's, sorted by channel and time, with one difference. A silver `value` is a number
where the reading is one and text otherwise, and a Parquet column has one type. So `value` is the number
(null if the reading was not one) and `value_text` is the text (null if it was).

The file says which build it came from: that build's manifest is in the Parquet metadata, under
`anchorkey_build` (SELECT * FROM parquet_kv_metadata('silver.parquet')).
"""

from __future__ import annotations

import json
import os
from pathlib import Path

from . import silver, store

__all__ = ["ExportRefused", "export", "COLUMNS"]

COLUMNS = {
    "source": "VARCHAR", "entity_id": "VARCHAR", "sensor_id": "VARCHAR", "observed_at": "TIMESTAMPTZ",
    "value": "JSON", "unit": "VARCHAR", "typed_name": "VARCHAR", "title": "VARCHAR", "natural_key": "VARCHAR",
    "anchor_id": "VARCHAR", "resolution": "VARCHAR", "evidence_grade": "VARCHAR", "verdict_seq": "BIGINT",
    "identity_bracketed": "BOOLEAN", "deadband_status": "VARCHAR", "deadband_kept": "BOOLEAN", "pinned": "BOOLEAN",
    "server_time": "TIMESTAMPTZ", "record_key": "VARCHAR", "capture_sha256": "VARCHAR",
    "identity_capture_sha256": "VARCHAR",
}


class ExportRefused(RuntimeError):
    """The export will not run; the message says what to do."""


def _count(files: list[Path]) -> int:
    """Rows on disk, counted without DuckDB. Every file must have exactly the fields in COLUMNS: a
    field DuckDB was not told about would be left out without a word."""
    n = 0
    for f in files:
        with open(f, "rb") as lines:
            for i, line in enumerate(lines):
                if i == 0 and (odd := json.loads(line).keys() ^ COLUMNS.keys()):
                    raise ExportRefused(f"{f} does not have the fields this export knows: {', '.join(sorted(odd))}")
                n += 1
    return n


def export(root: str | Path, dest: str | Path, *, lock_timeout: float = 600.0) -> dict:
    """Write the store's silver rows to the Parquet file `dest`, replacing it whole."""
    try:
        import duckdb
    except ImportError:
        raise ExportRefused('the export needs DuckDB: pip install -e ".[duckdb]"') from None
    root, dest = Path(root), Path(dest)
    base = root / "silver"
    if dest.is_dir():
        raise ExportRefused(f"{dest} is a folder; name a file")
    if dest.resolve().is_relative_to(base.resolve()):
        raise ExportRefused("export to a file outside the store's silver folder")
    with store.StoreLock(root, timeout=lock_timeout):          # no build may change the rows meanwhile
        if store.read_marker(root, silver.BUILDING) is not None:
            raise ExportRefused("the last silver build did not finish; run `anchorkey silver` first")
        builds = silver.read_builds(root)
        files = sorted((base / "readings").rglob("*.jsonl"))
        if not builds or not files:
            raise ExportRefused(f"no silver rows in {root}; run `anchorkey silver` first")
        rows = _count(files)
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_name(dest.name + ".tmp")
        text = lambda s: "'" + str(s).replace("'", "''") + "'"
        con = duckdb.connect()
        try:
            con.execute("SET VARIABLE files = ?", [[f.as_posix() for f in files]])
            number = "json_type(value) IN ('DOUBLE', 'BIGINT', 'UBIGINT', 'HUGEINT')"
            columns = ", ".join(f"{n}: '{t}'" for n, t in COLUMNS.items())
            con.execute(f"""
                COPY (
                    SELECT * REPLACE (CASE WHEN {number} THEN CAST(value AS DOUBLE) END AS value),
                           CASE WHEN NOT {number} THEN value ->> '$' END AS value_text
                    FROM read_json(getvariable('files'), format = 'newline_delimited', columns = {{{columns}}})
                    ORDER BY source, entity_id, sensor_id, observed_at, record_key
                ) TO {text(tmp.as_posix())}
                (FORMAT parquet, COMPRESSION zstd,
                 KV_METADATA {{anchorkey_build: {text(json.dumps(builds[-1], sort_keys=True))}}})""")
            written = con.execute("SELECT count(*) FROM read_parquet(?)", [tmp.as_posix()]).fetchone()[0]
            if written != rows:
                raise ExportRefused(f"silver has {rows} rows and the Parquet file {written}; nothing was replaced")
            os.replace(tmp, dest)
        finally:
            con.close()
            tmp.unlink(missing_ok=True)
    return {"build": builds[-1]["build"], "rows": rows, "bytes": dest.stat().st_size, "to": str(dest)}
