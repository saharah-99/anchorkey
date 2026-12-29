# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
See the data in SQL: join what `anchorkey run` stored to the label ledger, in DuckDB.

    pip install -e ".[duckdb]"
    anchorkey run --source opensensemap --entities examples/boxes.txt --out anchorkey-out
    python examples/duckdb_join.py anchorkey-out

Three steps, each one plain files you can open:
  1. a small label ledger (anchorkey.labels), each verdict backed by a manufacturer datasheet;
  2. the ledger exported as a table (anchorkey.labels.export_mapping) to mapping/opensensemap.csv;
  3. examples/sql/what_was_measured.sql, run by DuckDB over the readings and identity files.

The kernel needs no DuckDB; this example does (the `duckdb` extra).
"""

from __future__ import annotations

import csv
import sys
from pathlib import Path

from anchorkey import labels

HERE = Path(__file__).resolve().parent
RECORDED_AT = "2026-12-01T00:00:00Z"      # fixed, so the ledger (and its hash) is the same every time

# Key-level verdicts, each checked against the manufacturer's datasheet (Paper 2's catalog).
VERDICTS = [
    ("sds011", "https://www-sd-nf.oss-cn-beijing.aliyuncs.com/%E5%AE%98%E7%BD%91%E4%B8%8B%E8%BD%BD/"
               "SDS011%20laser%20PM2.5%20sensor%20specification-V1.4.pdf"),
    ("bme280", "https://www.bosch-sensortec.com/media/boschsensortec/downloads/datasheets/bst-bme280-ds002.pdf"),
    ("hdc1080", "https://www.ti.com/lit/gpn/hdc1080"),
    ("dht22", "https://aosong.com/uploadfiles/2025/04/20250417105409216.pdf"),
]


def build_ledger(out: Path) -> Path:
    path = out / "labels" / "opensensemap.jsonl"
    if not path.exists():
        for key, evidence in VERDICTS:
            labels.append(path, {"source": "opensensemap", "action": "is_entity", "regime": "user_typed",
                                 "key": key, "evidence": evidence}, recorded_at=RECORDED_AT)
    return path


def export_csv(ledger: Path, out: Path) -> Path:
    rows = labels.export_mapping(ledger, as_of=RECORDED_AT)
    path = out / "mapping" / "opensensemap.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=labels.MAPPING_COLUMNS)
        w.writeheader()
        w.writerows({k: ("" if v is None else v) for k, v in r.items()} for r in rows)
    return path


def main(argv: list[str]) -> int:
    if len(argv) != 1:
        print(__doc__)
        return 2
    out = Path(argv[0])
    if not (out / "readings" / "opensensemap").is_dir():
        print(f"no readings in {out}: run `anchorkey run --source opensensemap "
              f"--entities examples/boxes.txt --out {out}` first")
        return 1
    try:
        import duckdb
    except ImportError:
        print('this example needs DuckDB: pip install -e ".[duckdb]"')
        return 1
    ledger = build_ledger(out)
    export_csv(ledger, out)
    con = duckdb.connect()
    con.execute("SET VARIABLE out = ?", [out.resolve().as_posix()])
    sql = (HERE / "sql" / "what_was_measured.sql").read_text(encoding="utf-8")
    con.sql(sql).show(max_width=200)
    print(f"ledger {ledger} sha256 {labels.load(ledger).sha256()}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
