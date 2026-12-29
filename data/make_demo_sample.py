#!/usr/bin/env python3
# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
make_demo_sample.py: cut the sample `anchorkey demo` replays out of a store `anchorkey run` made.

    python data/make_demo_sample.py STORE

Writes src/anchorkey/pipeline/demo_data/opensensemap.json. The readings are the source's own rows
for the boxes and hours below, from the captured responses. What is changed, and nothing else:
  * a box keeps only its id and the listed parts' sensors (no name, place or owner);
  * a row keeps only its time and value;
  * each sensor's "newest reading" is the newest one inside the hours kept.
openSenseMap measurements are public domain (ODC-PDDL-1.0).
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

FROM, TO = "2026-12-24T12:00:00.000Z", "2026-12-24T18:00:00.000Z"
BOXES = {                                              # box -> the typed names kept
    "66e8a1456cb6ab0007886298": {"SDS 011", "BME280"},
    "60840f5860979a001b06ee71": {"SDS011"},
    "580771bacd79a20011b5c0cd": {"Bme280"},            # its thermometer has failed: about -139 °C
    "5e80f01af7afec001b7cc031": {"PMS 7003"},
}
DEST = Path(__file__).resolve().parents[1] / "src/anchorkey/pipeline/demo_data/opensensemap.json"


def main(store: str) -> int:
    from anchorkey.pipeline.sink import normalize_time

    details: dict[str, dict] = {}
    rows: dict[tuple[str, str], dict] = {}
    for log in sorted(Path(store).glob("captures/*/captures.jsonl")):
        for line in log.read_bytes().split(b"\n"):
            if not line:
                continue
            cap = json.loads(line)
            box = cap["url"].split("/boxes/")[-1].split("/")[0].split("?")[0]
            if box not in BOXES or cap["http_status"] != 200:
                continue
            body = json.loads((log.parent / cap["stored_path"]).read_bytes())
            if cap["purpose"] == "detail":
                details[box] = body                    # runs sort by time: the last one stays
            elif isinstance(body, list):
                for r in body:
                    t = normalize_time(r["time"])
                    if FROM <= t < TO:
                        rows.setdefault((box, r["sensor_id"]), {})[t] = r["value"]
    out = {"license": "ODC-PDDL-1.0", "source": "https://opensensemap.org", "from": FROM, "to": TO, "boxes": []}
    for box, names in BOXES.items():
        sensors = []
        for s in details[box]["sensors"]:
            got = sorted(rows.get((box, s["_id"]), {}).items())
            if s.get("sensorType") in names and got:
                sensors.append({"_id": s["_id"], "title": s["title"], "unit": s["unit"],
                                "sensorType": s["sensorType"], "readings": got})
        out["boxes"].append({"_id": box, "sensors": sensors})
    DEST.parent.mkdir(exist_ok=True)
    DEST.write_text(json.dumps(out, ensure_ascii=False, separators=(",", ":")) + "\n", encoding="utf-8", newline="\n")
    print(f"{sum(len(s['readings']) for b in out['boxes'] for s in b['sensors'])} readings, "
          f"{DEST.stat().st_size:,} bytes -> {DEST}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(*sys.argv[1:]))
