# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
`anchorkey demo`: the whole loop on a small bundled sample, with no network and no clock check.

    run(dest, say=print) -> dict

The sample is six hours of real openSenseMap readings from four boxes (data/make_demo_sample.py says
what was cut). Nothing here is a shortcut: a stand-in for the network answers the same requests, and
the same pass, ledger, silver builder, checks and review page run as in real use.

Every time in it is fixed (the evening the sample was taken), so the store and the ledger it leaves
are the same, byte for byte, on every run; the review page differs only by a hash of its folder. The
two decisions it records are examples of what a person would record.
"""

from __future__ import annotations

import datetime as dt
import email.utils
import json
from collections import Counter
from importlib.resources import files
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from .. import __version__, labels
from ..manifest import Attempt, Recorder, parse_jsonl
from . import check, load_source, silver
from .adapter import redact
from .queue import build_queue
from .queue_html import render
from .run import run_pass

__all__ = ["DECISIONS", "DemoRefused", "run"]

SOURCE = "opensensemap"
DECISIONS = (                                         # key, evidence
    ("sds011", "https://www-sd-nf.oss-cn-beijing.aliyuncs.com/%E5%AE%98%E7%BD%91%E4%B8%8B%E8%BD%BD/"
               "SDS011%20laser%20PM2.5%20sensor%20specification-V1.4.pdf"),
    ("bme280", "https://www.bosch-sensortec.com/products/environmental-sensors/humidity-sensors-bme280/"),
)


class DemoRefused(RuntimeError):
    """The destination is not an empty or new folder."""


class _Replay:
    """Answers the pass's requests from the sample, and records each one as the transport would."""

    def __init__(self, sample: dict, rules, root: Path, at: dt.datetime):
        self.boxes = {b["_id"]: b for b in sample["boxes"]}
        self.rules, self.at = rules, at
        self.rec = Recorder(root, f"demo-{rules.source_id}", pace=0.0, clock=at.timestamp, run_id="demo",
                            source={"id": rules.source_id, "base_url": rules.base_url,
                                    "data_license": rules.data_license},
                            tool={"anchorkey_version": __version__, "rules_sha256": rules.sha256,
                                  "note": "replayed from the bundled sample; nothing was requested"})
        self.last: dict | None = None

    def fetch(self, path: str, purpose: str) -> tuple[int, bytes]:
        url = urlsplit(path)
        parts = url.path.strip("/").split("/")                     # boxes/ID or boxes/ID/data/SENSOR
        sensors = self.boxes[parts[1]]["sensors"]
        if len(parts) == 2:
            doc = {"_id": parts[1], "sensors": [
                {**{k: v for k, v in s.items() if k != "readings"},
                 "lastMeasurement": dict(zip(("createdAt", "value"), s["readings"][-1]))} for s in sensors]}
        else:
            q = parse_qs(url.query)
            rows = next(s["readings"] for s in sensors if s["_id"] == parts[3])
            doc = [{"sensor_id": parts[3], "time": t, "value": v} for t, v in rows
                   if q["from-date"][0] <= t <= q["to-date"][0]]
        body = json.dumps(doc, ensure_ascii=False).encode()
        stored, applied = redact(body, self.rules) if purpose == "detail" else (body, [])
        now = self.at.timestamp()
        date = {"Date": email.utils.format_datetime(self.at, usegmt=True)}
        self.last = self.rec.record(self.rules.base_url + path, purpose, [Attempt(now, now, 200, date, body)],
                                    stored_body=stored, redaction=applied)
        return 200, stored


def _rows(out: Path) -> list[dict]:
    return [r for f in sorted((out / "silver" / "readings").rglob("*.jsonl")) for r in parse_jsonl(f.read_bytes())]


def _table(rows: list[dict], say) -> None:
    n = Counter((r["typed_name"], r["natural_key"], r["anchor_id"] or "(waiting for a person)") for r in rows)
    say(f"     {'typed name':<12}{'key':<10}{'part':<26}readings")
    for (typed, key, part), count in sorted(n.items(), key=lambda x: (x[0][1], x[0][0])):
        say(f"     {typed:<12}{key:<10}{part:<26}{count:>8}")


def run(dest: str | Path, say=print) -> dict:
    """Run the demo into `dest` (new or empty). Returns what it found."""
    dest = Path(dest)
    if dest.exists() and (not dest.is_dir() or any(dest.iterdir())):
        raise DemoRefused(f"{dest} already exists and is not empty; choose another folder with --out")
    dest.mkdir(parents=True, exist_ok=True)
    sample = json.loads(files(__package__).joinpath("demo_data", f"{SOURCE}.json").read_text(encoding="utf-8"))
    rules = load_source(SOURCE)
    at = dt.datetime.fromisoformat(sample["to"].replace("Z", "+00:00"))
    store, ledger, page = dest / "store", dest / "labels.jsonl", dest / "queue.html"
    ledger.touch()

    source = _Replay(sample, rules, store / "captures", at)
    report = run_pass(rules, list(source.boxes), store, source.fetch, lambda: at,
                      capture=lambda: source.last, run_id=source.rec.run_id)
    source.rec.checkpoint()
    say(f"1. Ingest: {report.added} real readings from {len(source.boxes)} public sensor boxes (bundled; no network).\n")

    silver.build(rules, store, ledger, now=at + dt.timedelta(minutes=1))
    before = _rows(store)
    say("2. First build: names that differ only in spacing or case already share a key,")
    say("   but nobody has said what any of them is, so nothing is resolved.\n")
    _table(before, say)

    decided = at + dt.timedelta(minutes=2)
    say("\n3. A person decides, with evidence. Two example decisions go into the ledger:\n")
    for key, evidence in DECISIONS:
        labels.append(ledger, {"source": SOURCE, "action": "is_entity", "regime": "user_typed", "key": key,
                               "evidence": evidence, "note": "example decision recorded by `anchorkey demo`"},
                      recorded_at=decided)
        say(f"     {key} is a real part  <- {evidence}")

    silver.build(rules, store, ledger, now=at + dt.timedelta(minutes=3))
    after = _rows(store)
    say("\n4. Second build: one decision covers every spelling. The undecided name still waits.\n")
    _table(after, say)

    found, _ = check.check(rules, store, ledger)
    bad = check.failed(found)
    doc = build_queue(rules, store, ledger=ledger)
    page.write_text(render(doc), encoding="utf-8", newline="\n")
    say(f"\n5. Checks: {'FAILED: ' + ', '.join(bad) if bad else 'passed. Built a second time, silver is identical byte for byte.'}")
    odd = sum(i["kind"] == "value_range" for i in doc["items"])        # shown for information, not a question
    say(f"\nLeft for you: {len(doc['items']) - odd} name to decide, and {odd} channels whose values that part cannot "
        f"have measured.\nOpen this page in a browser:\n     {page.resolve()}")
    return {"readings": report.added, "waiting_before": sum(not r["anchor_id"] for r in before),
            "waiting_after": sum(not r["anchor_id"] for r in after), "invariants": found, "failed": bad,
            "items": doc["items"], "page": page}
