# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
Tests for the HTTP transport and the `anchorkey run` command, against a real local HTTP server
standing in for openSenseMap (127.0.0.1 only; no outside network). The two outside clock lookups
(a second server, NTP) are replaced with fixed answers where a test needs them.

Promises:
  * RETRIES: a 429 or a 5xx is retried; a 429's Retry-After is honoured; the capture records every
    attempt. A request that keeps failing is reported as failed, never as an empty answer.
  * REDACTION BEFORE STORAGE: account fields never reach the disk; the capture still verifies.
  * THE CLOCK RULE: the check is recorded in the capture even when it refuses; when the second
    server is unreachable NTP stands in for it, and two sources must still agree.
  * ROW CAP: a range response that reaches the source's cap is flagged possible_truncation.
  * END TO END: `anchorkey run` against the local server stores readings and a verifiable capture.
"""

from __future__ import annotations

import datetime as dt
import email.utils
import hashlib
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import pytest

from anchorkey.cli import main
from anchorkey.manifest import load_run, verify_run
from anchorkey.pipeline import load_source, transport
from anchorkey.pipeline.sink import read_readings
from anchorkey.pipeline.transport import ClockUnresolved, HttpTransport
from anchorkey.rules import parse_rules

UTC = dt.timezone.utc
SOURCE_TOML = (Path(transport.__file__).parent / "sources" / "opensensemap.toml").read_text(encoding="utf-8")


class Fake(BaseHTTPRequestHandler):
    """A tiny openSenseMap: one box with one sensor reporting every 150 s up to now."""
    plan: dict = {}            # path prefix -> list of statuses to return first (then 200)
    send_date = True
    rows_per_range = None      # force a range response size (for the row cap)

    def log_message(self, *a):
        pass

    def _send(self, status, body=b"", headers=None):
        self.send_response(status)
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def date_time_string(self, timestamp=None):          # lets a test withhold the Date header
        return super().date_time_string(timestamp) if Fake.send_date else ""

    def send_header(self, keyword, value):
        if keyword.lower() == "date" and not value:
            return
        super().send_header(keyword, value)

    def do_HEAD(self):
        self._send(200)

    def do_GET(self):
        for prefix, statuses in Fake.plan.items():
            if self.path.startswith(prefix) and statuses:
                st = statuses.pop(0)
                return self._send(st, b"busy", {"Retry-After": "0"} if st == 429 else None)
        u = urlparse(self.path)
        parts = u.path.strip("/").split("/")
        now = dt.datetime.now(UTC)
        if len(parts) == 2:
            body = {"_id": parts[1], "userId": "secret-account", "user": {"id": "secret-account"},
                    "sensors": [{"_id": "s1", "sensorType": "SDS 011", "unit": "µg/m³", "title": "PM10",
                                 "lastMeasurement": {"createdAt": now.strftime("%Y-%m-%dT%H:%M:%S.000Z"),
                                                     "value": "12.30"}}]}
            return self._send(200, json.dumps(body).encode())
        q = parse_qs(u.query)
        a = dt.datetime.fromisoformat(q["from-date"][0].replace("Z", "+00:00"))
        b = dt.datetime.fromisoformat(q["to-date"][0].replace("Z", "+00:00"))
        rows, t = [], a
        while t <= b:
            rows.append({"time": t.strftime("%Y-%m-%d %H:%M:%S.000+00"), "value": 10.0})
            t += dt.timedelta(seconds=150)
        if Fake.rows_per_range:
            rows = [{"time": a.strftime("%Y-%m-%d %H:%M:%S.000+00"), "value": float(i)}
                    for i in range(Fake.rows_per_range)]
        return self._send(200, json.dumps(rows[::-1]).encode())


@pytest.fixture
def server(monkeypatch):
    Fake.plan, Fake.send_date, Fake.rows_per_range = {}, True, None
    srv = ThreadingHTTPServer(("127.0.0.1", 0), Fake)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    monkeypatch.setattr(transport.time, "sleep", lambda s: None)     # no real backoff in tests
    yield f"http://127.0.0.1:{srv.server_address[1]}"
    srv.shutdown()


def local_rules(base: str, **overrides):
    text = SOURCE_TOML.replace('base_url = "https://api.opensensemap.org"', f'base_url = "{base}"')
    for k, v in overrides.items():
        text = text.replace(k, v)
    return parse_rules(text)


def test_429_is_retried_and_every_attempt_recorded(server, tmp_path):
    Fake.plan = {"/boxes/b1": [429]}
    t = HttpTransport(local_rules(server), tmp_path)
    status, body = t.fetch("/boxes/b1", "detail")
    run = t.close()
    assert status == 200
    m, caps = load_run(run)
    assert caps[0]["attempts"] == 2 and verify_run(run) == []


def test_persistent_5xx_is_a_failure_not_an_empty_answer(server, tmp_path):
    Fake.plan = {"/boxes/b1": [503, 503, 503]}
    t = HttpTransport(local_rules(server), tmp_path)
    status, _ = t.fetch("/boxes/b1", "detail")
    run = t.close()
    m, caps = load_run(run)
    assert status == 503 and caps[0]["attempts"] == 3 and "source_gap" in caps[0]["flags"]


def test_detail_is_redacted_before_storage(server, tmp_path):
    t = HttpTransport(local_rules(server), tmp_path)
    status, body = t.fetch("/boxes/b1", "detail")
    run = t.close()
    assert b"secret-account" not in body
    for p in run.rglob("*"):
        if p.is_file() and p.name != "captures.jsonl":
            assert b"secret-account" not in p.read_bytes()
    m, caps = load_run(run)
    assert caps[0]["redaction"] == ["user", "userId"] and caps[0]["raw_sha256"] != caps[0]["stored_sha256"]
    assert verify_run(run) == []


def test_row_cap_flags_possible_truncation(server, tmp_path):
    Fake.rows_per_range = 5
    t = HttpTransport(local_rules(server, **{"row_cap = 10000": "row_cap = 5"}), tmp_path)
    t.fetch("/boxes/b1/data/s1?format=json&from-date=2026-12-05T00:00:00.000Z&to-date=2026-12-05T01:00:00.000Z",
            "data_chunk")
    m, caps = load_run(t.close())
    assert "possible_truncation" in caps[0]["flags"]


def test_clock_check_is_recorded_even_when_it_refuses(server, tmp_path):
    Fake.send_date = False
    t = HttpTransport(local_rules(server), tmp_path)
    with pytest.raises(ClockUnresolved):
        t.now()
    m, _ = load_run(t.close())
    assert m["clock_check"]["verdict"] == "clock_unresolved"
    assert m["clock_check"]["convention"] == "server minus local, seconds"


def test_ntp_stands_in_when_the_second_server_is_unreachable(server, tmp_path, monkeypatch):
    offsets = {"source": -43200.0}
    monkeypatch.setattr(transport, "http_offset",
                        lambda url, ua: offsets["source"] if url.startswith(server) else None)
    monkeypatch.setattr(transport, "ntp_offset", lambda *a: -43200.4)     # NTP agrees with the source
    t = HttpTransport(local_rules(server), tmp_path)
    now = t.now()
    assert abs(now.timestamp() - (time.time() - 43200.2)) < 5
    assert t.clock["second_server_offset"] is None and t.clock["utc_offset"] == -43200.4
    monkeypatch.setattr(transport, "ntp_offset", lambda *a: 0.3)          # NTP disagrees: refuse
    t2 = HttpTransport(local_rules(server), tmp_path)
    with pytest.raises(ClockUnresolved):
        t2.now()


def test_anchorkey_run_end_to_end(server, tmp_path):
    rules_file = tmp_path / "rules.toml"
    rules_file.write_text(SOURCE_TOML.replace('base_url = "https://api.opensensemap.org"',
                                              f'base_url = "{server}"'), encoding="utf-8")
    boxes = tmp_path / "boxes.txt"
    boxes.write_text("# one box\nb1\n", encoding="utf-8")
    out = tmp_path / "out"
    assert main(["run", "--rules", str(rules_file), "--entities", str(boxes), "--out", str(out)]) == 0
    stored = read_readings(out, "opensensemap", "b1", "s1")
    assert len(stored) > 500                                   # a day of readings every 150 s
    runs = list((out / "captures").iterdir())
    assert len(runs) == 1 and verify_run(runs[0]) == []
    m, _ = load_run(runs[0])
    assert m["clock_check"]["verdict"] == "local_ok"
    assert not any(b"secret-account" in p.read_bytes() for p in out.rglob("*.json*")
                   if p.name != "captures.jsonl")


def test_the_clock_verdict_is_on_disk_before_the_first_request(server, tmp_path):
    t = HttpTransport(local_rules(server), tmp_path)
    t.now()                                      # a pass would crash any time after this
    run = next(tmp_path.iterdir())
    m = json.loads((run / "manifest.json").read_text(encoding="utf-8"))
    assert m["clock_check"]["verdict"] == "local_ok" and m["request_count"] == 0


def test_anchorkey_run_stores_lineage_and_the_logs(server, tmp_path):
    rules_file = tmp_path / "rules.toml"
    rules_file.write_text(SOURCE_TOML.replace('base_url = "https://api.opensensemap.org"',
                                              f'base_url = "{server}"'), encoding="utf-8")
    boxes = tmp_path / "boxes.txt"
    boxes.write_text("b1\n", encoding="utf-8")
    out = tmp_path / "out"
    assert main(["run", "--rules", str(rules_file), "--entities", str(boxes), "--out", str(out)]) == 0
    [run] = list((out / "captures").iterdir())
    caps = {c["seq"]: c for c in (json.loads(l) for l in (run / "captures.jsonl").read_text("utf-8").splitlines())}
    rows = read_readings(out, "opensensemap", "b1", "s1")
    assert rows and all(r["capture_run"] == run.name for r in rows)
    for r in rows[:5]:
        c = caps[r["capture_seq"]]
        assert r["capture_sha256"] == c["stored_sha256"]
        assert hashlib.sha256((run / c["stored_path"]).read_bytes()).hexdigest() == r["capture_sha256"]
    changes = [json.loads(l) for l in (out / "changes.jsonl").read_text("utf-8").splitlines()]
    assert sum(c["rows_added"] for c in changes) == sum(
        len(read_readings(out, "opensensemap", "b1", s)) for s in ("s1",))
    assert (out / "identity_timeline.jsonl").is_file() and not (out / "state" / "pulling").exists()
    assert main(["repair", "--rules", str(rules_file), "--out", str(out), "--run", run.name]) == 0
    assert main(["repair", "--rules", str(rules_file), "--out", str(out), "--rebuild"]) == 0
    assert (out / "changes.jsonl.replaced-1").read_bytes() == (out / "changes.jsonl").read_bytes()
