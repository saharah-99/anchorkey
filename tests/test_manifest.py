# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
Tests for the capture manifest (anchorkey.manifest).

Three promises:
  * A RUN VERIFIES ITSELF: verify_run finds every disagreement between a run folder and its record
    (a changed byte, a dropped or reordered line, a file outside the folder), and none in a run the
    Recorder wrote.
  * GAPS MEAN WHAT THEY SAY: retry backoff is not a host gap, a 5xx is a source gap, no answer is a
    network gap, and clock skew is measured on the attempt that carried the Date header.
  * SPEC AND CODE CANNOT DRIFT: when the held capture folder is present, the step-0 pilot runs verify,
    and the closed sets and field tables in MANIFEST-SPEC.md equal the module's.
"""

from __future__ import annotations

import email.utils
import json
import re
from pathlib import Path

import pytest
from hypothesis import assume, given, settings
from hypothesis import strategies as st

from anchorkey import manifest as mf
from anchorkey.manifest import Attempt, Recorder, derive_host_gaps, load_run, verify_run

_ROOT = Path(__file__).resolve().parents[1]
_CAPTURE = _ROOT / "data" / "capture"
T0 = 1_796_000_000.0                       # 2026-11-30, an arbitrary fixed POSIX time
SOURCE = {"id": "test-source", "base_url": "https://example.invalid", "data_license": "ODC-PDDL-1.0"}
TOOL = {"script": "tests/test_manifest.py"}


class Clock:
    def __init__(self, t: float = T0):
        self.t = t

    def __call__(self) -> float:
        return self.t


def date_header(t: float) -> str:
    return email.utils.formatdate(t, usegmt=True)


def ok(sent: float, took: float = 0.5, body: bytes = b"[]", skew: float = 0.0, status: int = 200):
    """A response attempt; the server's clock reads `skew` seconds behind ours."""
    mid = sent + took / 2
    return Attempt(sent, sent + took, status, {"Date": date_header(round(mid - skew)),
                                               "Content-Type": "application/json"}, body)


def recorder(tmp_path, clock=None, **kw):
    return Recorder(tmp_path, "test-run", source=SOURCE, tool=TOOL, pace=1.1,
                    clock=clock or Clock(), run_id="20261130T000000Z-00000000", **kw)


# --------------------------------------------------------------------------- #
# Host gaps: idle time, not request time.
# --------------------------------------------------------------------------- #
def test_retry_backoff_is_not_a_host_gap(tmp_path):
    """The live-check defect: three 503 attempts and 15 s of backoff took ~31 s, and the next
    request was logged as a 31 s host gap. Measured from when the request finished, the host was
    idle for 1.1 s."""
    r = recorder(tmp_path)
    t = T0
    tries = [Attempt(t, t + 0.3, 503, {"Date": date_header(t)}), Attempt(t + 5.3, t + 5.6, 503),
             Attempt(t + 15.6, t + 31.7, 503, {"Date": date_header(t + 24)})]
    r.record("https://example.invalid/a", "bulk_check", tries)
    line = r.record("https://example.invalid/b", "detail", [ok(t + 32.8)])
    assert "host_gap_before" not in line["flags"]
    assert [g["kind"] for g in r.gaps] == ["source"]


def test_real_idle_time_is_a_host_gap(tmp_path):
    r = recorder(tmp_path)
    r.record("u1", "detail", [ok(T0)])
    line = r.record("u2", "detail", [ok(T0 + 0.5 + 900)])          # laptop slept 15 minutes
    assert "host_gap_before" in line["flags"]
    assert r.gaps == [{"after_seq": 1, "kind": "host", "expected_seconds": 1.1,
                       "observed_seconds": 900.0}]


def test_expected_idle_is_not_a_gap(tmp_path):
    """A poll every 600 s is idle ~599 s by design; only idle beyond expected + 30 s is a gap."""
    r = recorder(tmp_path)
    r.record("u", "bulk_check", [ok(T0)])
    assert "host_gap_before" not in r.record("u", "bulk_check", [ok(T0 + 600)], expected_interval=600)["flags"]
    assert "host_gap_before" in r.record("u", "bulk_check", [ok(T0 + 1240)], expected_interval=600)["flags"]


# --------------------------------------------------------------------------- #
# Source and network gaps.
# --------------------------------------------------------------------------- #
def test_5xx_is_a_source_gap_and_a_run_of_them_is_one_gap(tmp_path):
    r = recorder(tmp_path)
    r.record("u", "detail", [ok(T0)])
    for i in range(1, 4):
        line = r.record("u", "detail", [ok(T0 + 2 * i, status=503, body=b"Under Maintenance")])
        assert {"http_error", "source_gap"} <= set(line["flags"])
    r.record("u", "detail", [ok(T0 + 10)])
    r.record("u", "detail", [ok(T0 + 12, status=502)])
    assert r.gaps == [
        {"after_seq": 1, "kind": "source", "cause": "unavailable", "http_status": 503,
         "first_seq": 2, "last_seq": 4},
        {"after_seq": 5, "kind": "source", "cause": "unavailable", "http_status": 502,
         "first_seq": 6, "last_seq": 6},
    ]


def test_no_answer_is_a_network_gap_not_a_source_gap(tmp_path):
    r = recorder(tmp_path)
    line = r.record("u", "detail", [Attempt(T0, T0 + 90, 0, {}, b"timed out")])
    assert "source_gap" not in line["flags"] and "http_error" in line["flags"]
    assert r.gaps[0]["kind"] == "network"


def test_4xx_is_an_error_but_not_a_gap(tmp_path):
    r = recorder(tmp_path)
    line = r.record("u", "detail", [ok(T0, status=404)])
    assert line["flags"] == ["http_error"] and r.gaps == []


def test_stale_source_is_a_source_gap_and_flags_the_response_that_showed_it(tmp_path):
    import datetime as dt
    r = recorder(tmp_path)
    r.record("u", "list", [ok(T0)])
    now = r.now()
    assert r.source_stale(now - dt.timedelta(minutes=5), now) is None
    gap = r.source_stale(now - dt.timedelta(minutes=45), now)
    assert gap["kind"] == "source" and gap["cause"] == "stale" and gap["age_minutes"] == 45.0
    assert r.captures[-1]["flags"] == ["source_gap"]


# --------------------------------------------------------------------------- #
# Clock skew.
# --------------------------------------------------------------------------- #
def test_skew_is_measured_on_the_attempt_that_answered(tmp_path):
    """The live-check defect: skew taken from the first attempt's send time read -16.5 s on a
    request whose clock was fine, because the Date came from an attempt 30 s later."""
    r = recorder(tmp_path)
    tries = [Attempt(T0, T0 + 0.3, 503), Attempt(T0 + 5.3, T0 + 5.6, 503), ok(T0 + 15.6, took=0.4)]
    line = r.record("u", "detail", tries)
    assert abs(line["clock_skew_seconds"]) <= 1.0
    assert line["attempts"] == 3 and line["elapsed_ms"] == 16000
    assert line["requested_at_utc"] == mf.iso(T0)


def test_slow_response_does_not_look_like_skew(tmp_path):
    """Midpoint, not send time: a 12 s list request with a correct clock reads ~0, not -6."""
    line = recorder(tmp_path).record("u", "list", [ok(T0, took=12.0)])
    assert abs(line["clock_skew_seconds"]) <= 1.0


def test_large_skew_is_flagged_and_now_uses_server_time(tmp_path):
    clock = Clock()
    r = recorder(tmp_path, clock)
    line = r.record("u", "list", [ok(T0, skew=12 * 3600)])        # our clock 12 h fast
    assert "clock_skew" in line["flags"] and line["clock_skew_seconds"] == pytest.approx(43200, abs=1)
    clock.t = T0 + 60.5
    assert abs(r.now().timestamp() - (T0 + 60.5 - 43200)) < 1.0


H12 = 12 * 3600.0


@pytest.mark.parametrize("a, b, utc, verdict, offset", [
    (1.5, None, None, "local_ok", 0.0),                       # within 2 minutes: carry on
    (-H12, None, None, "needs_second_server", None),          # the laptop 12 h fast: ask B first
    (-H12, -H12 + 1, None, "servers_agree", -H12 + 0.5),      # A and B agree: use server time
    (-H12, 0.0, None, "needs_utc_source", None),              # A alone is off: ask UTC
    (-H12, 0.0, 0.4, "two_of_three", 0.2),                    # B and UTC agree: A's clock is wrong
    (-H12, 3600.0, -H12 + 2, "two_of_three", -H12 + 1),       # A and UTC agree: B's clock is wrong
    (-H12, 3600.0, 7200.0, "clock_unresolved", None),         # nothing agrees: compute nothing
])
def test_clock_verdict_follows_the_rule(a, b, utc, verdict, offset):
    assert mf.clock_verdict(a, b, utc) == (verdict, offset)


@given(st.floats(-1e6, 1e6), st.floats(-1e6, 1e6) | st.none(), st.floats(-1e6, 1e6) | st.none())
def test_clock_verdict_never_trusts_a_lone_source(a, b, utc):
    """An offset is only ever returned when the local clock agrees with A, or when two
    independent sources agree with each other."""
    verdict, offset = mf.clock_verdict(a, b, utc)
    assert verdict in mf.CLOCK_VERDICTS
    sources = [x for x in (a, b, utc) if x is not None]
    if offset is None:
        assert verdict in ("needs_second_server", "needs_utc_source", "clock_unresolved")
    elif verdict == "local_ok":
        assert abs(a) <= mf.SKEW_LIMIT_SECONDS
    else:
        assert any(abs(x - y) <= mf.SKEW_LIMIT_SECONDS and abs(offset - (x + y) / 2) < 1e-6
                   for i, x in enumerate(sources) for y in sources[i + 1:])


def test_now_needs_a_server_date(tmp_path):
    with pytest.raises(RuntimeError, match="no server Date"):
        recorder(tmp_path).now()


# --------------------------------------------------------------------------- #
# Recording and verifying.
# --------------------------------------------------------------------------- #
def _small_run(tmp_path, **kw):
    clock = Clock()
    r = recorder(tmp_path, clock, row_cap=3, **kw)
    rows = json.dumps([{"createdAt": f"2026-11-29T0{i}:00:00.000Z", "value": "1"} for i in range(3)]).encode()
    r.record("https://example.invalid/list", "list", [ok(T0, body=b'[{"_id": "b1"}]')])
    r.record("https://example.invalid/data", "data_chunk", [ok(T0 + 2, body=rows)])
    r.record("https://example.invalid/none", "data_chunk", [ok(T0 + 4, body=b"")])
    clock.t = T0 + 10
    r.checkpoint(window={"from_utc": "2026-11-29T00:00:00.000Z", "to_utc": "2026-11-30T00:00:00.000Z"})
    return r


def test_recorder_output_verifies_and_reads_back(tmp_path):
    r = _small_run(tmp_path)
    assert verify_run(r.dir) == []
    m, caps = load_run(r.dir)
    assert m["request_count"] == 3 and [c["seq"] for c in caps] == [1, 2, 3]
    assert caps[1]["parse"] == {"record_count": 3, "first_observed_at": "2026-11-29T00:00:00.000Z",
                                "last_observed_at": "2026-11-29T02:00:00.000Z"}
    assert caps[1]["flags"] == ["possible_truncation"]          # reached the row cap
    assert caps[2]["flags"] == ["empty_body"]
    assert m["ended_at_utc"] == mf.iso(T0 + 10) and m["window"]["to_utc"].endswith("Z")


def test_same_content_gives_the_same_bytes(tmp_path):
    a = _small_run(tmp_path / "a").dir
    b = _small_run(tmp_path / "b").dir
    for name in ("captures.jsonl", "manifest.json"):
        assert (a / name).read_bytes() == (b / name).read_bytes()


def test_checkpoint_then_keep_recording(tmp_path):
    r = _small_run(tmp_path)
    r.record("u", "detail", [ok(T0 + 20)])
    r.checkpoint()
    assert verify_run(r.dir) == [] and load_run(r.dir)[0]["request_count"] == 4


@pytest.mark.parametrize("tamper, expect", [
    (lambda d: (d / "0001_list.json").write_bytes(b'[{"_id": "b2"}]'), "does not match stored_sha256"),
    (lambda d: (d / "0001_list.json").unlink(), "is missing"),
    (lambda d: _rewrite_lines(d, lambda ls: ls[:-1]), "does not hash to captures_sha256"),
    (lambda d: _rewrite_lines(d, lambda ls: [ls[1], ls[0], ls[2]]), "seq is 2"),
    (lambda d: _edit_line(d, 0, purpose="scrape"), "not in the closed set"),
    (lambda d: _edit_line(d, 0, flags=["looked_fine"]), "unknown flags"),
    (lambda d: _edit_line(d, 0, stored_path="../../elsewhere.json"), "leaves the run folder"),
    (lambda d: _edit_line(d, 0, stored_path="C:/elsewhere.json"), "leaves the run folder"),
    (lambda d: _edit_line(d, 0, stored_sha256="0" * 64), "nothing redacted but stored_sha256"),
    (lambda d: (d / "captures.jsonl").write_bytes((d / "captures.jsonl").read_bytes().replace(b"\n", b"\r\n")),
     "CR line endings"),
])
def test_verify_catches_tampering(tmp_path, tamper, expect):
    d = _small_run(tmp_path).dir
    tamper(d)
    problems = verify_run(d)
    assert any(expect in p for p in problems), problems


def _rewrite_lines(d: Path, f):
    lines = (d / "captures.jsonl").read_text(encoding="utf-8").splitlines(keepends=True)
    (d / "captures.jsonl").write_text("".join(f(lines)), encoding="utf-8", newline="\n")


def _edit_line(d: Path, i: int, **changes):
    """Change one line and re-seal the manifest hash, so only the targeted check can fire."""
    import hashlib
    lines = (d / "captures.jsonl").read_text(encoding="utf-8").splitlines()
    c = json.loads(lines[i]); c.update(changes); lines[i] = mf.dumps_line(c).rstrip("\n")
    data = ("\n".join(lines) + "\n").encode()
    (d / "captures.jsonl").write_bytes(data)
    m = json.loads((d / "manifest.json").read_text(encoding="utf-8"))
    m["captures_sha256"] = hashlib.sha256(data).hexdigest()
    (d / "manifest.json").write_text(json.dumps(m, sort_keys=True, indent=2) + "\n", encoding="utf-8")


@pytest.mark.parametrize("rows, first, last", [
    ([{"createdAt": "2026-11-29T00:00:19.221Z"}, {"createdAt": "2026-11-29T23:59:37.869Z"}],
     "2026-11-29T00:00:19.221Z", "2026-11-29T23:59:37.869Z"),
    # openSenseMap after its December 2026 migration: `time`, space separator, "+00" zone.
    ([{"time": "2026-12-07 14:35:31.658+00", "value": 33.67}, {"time": "2026-12-07 09:00:00+00"}],
     "2026-12-07T09:00:00.000Z", "2026-12-07T14:35:31.658Z"),
    # A time without a zone is kept as given, never assigned one.
    ([{"time": "2026-12-08 06:49:32"}], "2026-12-08 06:49:32", "2026-12-08 06:49:32"),
    ([{"value": 1}], None, None),
])
def test_measurement_summary_reads_both_formats(rows, first, last):
    s = mf.measurement_summary(json.dumps(rows).encode())
    assert (s["record_count"], s["first_observed_at"], s["last_observed_at"]) == (len(rows), first, last)


def test_shared_store_needs_store_root(tmp_path):
    store = tmp_path / "step"
    r = Recorder(store / "pull", "pull", source=SOURCE, tool=TOOL, pace=1.1, clock=Clock(),
                 run_id="r1", store_root=store)
    r.record("u", "data_chunk", [ok(T0)], store_as="../../chunks/a.json")
    r.checkpoint()
    assert (store / "chunks" / "a.json").is_file()
    assert any("leaves the run folder" in p for p in verify_run(r.dir))
    assert verify_run(r.dir, store_root=store) == []
    with pytest.raises(ValueError, match="leaves the store root"):
        r.record("u", "data_chunk", [ok(T0 + 2)], store_as="../../../outside.json")


@pytest.mark.parametrize("bad, match", [
    (dict(purpose="scrape"), "purpose"),
    (dict(attempts=[]), "at least one attempt"),
    (dict(attempts=[Attempt(T0, T0 + 5, 503), Attempt(T0 + 1, T0 + 2, 200)]), "overlap"),
])
def test_record_refuses_bad_input(tmp_path, bad, match):
    args = {"purpose": "detail", "attempts": [ok(T0)], **bad}
    with pytest.raises(ValueError, match=match):
        recorder(tmp_path).record("u", args["purpose"], args["attempts"])


def test_record_refuses_out_of_order_requests(tmp_path):
    r = recorder(tmp_path)
    r.record("u", "detail", [ok(T0, took=5)])
    with pytest.raises(ValueError, match="before the previous one finished"):
        r.record("u", "detail", [ok(T0 + 1)])


# --------------------------------------------------------------------------- #
# Re-deriving gaps from the log.
# --------------------------------------------------------------------------- #
@settings(max_examples=150, deadline=None)
@given(st.lists(st.tuples(st.floats(0, 60), st.floats(0, 2000), st.sampled_from([1.1, 600.0])),
                min_size=1, max_size=30))
def test_derived_host_gaps_equal_recorded_ones(tmp_path_factory, steps):
    """Host gaps can be recomputed from captures.jsonl alone (send time + elapsed_ms), so old runs
    can be re-read under the corrected rule. Here: derived == what the Recorder logged."""
    # The log keeps milliseconds, so an idle time within a few ms of the threshold may fall on
    # either side when re-derived; those cases say nothing about the rule.
    assume(all(abs(idle - mf.host_gap_threshold(1.1, e)) > 0.01 for _, idle, e in steps))
    r = recorder(tmp_path_factory.mktemp("run"))
    t = T0
    for took, idle, expected in steps:
        r.record("u", "detail", [Attempt(t, t + took, 200, {}, b"[]")], expected_interval=expected)
        t += took + idle
    recorded = [g for g in r.gaps if g["kind"] == "host"]
    derived = derive_host_gaps(r.captures, r.pace)
    assert [g["after_seq"] for g in derived] == [g["after_seq"] for g in recorded]
    for d, g in zip(derived, recorded):
        assert d["expected_seconds"] == g["expected_seconds"]
        assert abs(d["observed_seconds"] - g["observed_seconds"]) <= 0.15


# --------------------------------------------------------------------------- #
# Spec and code cannot drift: the held step-0 pilot and MANIFEST-SPEC.md.
# --------------------------------------------------------------------------- #
needs_capture = pytest.mark.skipif(not (_CAPTURE / "MANIFEST-SPEC.md").is_file(),
                                   reason="data/capture/ is held until Paper 3 ships")


@needs_capture
@pytest.mark.parametrize("run", sorted((_CAPTURE / "pilot").glob("*/manifest.json")) or [None])
def test_step0_pilot_runs_verify(run):
    assert run is not None, "no pilot runs found"
    assert verify_run(run.parent) == []
    m, caps = load_run(run.parent)
    assert m["purpose"] == "step0-pilot" and len(caps) == m["request_count"] > 0


def _spec_names(section: str, column: int) -> set[str]:
    text = (_CAPTURE / "MANIFEST-SPEC.md").read_text(encoding="utf-8")
    body = text.split(f"## {section}", 1)[1].split("\n## ", 1)[0]
    rows = [l.split("|") for l in body.splitlines() if l.startswith("|") and "---" not in l][1:]
    return {n for r in rows for n in re.findall(r"`([a-z_0-9]+)`", r[column])}


def _spec_closed_set(field_name: str) -> set[str]:
    text = (_CAPTURE / "MANIFEST-SPEC.md").read_text(encoding="utf-8")
    row = next(l for l in text.splitlines() if l.startswith("|") and f"`{field_name}`" in l.split("|")[2])
    return set(re.findall(r"`([a-z_0-9]+)`", row.split("closed set:", 1)[1]))


@needs_capture
def test_spec_tables_match_the_module():
    assert _spec_names("`manifest.json` (run level)", 1) == set(mf.MANIFEST_REQUIRED) | {"clock_skew_seconds"}
    assert _spec_names("`captures.jsonl` (one line per request)", 2) == \
        set(mf.CAPTURE_REQUIRED) | set(mf.CAPTURE_OPTIONAL)
    assert _spec_closed_set("purpose") == set(mf.PURPOSES)
    assert _spec_closed_set("flags") == set(mf.FLAGS)


@needs_capture
def test_live_check_host_gaps_were_all_retry_backoff():
    """The 24 h live check logged 493 host gaps. Re-derived under the corrected rule (bulk checks
    expected every 600 s, everything else at the 1.1 s pace) there are none."""
    runs = sorted((_CAPTURE / "step_a" / "live").glob("*/manifest.json"))
    if not runs:
        pytest.skip("live-check run not present")
    m, caps = load_run(runs[0].parent)
    assert sum(g["kind"] == "host" for g in m["gaps"]) == 493
    expected = lambda c: 600.0 if c["purpose"] == "bulk_check" else 1.1
    assert derive_host_gaps(caps, 1.1, expected_interval=expected) == []
