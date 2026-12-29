# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
Tests for the local sink and the run checkpoint.

Promises:
  * IDEMPOTENT: any order, any duplication, any batching of the same readings gives the same files,
    byte for byte. A reading's identity comes from the data, never from a run.
  * REVISIONS ARE LOGGED, NOT OVERWRITTEN; "13.50" and 13.5 are the same value.
  * SINK FIRST, CHECKPOINT SECOND loses nothing across a crash (and the reverse order would).
  * THE CHECKPOINT NEVER MOVES BACKWARDS.
"""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from anchorkey.pipeline.checkpoint import Checkpoint, CheckpointError
from anchorkey.pipeline.sink import normalize_time, read_readings, record_key, write_readings

UTC = dt.timezone.utc


def r(sensor="s1", at="2026-12-05T10:00:00.000Z", value="13.50", entity="b1", source="opensensemap"):
    return {"source": source, "entity_id": entity, "sensor_id": sensor, "observed_at": at, "value": value}


def snapshot(root: Path) -> dict[str, bytes]:
    return {p.relative_to(root).as_posix(): p.read_bytes() for p in sorted(root.rglob("*")) if p.is_file()}


# --------------------------------------------------------------------------- #
# Sink.
# --------------------------------------------------------------------------- #
def test_both_openSenseMap_time_formats_are_one_reading():
    assert normalize_time("2026-12-07T14:35:31.658Z") == normalize_time("2026-12-07 14:35:31.658+00")
    with pytest.raises(ValueError, match="without a time zone"):
        normalize_time("2026-12-08 06:49:32")


def test_write_twice_changes_nothing(tmp_path):
    rows = [r(at=f"2026-12-05T10:0{i}:00.000Z", value=str(i)) for i in range(5)]
    first = write_readings(tmp_path, rows)
    before = snapshot(tmp_path)
    second = write_readings(tmp_path, rows)
    assert (first.added, second.added, second.duplicates) == (5, 0, 5)
    assert second.files_written == [] and snapshot(tmp_path) == before
    assert not list(tmp_path.rglob("*.tmp"))


reading = st.builds(
    lambda s, minute, v: r(sensor=s, at=f"2026-12-0{5 + minute // 1440}T{(minute % 1440) // 60:02d}:"
                                        f"{minute % 60:02d}:00.000Z", value=str(v)),
    st.sampled_from(["s1", "s2"]), st.integers(0, 2 * 1440 - 1), st.integers(0, 50))


@settings(max_examples=60, deadline=None)
@given(st.lists(reading, max_size=40, unique_by=lambda x: (x["sensor_id"], x["observed_at"])),
       st.randoms(use_true_random=False), st.integers(1, 4))
def test_order_duplication_and_batching_do_not_change_the_bytes(tmp_path_factory, rows, rnd, batches):
    a = tmp_path_factory.mktemp("a")
    write_readings(a, rows)
    b = tmp_path_factory.mktemp("b")
    shuffled = rows + rows[: len(rows) // 2]
    rnd.shuffle(shuffled)
    size = max(1, len(shuffled) // batches)
    for i in range(0, len(shuffled), size):
        write_readings(b, shuffled[i:i + size])
    assert snapshot(a) == snapshot(b)


def test_same_value_in_another_format_is_a_duplicate(tmp_path):
    write_readings(tmp_path, [r(at="2026-12-07T14:35:31.658Z", value="33.70")])
    res = write_readings(tmp_path, [r(at="2026-12-07 14:35:31.658+00", value=33.7)])
    assert (res.duplicates, res.conflicts) == (1, 0)
    assert read_readings(tmp_path, "opensensemap", "b1", "s1")[0]["value"] == "33.70"   # first seen kept


def test_a_revised_value_is_logged_not_overwritten(tmp_path):
    write_readings(tmp_path, [r(value="13.5")])
    res = write_readings(tmp_path, [r(value="14.0")])
    assert res.conflicts == 1
    assert read_readings(tmp_path, "opensensemap", "b1", "s1")[0]["value"] == "13.5"
    log = [json.loads(l) for l in (tmp_path / "conflicts.jsonl").read_text(encoding="utf-8").splitlines()]
    assert log[0]["kept"] == "13.5" and log[0]["received"] == "14.0"


def test_record_key_comes_from_the_data_only():
    k = record_key("opensensemap", "b1", "s1", "2026-12-05T10:00:00.000Z")
    assert k == record_key("opensensemap", "b1", "s1", "2026-12-05T10:00:00.000Z")
    assert k != record_key("opensensemap", "b1", "s2", "2026-12-05T10:00:00.000Z")


@pytest.mark.parametrize("bad", [{"entity_id": "../etc"}, {"sensor_id": "a/b"}, {"source": ".."}])
def test_ids_cannot_escape_the_sink(tmp_path, bad):
    with pytest.raises(ValueError, match="cannot be used as a file name"):
        write_readings(tmp_path, [{**r(), **bad}])


def test_incomplete_rows_are_skipped_and_counted(tmp_path):
    res = write_readings(tmp_path, [r(), {**r(sensor="s2"), "observed_at": None}, {**r(sensor="s3"), "value": None}])
    assert (res.added, res.skipped) == (1, 2)


def test_rows_are_stored_one_file_per_sensor_day(tmp_path):
    write_readings(tmp_path, [r(at="2026-12-05T23:59:59.000Z"), r(at="2026-12-06T00:00:00.000Z")])
    files = sorted(p.relative_to(tmp_path).as_posix() for p in tmp_path.rglob("*.jsonl"))
    assert files == ["readings/opensensemap/b1/s1/2026-12-05.jsonl", "readings/opensensemap/b1/s1/2026-12-06.jsonl"]


# --------------------------------------------------------------------------- #
# Checkpoint.
# --------------------------------------------------------------------------- #
T = dt.datetime(2026, 12, 11, 4, 0, tzinfo=UTC)


def test_checkpoint_round_trip_is_byte_stable(tmp_path):
    cp = Checkpoint("opensensemap", "abc")
    cp.advance_sensor("b1", "s1", T, got_new=True)
    cp.record_probe("b2", T, got_new=False)
    p = cp.save(tmp_path)
    again = Checkpoint.load(tmp_path, "opensensemap", "abc")
    assert again.caught_up_to("b1", "s1") == T and again.last_new_at("b1") == T
    again.save(tmp_path)
    assert p.read_bytes() == cp.path(tmp_path, "opensensemap").read_bytes()


def test_checkpoint_never_moves_backwards(tmp_path):
    cp = Checkpoint("opensensemap")
    cp.advance_sensor("b1", "s1", T, got_new=False)
    with pytest.raises(CheckpointError, match="check the clock"):
        cp.advance_sensor("b1", "s1", T - dt.timedelta(hours=12), got_new=False)
    cp.record_probe("b1", T, got_new=False)
    with pytest.raises(CheckpointError, match="check the clock"):
        cp.record_probe("b1", T - dt.timedelta(seconds=1), got_new=False)


def test_checkpoint_refuses_naive_times_and_other_sources(tmp_path):
    with pytest.raises(CheckpointError, match="timezone-aware"):
        Checkpoint("x").advance_sensor("b", "s", dt.datetime(2026, 12, 11), got_new=False)
    Checkpoint("opensensemap").save(tmp_path)
    (tmp_path / "state" / "smartcitizen.json").write_text(
        (tmp_path / "state" / "opensensemap.json").read_text(encoding="utf-8"), encoding="utf-8")
    with pytest.raises(CheckpointError, match="is for source"):
        Checkpoint.load(tmp_path, "smartcitizen")


# --------------------------------------------------------------------------- #
# Crash between the two writes.
# --------------------------------------------------------------------------- #
WINDOW = [r(at=f"2026-12-05T10:{m:02d}:00.000Z", value=str(m)) for m in range(0, 60, 2)]


def _fetch(cp: Checkpoint, until: dt.datetime) -> list[dict]:
    """A fake source: everything after the checkpoint, up to `until`."""
    since = cp.caught_up_to("b1", "s1")
    return [x for x in WINDOW if (since is None or dt.datetime.fromisoformat(x["observed_at"].replace("Z", "+00:00")) > since)
            and dt.datetime.fromisoformat(x["observed_at"].replace("Z", "+00:00")) <= until]


def test_sink_first_then_checkpoint_survives_a_crash(tmp_path):
    until = dt.datetime(2026, 12, 5, 10, 30, tzinfo=UTC)
    cp = Checkpoint.load(tmp_path, "opensensemap")
    write_readings(tmp_path, _fetch(cp, until))
    # crash here: the checkpoint was never saved
    cp = Checkpoint.load(tmp_path, "opensensemap")
    res = write_readings(tmp_path, _fetch(cp, until))           # the same window again
    cp.advance_sensor("b1", "s1", until, got_new=True); cp.save(tmp_path)
    end = dt.datetime(2026, 12, 5, 11, 0, tzinfo=UTC)
    write_readings(tmp_path, _fetch(cp, end)); cp.advance_sensor("b1", "s1", end, got_new=True)
    assert res.added == 0 and res.duplicates == 16
    assert len(read_readings(tmp_path, "opensensemap", "b1", "s1")) == len(WINDOW)


def test_checkpoint_first_would_lose_the_window(tmp_path):
    """The reverse order, shown failing: the checkpoint moves, the crash loses the write."""
    until = dt.datetime(2026, 12, 5, 10, 30, tzinfo=UTC)
    cp = Checkpoint.load(tmp_path, "opensensemap")
    _ = _fetch(cp, until)
    cp.advance_sensor("b1", "s1", until, got_new=True); cp.save(tmp_path)
    # crash here: the readings were never written
    cp = Checkpoint.load(tmp_path, "opensensemap")
    end = dt.datetime(2026, 12, 5, 11, 0, tzinfo=UTC)
    write_readings(tmp_path, _fetch(cp, end))
    assert len(read_readings(tmp_path, "opensensemap", "b1", "s1")) == 14 < len(WINDOW)


# --------------------------------------------------------------------------- #
# Fixes after the v0.3.0 build review (D-054).
# --------------------------------------------------------------------------- #
def test_a_revision_is_logged_once_however_often_it_is_refetched(tmp_path):
    write_readings(tmp_path, [r(value="13.5")])
    for _ in range(3):                                  # three re-checks fetch the same revision
        assert write_readings(tmp_path, [r(value="14.0")]).conflicts == 1
    lines = (tmp_path / "conflicts.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(lines) == 1
    write_readings(tmp_path, [r(value="15.0")])         # a different revision is a new line
    assert len((tmp_path / "conflicts.jsonl").read_text(encoding="utf-8").splitlines()) == 2


def test_nan_is_the_same_reading_as_nan(tmp_path):
    write_readings(tmp_path, [r(value="NaN")])
    res = write_readings(tmp_path, [r(value="nan")])
    assert (res.duplicates, res.conflicts) == (1, 0)


def test_identity_rows_keep_none_and_the_text_none_apart(tmp_path):
    from anchorkey.pipeline.sink import write_identity
    base = {"source": "opensensemap", "entity_id": "b1", "sensor_id": "s1", "field": "unit",
            "regime": "user_typed", "key": None, "status": "missing"}
    assert write_identity(tmp_path, [{**base, "raw": None, "label": None},
                                     {**base, "raw": "None", "key": "none", "status": "ok", "label": None}]) == 2


def test_a_momentarily_locked_file_is_retried(tmp_path, monkeypatch):
    """Windows refuses to replace a file another process has just opened; the write retries."""
    import os
    from anchorkey import manifest
    real, calls = os.replace, {"n": 0}

    def flaky(src, dst):
        calls["n"] += 1
        if calls["n"] < 3:
            raise PermissionError(5, "Access is denied")
        return real(src, dst)

    monkeypatch.setattr(manifest.os, "replace", flaky)
    monkeypatch.setattr("time.sleep", lambda s: None)
    write_readings(tmp_path, [r()])
    assert calls["n"] == 3 and len(read_readings(tmp_path, "opensensemap", "b1", "s1")) == 1


# --------------------------------------------------------------------------- #
# Fixes after the v0.3.0 fix review (D-061).
# --------------------------------------------------------------------------- #
def test_a_torn_last_log_line_does_not_stop_the_sink(tmp_path):
    """A crash mid-append leaves half a line; the next conflict must still be written and the log
    must stay one JSON object per line."""
    write_readings(tmp_path, [r(value="13.5")])
    write_readings(tmp_path, [r(value="14.0")])
    log = tmp_path / "conflicts.jsonl"
    with open(log, "a", encoding="utf-8", newline="\n") as f:
        f.write('{"record_key": "ab')                  # the crash
    assert write_readings(tmp_path, [r(value="15.0")]).conflicts == 1
    rows = [json.loads(l) for l in log.read_text(encoding="utf-8").splitlines()]
    assert [c["received"] for c in rows] == ["14.0", "15.0"]


def test_a_revision_in_a_new_number_format_is_not_logged_again(tmp_path):
    """openSenseMap moved from "14.00" to 14.0: the same revision, so one log line."""
    write_readings(tmp_path, [r(value="13.50")])
    write_readings(tmp_path, [r(value="14.00")])
    write_readings(tmp_path, [r(value=14.0)])
    assert len((tmp_path / "conflicts.jsonl").read_text(encoding="utf-8").splitlines()) == 1


# --------------------------------------------------------------------------- #
# D-064: one definition of "the same value".
# --------------------------------------------------------------------------- #
def test_minus_zero_and_zero_are_one_revision(tmp_path):
    write_readings(tmp_path, [r(value="1.0")])
    write_readings(tmp_path, [r(value="-0.0")])
    write_readings(tmp_path, [r(value=0.0)])
    assert len((tmp_path / "conflicts.jsonl").read_text(encoding="utf-8").splitlines()) == 1


def test_a_revision_past_28_digits_is_not_rounded_away(tmp_path):
    """Decimal.normalize() rounds to 28 digits; the key must not, or a real revision is dropped."""
    write_readings(tmp_path, [r(value="2")])
    write_readings(tmp_path, [r(value="1")])                       # one revision
    write_readings(tmp_path, [r(value="1." + "0" * 27 + "1")])     # another, 29 digits
    assert len((tmp_path / "conflicts.jsonl").read_text(encoding="utf-8").splitlines()) == 2


# --------------------------------------------------------------------------- #
# K8: lineage carried in the bronze row (work order D-096, D-098).
# --------------------------------------------------------------------------- #
def cap(run="20261213T035521Z-94297673", seq=2, sha="a" * 64, server="Sun, 13 Dec 2026 03:55:22 GMT"):
    return {"run": run, "seq": seq, "sha256": sha, "server_time": server}


def test_a_written_reading_carries_exactly_its_captures_four_lineage_fields(tmp_path):
    write_readings(tmp_path, [r()], capture=cap())
    [row] = read_readings(tmp_path, "opensensemap", "b1", "s1")
    assert {k: row[k] for k in ("capture_run", "capture_seq", "capture_sha256", "server_time")} == {
        "capture_run": "20261213T035521Z-94297673", "capture_seq": 2, "capture_sha256": "a" * 64,
        "server_time": "Sun, 13 Dec 2026 03:55:22 GMT"}
    assert set(row) == {"source", "entity_id", "sensor_id", "observed_at", "value", "record_key",
                        "capture_run", "capture_seq", "capture_sha256", "server_time"}


def test_a_duplicate_or_a_revision_keeps_the_first_captures_lineage(tmp_path):
    write_readings(tmp_path, [r(value="13.5")], capture=cap(seq=2))
    before = (tmp_path / "readings/opensensemap/b1/s1/2026-12-05.jsonl").read_bytes()
    res = write_readings(tmp_path, [r(value="13.50")], capture=cap(run="later-run", seq=9, sha="b" * 64))
    assert res.duplicates == 1
    res = write_readings(tmp_path, [r(value="14.0")], capture=cap(run="later-run", seq=10, sha="c" * 64))
    assert res.conflicts == 1
    assert (tmp_path / "readings/opensensemap/b1/s1/2026-12-05.jsonl").read_bytes() == before
    [row] = read_readings(tmp_path, "opensensemap", "b1", "s1")
    assert (row["capture_run"], row["capture_seq"], row["value"]) == ("20261213T035521Z-94297673", 2, "13.5")


def test_without_a_capture_rows_have_none_of_the_four_fields(tmp_path):
    write_readings(tmp_path, [r()])
    [row] = read_readings(tmp_path, "opensensemap", "b1", "s1")
    assert not {"capture_run", "capture_seq", "capture_sha256", "server_time"} & set(row)


def test_a_capture_without_a_date_header_stores_server_time_null(tmp_path):
    write_readings(tmp_path, [r()], capture=cap(server=None))
    [row] = read_readings(tmp_path, "opensensemap", "b1", "s1")
    assert "server_time" in row and row["server_time"] is None


@pytest.mark.parametrize("bad", [
    {"run": "x", "seq": 1, "sha256": "a" * 64},                                  # a key missing
    {**cap(), "server_time_unknown": True},                                      # a fifth key
    cap(run=""), cap(seq=0), cap(seq=True), cap(seq="2"), cap(sha="A" * 64), cap(sha="a" * 63),
    cap(server=1700000000), "not a dict",
])
def test_a_malformed_capture_is_refused_before_anything_is_written(tmp_path, bad):
    with pytest.raises(ValueError):
        write_readings(tmp_path, [r()], capture=bad)
    assert not (tmp_path / "readings").exists()


@pytest.mark.parametrize("content, expect", [
    (b"", b""),
    (b'{"a":1}\n', b'{"a":1}\n'),
    (b'{"a":1}\n{"b":', b'{"a":1}\n'),
    (b'{"b":', b""),
    (b'{"a":1}\n' + b"x" * 200_000, b'{"a":1}\n'),             # torn line longer than one block
    (b"y" * 150_000 + b"\n" + b"z" * 10, b"y" * 150_000 + b"\n"),
])
def test_repair_tail_cuts_only_a_torn_last_line(tmp_path, content, expect):
    from anchorkey.pipeline.sink import _repair_tail
    p = tmp_path / "log.jsonl"
    p.write_bytes(content)
    _repair_tail(p)
    assert p.read_bytes() == expect


def test_repair_tail_does_not_read_the_whole_file(tmp_path, monkeypatch):
    from anchorkey.pipeline import sink
    p = tmp_path / "log.jsonl"
    p.write_bytes(b'{"a":1}\n' * 100_000 + b'{"torn"')
    monkeypatch.setattr(Path, "read_bytes", lambda self: pytest.fail("read the whole file"))
    sink._repair_tail(p)
    monkeypatch.undo()
    assert p.read_bytes().endswith(b'{"a":1}\n') and p.stat().st_size == 800_000
