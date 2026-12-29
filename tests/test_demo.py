# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""`anchorkey demo`: offline, the same every time, and it shows what it says it shows."""

from __future__ import annotations

import json
import socket
from importlib.resources import files

import pytest

from anchorkey import cli, labels
from anchorkey.pipeline import demo


@pytest.fixture
def offline(monkeypatch):
    def refuse(*a, **k):
        raise AssertionError("the demo used the network")
    for name in ("socket", "create_connection", "getaddrinfo"):
        monkeypatch.setattr(socket, name, refuse)


def tree(root):
    return {p.relative_to(root).as_posix(): p.read_bytes() for p in root.rglob("*") if p.is_file()}


def test_the_loop_runs_offline_and_leaves_work_for_a_person(tmp_path, offline):
    said = []
    got = demo.run(tmp_path / "d", say=said.append)
    assert got["failed"] == [] and got["invariants"]["idempotency_hash_match"] is True
    assert got["readings"] == got["waiting_before"] == 854          # nothing is resolved without a decision
    assert got["waiting_after"] == 180                              # the undecided PMS 7003, kept and marked
    keys = {k for item in got["items"] for k in item["keys"]}
    assert "pms7003" in keys and "bme280" in keys                   # no decision; and a failed thermometer
    text = "\n".join(said)
    for typed in ("SDS 011", "SDS011", "BME280", "Bme280", "PMS 7003"):
        assert typed in text
    assert labels.validate(tmp_path / "d" / "labels.jsonl") == []
    assert "<html" in got["page"].read_text(encoding="utf-8").lower()


def test_every_run_leaves_the_same_store_and_ledger(tmp_path, offline):
    demo.run(tmp_path / "a", say=lambda s: None)
    demo.run(tmp_path / "b", say=lambda s: None)
    a, b = tree(tmp_path / "a"), tree(tmp_path / "b")
    assert a.pop("queue.html") and b.pop("queue.html")              # it names its own folder by a hash
    assert a and a == b


def test_it_never_writes_over_anything(tmp_path, offline, capsys):
    (tmp_path / "mine.txt").write_text("keep me", encoding="utf-8")
    assert cli.main(["demo", "--out", str(tmp_path)]) == 1
    assert "not empty" in capsys.readouterr().err
    assert tree(tmp_path) == {"mine.txt": b"keep me"}


def test_the_sample_carries_no_names_places_or_owners():
    doc = json.loads(files("anchorkey.pipeline").joinpath("demo_data", "opensensemap.json").read_text(encoding="utf-8"))
    assert doc["license"] == "ODC-PDDL-1.0"
    for box in doc["boxes"]:
        assert set(box) == {"_id", "sensors"}
        for s in box["sensors"]:
            assert set(s) == {"_id", "title", "unit", "sensorType", "readings"}
