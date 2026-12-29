# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
Checking a silver build (`anchorkey silver --check-silver`). Standard library only.

    invariants, gaps = check(rules, root, ledger)      the latest build
    failed(invariants)                                 the names of those that must not happen

  idempotency_hash_match       the build made again from its manifest gives the same bytes
  overlapping_valid_intervals  pairs of live verdicts on one target with overlapping valid time
  overlapping_system_intervals the same, at any time in the ledger's history up to the build's as_of
  silent_valid_time_gaps       holes between the live verdicts on one target. In a hole a broader
                               verdict, if there is one, takes over without a word: a channel known
                               to be an SDS011 goes back to being what its owner typed, resolved
                               and wrong, so quarantine_count does not show it. It can be meant, so
                               it is reported and is not a failure.
  quarantine_count             silver rows with no verdict (unresolved or missing_key)

The ledger refuses to load with either kind of overlap, so those two are a second opinion and should
be 0. A check takes about as long as a full build, and as much disk as silver while it runs.
"""

from __future__ import annotations

import hashlib
import json
import tempfile
from pathlib import Path

from .. import labels
from ..rules import Rules
from . import silver

__all__ = ["check", "failed", "valid_overlaps", "valid_gaps", "system_overlaps"]


def _digest(base: Path) -> str:
    """One hash over silver's rows and saved states: names and bytes."""
    h = hashlib.sha256()
    for kind in ("readings", "state"):
        for f in sorted((base / kind).rglob("*")):
            if f.is_file():
                h.update(f"{f.relative_to(base).as_posix()}\0{f.stat().st_size}\0".encode())
                h.update(f.read_bytes())
    return h.hexdigest()


def _by_target(entries) -> list[list]:
    out: dict = {}
    for e in entries:
        if e.action not in ("retract", "distinct_from"):       # a pair constraint resolves nothing
            out.setdefault(e.target, []).append(e)
    return list(out.values())


def valid_overlaps(live) -> int:
    """Pairs of verdicts on one target whose valid times overlap."""
    return sum(labels._overlaps(x, y) for g in _by_target(live) for i, x in enumerate(g) for y in g[:i])


def valid_gaps(live) -> list[tuple]:
    """(target, from, to) for every hole between the verdicts on one target."""
    gaps = []
    for g in _by_target(live):
        # None is unbounded: first as a start, last as an end.
        spans = sorted(((e.valid_from, e.valid_to) for e in g), key=lambda s: (s[0] is not None, s[0] or 0))
        end = spans[0][1]
        for start, stop in spans[1:]:
            if end is None:
                break
            if start is not None and start > end:
                gaps.append((g[0].target, end, start))
            end = None if stop is None else max(end, stop)
    return gaps


def system_overlaps(entries) -> int:
    """Pairs of verdicts on one target that overlap in valid time and were both in force at some
    moment of transaction time. A verdict is in force from its recorded_at until the recorded_at of
    the retract that withdrew it."""
    by_seq, live, until = {}, {}, {}
    for e in entries:
        by_seq[e.seq] = e
        if e.action == "retract":
            for s in labels._retracted_by(e, by_seq, live):
                del live[s]
                until[s] = e.recorded_at
        else:
            live[e.seq] = e

    def together(x, y) -> bool:
        ends = [until[e.seq] for e in (x, y) if e.seq in until]
        return not ends or max(x.recorded_at, y.recorded_at) < min(ends)

    return sum(labels._overlaps(x, y) and together(x, y)
               for g in _by_target(entries) for i, x in enumerate(g) for y in g[:i])


def failed(invariants: dict) -> list[str]:
    """The invariants that do not hold. Gaps and undecided rows are facts to look at, not failures."""
    return [n for n, bad in (("idempotency_hash_match", invariants["idempotency_hash_match"] is not True),
                             ("overlapping_valid_intervals", invariants["overlapping_valid_intervals"] != 0),
                             ("overlapping_system_intervals", invariants["overlapping_system_intervals"] != 0)) if bad]


def check(rules: Rules, root: str | Path, ledger: str | Path, *, workdir: str | Path | None = None,
          lock_timeout: float = 600.0) -> tuple[dict, list[tuple]]:
    """Check the store's latest build. Returns the invariants and the gaps as (target, from, to).
    The second copy goes to a temporary folder (under `workdir` if given) and is deleted."""
    root = Path(root)
    manifest = silver.read_builds(root)[-1]
    with tempfile.TemporaryDirectory(prefix="replay-", dir=workdir) as d:
        silver.replay(rules, root, ledger, manifest, Path(d) / "silver", lock_timeout=lock_timeout)
        same = _digest(Path(d) / "silver") == _digest(root / "silver")
    book = labels.load(ledger)
    live = book.view(as_of=manifest["as_of"])
    gaps = valid_gaps(live)
    undecided = 0
    for f in (root / "silver" / "readings").rglob("*.jsonl"):
        with open(f, encoding="utf-8") as lines:
            undecided += sum(json.loads(l)["resolution"] in ("unresolved", "missing_key") for l in lines)
    if silver.read_builds(root)[-1] != manifest:       # the comparison above mixed two builds
        raise silver.SilverRefused("another build ran during the check; check again")
    return {"idempotency_hash_match": same,
            "overlapping_valid_intervals": valid_overlaps(live),
            "overlapping_system_intervals": system_overlaps(book.entries[:manifest["ledger"]["seq"]]),
            "silent_valid_time_gaps": len(gaps),
            "quarantine_count": undecided}, gaps


def describe_gap(gap: tuple) -> str:
    target, start, end = gap
    return (f"GAP: no verdict on {labels._show(target)} from {start:%Y-%m-%dT%H:%M:%SZ} to "
            f"{end:%Y-%m-%dT%H:%M:%SZ}; a broader verdict applies there, if any")
