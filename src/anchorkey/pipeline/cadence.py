# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
The polling schedule a rules file's `[cadence]` table describes. Pure functions: no clock, no I/O.

    next_interval(cadence, now, last_new_at)  ->  seconds until the next poll
    replay(cadence, reading_times, start, end) ->  the poll times that schedule would make

A source is polled every `interval_seconds` while new readings keep arriving. Once nothing new has
arrived for `dormant_after_seconds`, it is polled every `dormant_interval_seconds` instead, until a
poll brings something new. The schedule reacts only to whether anything new arrived, never to what
the values were.

THE TRADE-OFF (measured on a frozen week of openSenseMap data, Paper 3)
    With mode = "range_catchup" nothing is lost at any interval: the interval only sets how late a
    reading is seen (about half the interval on average, at most the whole interval). The dormant
    back-off adds one more delay: a source that wakes up after a silence is noticed at the next
    dormant poll, up to `dormant_interval_seconds` later. With mode = "latest_state", polling
    slower than the source reports loses the readings in between.

DORMANT PROBES
    dormant_probe = "per_sensor" asks each sensor's range during dormancy; "per_box" asks once per
    box for the latest state of all its sensors, which is far cheaper when most of a fleet is
    dormant. The probe only answers "has anything new arrived?". Two rules keep "per_box" lossless:
      * judge "new" by each sensor's own last reading, not a box-level timestamp (openSenseMap
        stopped maintaining its box-level lastMeasurementAt in December 2026);
      * on wake-up, catch each sensor up from its last SUCCESSFUL catch-up, not from the probe, so
        readings taken while the box looked dormant are fetched too.
    The schedule (`replay`) is the same for both; only the request made during dormancy differs.
"""

from __future__ import annotations

import bisect
from typing import Sequence

from ..rules import Cadence

__all__ = ["next_interval", "is_dormant", "replay"]


def is_dormant(cadence: Cadence, now: float, last_new_at: float) -> bool:
    """True once nothing new has arrived for `dormant_after_seconds`."""
    return now - last_new_at >= cadence.dormant_after_seconds


def next_interval(cadence: Cadence, now: float, last_new_at: float) -> float:
    """Seconds until the next poll, given when new data last arrived (or when polling started)."""
    if now < last_new_at:
        raise ValueError("last_new_at is in the future")
    return cadence.dormant_interval_seconds if is_dormant(cadence, now, last_new_at) else cadence.interval_seconds


def replay(cadence: Cadence, reading_times: Sequence[float], start: float, end: float) -> list[float]:
    """The poll times in [start, end) this schedule makes against a known reading timeline.

    A poll "brings something new" if any reading has a time in (previous poll, this poll]. The
    first interval counts from `start`, which is treated as the moment data was last new.
    """
    if end <= start:
        raise ValueError("end must be after start")
    times = sorted(reading_times)
    polls: list[float] = []
    p = prev = last_new = float(start)
    while True:
        p += next_interval(cadence, p, last_new)
        if p >= end:
            return polls
        polls.append(p)
        if bisect.bisect_right(times, p) > bisect.bisect_right(times, prev):
            last_new = p
        prev = p
