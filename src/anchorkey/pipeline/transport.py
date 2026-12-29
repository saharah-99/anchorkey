# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
HTTP for `anchorkey run`: paced, retried, recorded, redacted, and on a trusted clock. Stdlib only.

    t = HttpTransport(rules, capture_root, user_agent="...")
    report = run_pass(rules, entities, root, t.fetch, t.now)
    t.close()                      # writes the pass's manifest.json

EVERY RESPONSE IS RECORDED (anchorkey.manifest): one run folder per pass under capture_root, with
the hash of what was received and of what was stored. Detail responses are redacted in memory
first (the rules' drop_paths), so account fields never reach the disk.

THE CLOCK (workspace rule D-043/D-044)
    The first call to now() compares the local clock with the source's (its HTTP Date header). Within
    2 minutes the local clock stands. Beyond that an independent server is asked; if the two servers
    agree their time is used; if not, an NTP server breaks the tie; if no two agree, now() raises
    ClockUnresolved and nothing time-based is computed. A wrong local clock once produced a fake
    12-hour outage, so this check runs before any window is chosen.
"""

from __future__ import annotations

import datetime as dt
import email.utils
import platform
import socket
import struct
import time
import urllib.error
import urllib.request
from pathlib import Path

from .. import __version__
from ..manifest import Attempt, Recorder, clock_verdict
from ..rules import Rules
from .adapter import redact

__all__ = ["HttpTransport", "ClockUnresolved", "check_clock", "http_offset", "ntp_offset"]

SECOND_SERVER = "https://www.google.com"   # agreed with NTP within 1 s when measured (github.com did not)
NTP_SERVER = ("time.windows.com", 123)
RETRIES = 3
MAX_RETRY_AFTER = 60.0     # seconds: the longest a 429's Retry-After is honoured before giving up


class ClockUnresolved(RuntimeError):
    pass


def http_offset(url: str, user_agent: str) -> float | None:
    """Server time minus local time (seconds) from one HEAD request's Date header."""
    req = urllib.request.Request(url, method="HEAD", headers={"User-Agent": user_agent})
    try:
        sent = time.time()
        with urllib.request.urlopen(req, timeout=30) as r:
            date = r.headers.get("Date")
        done = time.time()
    except urllib.error.HTTPError as e:            # an error response still carries the server's time
        done, date = time.time(), e.headers.get("Date")
    except (urllib.error.URLError, TimeoutError, ConnectionError, OSError):
        return None
    if not date:
        return None
    return email.utils.parsedate_to_datetime(date).timestamp() - (sent + done) / 2


def ntp_offset(server: tuple[str, int] = NTP_SERVER) -> float | None:
    """Authoritative UTC minus local time (seconds) from one SNTP query (RFC 4330)."""
    packet = b"\x1b" + 47 * b"\x00"               # LI 0, version 3, mode 3 (client)
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.settimeout(10)
            sent = time.time()
            sock.sendto(packet, server)
            data, _ = sock.recvfrom(48)
            done = time.time()
    except OSError:
        return None
    if len(data) < 48:
        return None
    secs, frac = struct.unpack("!II", data[40:48])
    return secs - 2_208_988_800 + frac / 2**32 - (sent + done) / 2


def check_clock(url: str, user_agent: str) -> dict:
    """The workspace clock rule, as a record: compare the local clock with `url`'s Date header; within
    2 minutes the local clock stands; beyond that ask an independent server, and if the two disagree
    an NTP server; no two agreeing means clock_unresolved (offset None). Offsets are SERVER MINUS
    LOCAL. The unrounded offset to apply is in the record's "_offset" (not stored)."""
    r = lambda x: None if x is None else round(x, 1)
    a = http_offset(url, user_agent)
    b = utc = None
    if a is None:
        verdict, offset = "clock_unresolved", None          # the source gave no time to check
    else:
        verdict, offset = clock_verdict(a)
        if verdict == "needs_second_server":
            b = http_offset(SECOND_SERVER, user_agent)
            if b is None:
                # The second server is unreachable: NTP can still stand in for it, but two
                # sources must still agree (clock_verdict decides with what it is given).
                utc = ntp_offset()
                verdict, offset = clock_verdict(a, utc)
            else:
                verdict, offset = clock_verdict(a, b)
                if verdict == "needs_utc_source":
                    utc = ntp_offset()
                    verdict, offset = clock_verdict(a, b, utc)
        if offset is None:
            verdict = "clock_unresolved"
    # Offsets here are SERVER MINUS LOCAL; per-request clock_skew_seconds in captures.jsonl are
    # LOCAL MINUS SERVER (MANIFEST-SPEC). The record says so, so nobody adds them up wrongly.
    return {"verdict": verdict, "offset_seconds": r(offset), "source_offset": r(a),
            "second_server": SECOND_SERVER, "second_server_offset": r(b),
            "utc_source": f"ntp://{NTP_SERVER[0]}", "utc_offset": r(utc),
            "convention": "server minus local, seconds", "_offset": offset}


class HttpTransport:
    def __init__(self, rules: Rules, capture_root: str | Path, *, user_agent: str | None = None,
                 tool: dict | None = None):
        if rules.requests is None:
            raise ValueError("the rules need a [requests] table")
        self.rules = rules
        self.ua = user_agent or f"anchorkey/{__version__} (+https://github.com/saharah-99/anchorkey)"
        self.pace = rules.requests.min_seconds_between_requests
        self.rec = Recorder(capture_root, f"run-{rules.source_id}", pace=self.pace,
                            row_cap=rules.requests.row_cap,
                            source={"id": rules.source_id, "base_url": rules.base_url,
                                    "data_license": rules.data_license},
                            tool={"anchorkey_version": __version__, "rules_sha256": rules.sha256,
                                  "python": platform.python_version(), **(tool or {})})
        self.clock: dict | None = None
        self._offset = 0.0
        self._last: dict | None = None

    # -- the clock ------------------------------------------------------------ #
    def _establish_clock(self) -> None:
        clock = check_clock(self.rules.base_url + "/", self.ua)
        self._raw_offset = clock.pop("_offset")
        self.clock = clock
        self.rec.extra["clock_check"] = self.clock             # recorded before any refusal
        self.rec.checkpoint()          # on disk now: a pass that crashes keeps its clock verdict
        if self.clock["offset_seconds"] is None:
            raise ClockUnresolved(f"clock_unresolved: {self.clock}")
        self._offset = self._raw_offset

    def now(self) -> dt.datetime:
        """Current time on the trusted clock (see the module docstring)."""
        if self.clock is None:
            self._establish_clock()
        return dt.datetime.fromtimestamp(time.time() + self._offset, dt.timezone.utc)

    # -- requests --------------------------------------------------------------- #
    def fetch(self, path: str, purpose: str) -> tuple[int, bytes]:
        time.sleep(self.rec.wait_before_next())
        url = self.rules.base_url + path
        req = urllib.request.Request(url, headers={"User-Agent": self.ua, "Accept": "application/json"})
        attempts = []
        for n in range(RETRIES):
            if n:
                last = attempts[-1]
                wait = 5.0 * n
                if last.status == 429:                          # the source asked us to slow down
                    ra = {k.lower(): v for k, v in last.headers.items()}.get("retry-after")
                    try:
                        wait = max(wait, float(ra)) if ra is not None else wait
                    except ValueError:
                        pass
                    if wait > MAX_RETRY_AFTER:
                        break
                time.sleep(wait)
            sent = time.time()
            try:
                with urllib.request.urlopen(req, timeout=90) as r:
                    status, body, hdrs = r.status, r.read(), dict(r.headers.items())
            except urllib.error.HTTPError as e:
                status, body, hdrs = e.code, e.read() or b"", dict(e.headers.items())
            except (urllib.error.URLError, TimeoutError, ConnectionError, OSError) as e:
                status, body, hdrs = 0, str(e).encode(), {}
            attempts.append(Attempt(sent, time.time(), status, hdrs, body))
            if status and status < 500 and status != 429:
                break
        last = attempts[-1]
        stored, applied = last.body, []
        if purpose == "detail" and last.status == 200:
            stored, applied = redact(last.body, self.rules)
        self._last = self.rec.record(url, purpose, attempts, stored_body=stored, redaction=applied)
        return last.status, stored

    @property
    def run_id(self) -> str:
        return self.rec.run_id

    def last_capture(self) -> dict | None:
        """The capture line the last fetch() recorded (seq, stored_sha256, headers, ...), or None
        before the first. fetch() keeps returning (status, body), so test doubles stay simple;
        `anchorkey run` reads each response's lineage from here."""
        return self._last

    def close(self) -> Path:
        return self.rec.checkpoint()
