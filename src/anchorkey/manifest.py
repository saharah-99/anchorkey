# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
anchorkey.manifest: a recorded capture of a public API, and a check that the record holds.

A capture is one run of a script that calls a public API. The run writes, next to the raw responses:

  * ``captures.jsonl``: one JSON object per request, in request order;
  * ``manifest.json``: one JSON object describing the run, including the SHA-256 of the final
    ``captures.jsonl`` bytes.

Both are written with sorted keys, UTF-8 and ``\\n`` line endings, so the same content always gives
the same bytes. Anyone holding the run folder can call ``verify_run`` and check that every stored
response still hashes to what was recorded, and that the log is the one the manifest names.

This module does no networking. The caller makes the HTTP request(s) and hands each attempt to
``Recorder.record``, which decides what the attempt means. Three of those decisions are easy to get
wrong, and each was wrong once in practice:

  * **Host gaps are measured from when the previous request finished**, not from when it was sent.
    A request that spent 30 s retrying a failing server is not 30 s of the host being away.
  * **A 5xx answer is a source gap.** The server answered and said it could not serve; for that
    window nothing can be said about any sensor, so analysis must not read it as sensors going
    quiet. A request with no answer at all (``http_status`` 0) is a ``network`` gap: it shows
    neither a source outage nor dormancy.
  * **Clock skew is measured on the attempt that returned the ``Date`` header**, as the midpoint of
    that attempt minus the server time. Measuring from the first attempt's send time charges the
    retry backoff to the clock.

Gaps are observation gaps: intervals in which the run could not see the source. They are never
evidence that a sensor was dormant.
"""

from __future__ import annotations

import datetime as dt
import email.utils
import hashlib
import json
import os
import secrets
import time
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Any, Callable, Iterable

__all__ = [
    "MANIFEST_VERSION", "PURPOSES", "FLAGS", "GAP_KINDS", "HEADER_KEEP", "SKEW_LIMIT_SECONDS",
    "Attempt", "Recorder", "dumps_line", "load_run", "verify_run", "derive_host_gaps",
    "host_gap_threshold", "measurement_summary", "iso", "parse_iso", "clock_verdict",
    "CLOCK_VERDICTS",
]

MANIFEST_VERSION = 1
PURPOSES = ("list", "detail", "data_probe", "data_window", "data_chunk", "bulk_check",
            "conditional_check")
FLAGS = ("possible_truncation", "late_arrival", "source_gap", "clock_skew", "host_gap_before",
         "http_error", "empty_body")
GAP_KINDS = ("host", "source", "network")
HEADER_KEEP = ("content-type", "content-length", "etag", "last-modified", "cache-control", "date")
SKEW_LIMIT_SECONDS = 120.0
CLOCK_VERDICTS = ("local_ok", "needs_second_server", "servers_agree", "needs_utc_source",
                  "two_of_three", "clock_unresolved")

MANIFEST_REQUIRED = {
    "manifest_version": int, "run_id": str, "purpose": str, "source": dict, "tool": dict,
    "started_at_utc": str, "ended_at_utc": str, "pacing": dict, "window": (dict, type(None)),
    "cohort": (dict, type(None)), "gaps": list, "request_count": int, "captures_sha256": str,
}
CAPTURE_REQUIRED = {
    "seq": int, "requested_at_utc": str, "method": str, "url": str, "purpose": str,
    "http_status": int, "elapsed_ms": int, "headers": dict, "raw_sha256": str, "raw_bytes": int,
    "stored_path": str, "stored_sha256": str, "redaction": list, "parse": (dict, type(None)),
    "flags": list,
}
# Added after the step-0 pilot; absent from its manifest and captures, so optional.
CAPTURE_OPTIONAL = {
    "clock_skew_seconds": (int, float, type(None)), "attempts": int,
    "expected_interval_seconds": (int, float),
}


# --------------------------------------------------------------------------- #
# Small helpers.
# --------------------------------------------------------------------------- #
def iso(t: dt.datetime | float) -> str:
    """RFC 3339 UTC with milliseconds and a Z suffix. Accepts a datetime or a POSIX timestamp."""
    if not isinstance(t, dt.datetime):
        t = dt.datetime.fromtimestamp(t, dt.timezone.utc)
    if t.tzinfo is None:
        raise ValueError("naive datetime; pass an aware UTC time")
    return t.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def parse_iso(s: str) -> dt.datetime:
    t = dt.datetime.fromisoformat(s.replace("Z", "+00:00"))
    if t.tzinfo is None:
        raise ValueError(f"timestamp without a zone: {s!r}")
    return t


def dumps_line(obj: dict) -> str:
    """The one serialization for a captures.jsonl line (sorted keys, no ASCII escaping)."""
    return json.dumps(obj, sort_keys=True, ensure_ascii=False) + "\n"


def parse_jsonl(data: bytes) -> list[dict]:
    """Every object in a JSON Lines file's bytes. A line ends at a newline and nowhere else:
    str.splitlines would also cut at U+2028, U+2029 and U+0085, which JSON lets stand unescaped
    inside a string, and people do paste them into sensor names and titles."""
    return [json.loads(l) for l in data.decode("utf-8").split("\n") if l.strip()]


def _dumps_manifest(obj: dict) -> str:
    return json.dumps(obj, sort_keys=True, indent=2, ensure_ascii=False) + "\n"


def _sha256(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def clock_verdict(server_a: float, server_b: float | None = None, utc: float | None = None, *,
                  tolerance: float = SKEW_LIMIT_SECONDS) -> tuple[str, float | None]:
    """Which clock to trust (the workspace clock rule). Each argument is that source's offset from
    the local clock, in seconds (source time minus local time): `server_a` the server being
    measured, `server_b` an independent second server, `utc` an authoritative UTC source (NTP).

    Returns (verdict, offset to add to local time), or (verdict, None) when nothing may be computed
    yet. Verdicts, in the order the rule asks for evidence:
        local_ok             |A| within tolerance: the local clock is fine (offset 0)
        needs_second_server  A disagrees with local; ask B before trusting either
        servers_agree        A and B agree: use their time
        needs_utc_source     A and B disagree; ask an authoritative UTC source
        two_of_three         two of A, B and UTC agree: use that time
        clock_unresolved     no two agree: compute no ages, windows or dates
    """
    if abs(server_a) <= tolerance:
        return "local_ok", 0.0
    if server_b is None:
        return "needs_second_server", None
    if abs(server_a - server_b) <= tolerance:
        return "servers_agree", (server_a + server_b) / 2
    if utc is None:
        return "needs_utc_source", None
    for x in (server_a, server_b):
        if abs(x - utc) <= tolerance:
            return "two_of_three", (x + utc) / 2
    return "clock_unresolved", None


def host_gap_threshold(pace: float, expected_interval: float) -> float:
    """Idle time above which the run could not have been watching: max(3 x pace, expected + 30 s)."""
    return max(3 * pace, expected_interval + 30)


def _observed(value: Any) -> tuple[dt.datetime | None, str] | None:
    """(parsed UTC time or None, text to report). Zone-aware times are reported as RFC 3339 UTC so
    two formats of one source compare; a time without a zone is kept as given, never guessed."""
    if not isinstance(value, str) or not value:
        return None
    try:
        t = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None, value
    return (t, iso(t)) if t.tzinfo is not None else (None, value)


def measurement_summary(body: bytes, time_field: str | tuple[str, ...] = ("createdAt", "time")
                        ) -> dict | None:
    """record_count and first/last observation time for a JSON list of measurements, else None.

    ``time_field`` may name several fields; the first one a row has is used. (openSenseMap sent
    ``createdAt`` until December 2026 and ``time`` after its platform migration.)
    """
    try:
        rows = json.loads(body)
    except ValueError:
        return None
    if not isinstance(rows, list):
        return None
    fields = (time_field,) if isinstance(time_field, str) else tuple(time_field)
    seen = []
    for r in rows:
        if isinstance(r, dict):
            v = next((r[f] for f in fields if f in r), None)
            o = _observed(v)
            if o is not None:
                seen.append(o)
    aware = sorted(seen, key=lambda o: o[0]) if seen and all(o[0] for o in seen) else         sorted(seen, key=lambda o: o[1])
    return {"record_count": len(rows), "first_observed_at": aware[0][1] if aware else None,
            "last_observed_at": aware[-1][1] if aware else None}


# --------------------------------------------------------------------------- #
# Recording.
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class Attempt:
    """One try at a request. Times are POSIX seconds from the caller's clock (time.time())."""
    sent: float
    done: float
    status: int                      # 0 = no HTTP answer (DNS, connect, timeout)
    headers: dict = field(default_factory=dict)
    body: bytes = b""

    def __post_init__(self):
        if self.done < self.sent:
            raise ValueError("an attempt cannot finish before it was sent")


class Recorder:
    """Writes one run folder per MANIFEST-SPEC v1.

    ``source`` and ``tool`` go into the manifest as given (the caller knows its licence, terms and
    script hash). ``pace`` is the minimum polite spacing the caller enforces between requests; use
    ``wait_before_next()`` to honour it. ``row_cap`` is the source's documented maximum rows per
    response: a measurement list that reaches it is flagged ``possible_truncation``.
    ``store_root`` (default: the run folder) is the folder stored files must stay inside; set it to
    a parent when several runs share one store, for example resumable daily chunks.
    """

    def __init__(self, out_root: Path | str, purpose: str, *, source: dict, tool: dict,
                 pace: float, row_cap: int | None = None,
                 time_field: str | tuple[str, ...] = ("createdAt", "time"),
                 clock: Callable[[], float] = time.time, run_id: str | None = None,
                 store_root: Path | str | None = None):
        self.clock = clock
        self.start = clock()
        self.run_id = run_id or (dt.datetime.fromtimestamp(self.start, dt.timezone.utc)
                                 .strftime("%Y%m%dT%H%M%SZ") + "-" + secrets.token_hex(4))
        self.purpose = purpose
        self.source, self.tool = source, tool
        self.pace, self.row_cap, self.time_field = pace, row_cap, time_field
        self.dir = Path(out_root) / self.run_id
        self.dir.mkdir(parents=True, exist_ok=False)
        self.store_root = Path(store_root).resolve() if store_root else self.dir.resolve()
        if not _inside(self.dir.resolve(), self.store_root):
            raise ValueError("store_root must contain the run folder")
        self.captures: list[dict] = []
        self.gaps: list[dict] = []
        self.extra: dict = {}
        self.skews: list[float] = []
        self.last_done: float | None = None
        self._anchor: tuple[dt.datetime, float] | None = None   # (server time, local time then)

    # -- pacing and time ---------------------------------------------------- #
    def wait_before_next(self) -> float:
        """Seconds the caller should sleep before sending, so requests start >= pace apart
        (measured from the end of the previous one)."""
        if self.last_done is None:
            return 0.0
        return max(0.0, self.pace - (self.clock() - self.last_done))

    def now(self) -> dt.datetime:
        """'Now' for ages and freshness: the last server Date, advanced by local elapsed time.
        Never the local clock alone, which has been wrong by hours."""
        if self._anchor is None:
            raise RuntimeError("no server Date header seen yet; record a response first")
        server, local = self._anchor
        return server + dt.timedelta(seconds=self.clock() - local)

    # -- one request -------------------------------------------------------- #
    def record(self, url: str, purpose: str, attempts: Iterable[Attempt], *, method: str = "GET",
               expected_interval: float | None = None, store_as: str | None = None,
               stored_body: bytes | None = None, redaction: list | None = None) -> dict:
        """Record one logical request (all its attempts; the last one is the answer).

        ``expected_interval`` is how long the caller meant to be idle before this request (for
        example the poll period); it defaults to ``pace``. ``stored_body``/``redaction`` let a
        caller store a redacted copy: the raw hash is still computed on what was received.
        """
        attempts = list(attempts)
        if not attempts:
            raise ValueError("a request needs at least one attempt")
        if purpose not in PURPOSES:
            raise ValueError(f"purpose {purpose!r} not in {PURPOSES}")
        if any(b.sent < a.done for a, b in zip(attempts, attempts[1:])):
            raise ValueError("attempts overlap; pass them in the order they were made")
        first, last = attempts[0], attempts[-1]
        if self.last_done is not None and first.sent < self.last_done:
            raise ValueError("request sent before the previous one finished; record in order")
        expected = self.pace if expected_interval is None else float(expected_interval)
        seq = len(self.captures) + 1
        flags: list[str] = []

        # Host gap: idle time between the previous request finishing and this one starting.
        if self.last_done is not None:
            idle = first.sent - self.last_done
            if idle > host_gap_threshold(self.pace, expected):
                self.gaps.append({"after_seq": seq - 1, "kind": "host",
                                  "expected_seconds": round(expected, 1),
                                  "observed_seconds": round(idle, 1)})
                flags.append("host_gap_before")

        status = last.status
        if status not in (200, 304):
            flags.append("http_error")
        if status >= 500 or status == 0:
            self._unavailable(seq, "source" if status else "network", status)
            if status:
                flags.append("source_gap")

        hdrs = {k.lower(): v for k, v in last.headers.items()}
        skew = None
        if hdrs.get("date"):
            server = email.utils.parsedate_to_datetime(hdrs["date"])
            mid = (last.sent + last.done) / 2
            skew = round(mid - server.timestamp(), 1)
            self.skews.append(skew)
            self._anchor = (server + dt.timedelta(seconds=last.done - mid), last.done)
            if abs(skew) > SKEW_LIMIT_SECONDS:
                flags.append("clock_skew")

        body = last.body
        stored = body if stored_body is None else stored_body
        rel = PurePosixPath(store_as or f"{seq:04d}_{purpose}.json")
        dest = self._safe_path(rel)
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(stored)

        parse = None
        if purpose.startswith("data_") and status == 200 and body:
            parse = measurement_summary(body, self.time_field)
            if parse and self.row_cap is not None and parse["record_count"] >= self.row_cap:
                flags.append("possible_truncation")
        if not body:
            flags.append("empty_body")

        line = {"seq": seq, "requested_at_utc": iso(first.sent), "method": method, "url": url,
                "purpose": purpose, "http_status": status,
                "elapsed_ms": int(round((last.done - first.sent) * 1000)),
                "headers": {k: hdrs[k] for k in HEADER_KEEP if k in hdrs},
                "raw_sha256": _sha256(body), "raw_bytes": len(body), "stored_path": str(rel),
                "stored_sha256": _sha256(stored), "redaction": list(redaction or []),
                "parse": parse, "flags": flags, "clock_skew_seconds": skew,
                "attempts": len(attempts), "expected_interval_seconds": round(expected, 3)}
        self.captures.append(line)
        with (self.dir / "captures.jsonl").open("a", encoding="utf-8", newline="\n") as f:
            f.write(dumps_line(line))
        self.last_done = last.done
        return line

    def _unavailable(self, seq: int, kind: str, status: int) -> None:
        """One gap per unbroken run of failed requests with the same kind and status."""
        g = self.gaps[-1] if self.gaps else None
        if g and g["kind"] == kind and g.get("http_status") == status and g.get("last_seq") == seq - 1:
            g["last_seq"] = seq
            return
        self.gaps.append({"after_seq": seq - 1, "kind": kind, "cause": "unavailable",
                          "http_status": status, "first_seq": seq, "last_seq": seq})

    def _safe_path(self, rel: PurePosixPath) -> Path:
        dest = _resolve_stored(self.dir, rel, self.store_root)
        if dest is None:
            raise ValueError(f"stored path leaves the store root {self.store_root}: {rel}")
        return dest

    # -- run-level observations ----------------------------------------------- #
    def source_stale(self, newest_observed: dt.datetime | None, at: dt.datetime,
                     threshold_minutes: float = 30) -> dict | None:
        """Record a source gap if the newest observation across the source is too old at ``at``
        (server time). Flags the latest request, whose response showed it."""
        age = None if newest_observed is None else (at - newest_observed).total_seconds() / 60
        if age is not None and age <= threshold_minutes:
            return None
        gap = {"after_seq": len(self.captures), "kind": "source", "cause": "stale",
               "source_newest_observed_at": iso(newest_observed) if newest_observed else None,
               "age_minutes": None if age is None else round(age, 1),
               "threshold_minutes": threshold_minutes}
        self.gaps.append(gap)
        if self.captures and "source_gap" not in self.captures[-1]["flags"]:
            self.captures[-1]["flags"].append("source_gap")
        return gap

    # -- writing the run ----------------------------------------------------- #
    def checkpoint(self, *, window: dict | None = None, cohort: dict | None = None) -> Path:
        """(Re)write captures.jsonl and manifest.json from memory. Safe to call after every poll;
        recording can continue afterwards."""
        lines = "".join(dumps_line(c) for c in self.captures).encode("utf-8")
        manifest = {
            "manifest_version": MANIFEST_VERSION, "run_id": self.run_id, "purpose": self.purpose,
            "source": self.source, "tool": self.tool,
            "started_at_utc": iso(self.start), "ended_at_utc": iso(self.clock()),
            "pacing": {"min_seconds_between_requests": self.pace}, "window": window,
            "cohort": cohort, "gaps": self.gaps, "request_count": len(self.captures),
            "clock_skew_seconds": ({"min": min(self.skews), "max": max(self.skews)}
                                   if self.skews else None),
            "captures_sha256": _sha256(lines), **self.extra}
        _atomic_write(self.dir / "captures.jsonl", lines)
        _atomic_write(self.dir / "manifest.json", _dumps_manifest(manifest).encode("utf-8"))
        return self.dir

    finish = checkpoint


def _inside(path: Path, root: Path) -> bool:
    return path == root or root in path.parents


def _resolve_stored(run_dir: Path, rel: PurePosixPath, store_root: Path) -> Path | None:
    """The stored file's real location, or None if it is absolute or escapes store_root."""
    if rel.is_absolute() or (rel.parts and ":" in rel.parts[0]):    # "/x", "C:/x"
        return None
    dest = (run_dir / Path(*rel.parts)).resolve()
    return dest if _inside(dest, store_root.resolve()) else None


def replace_file(tmp, path, *, attempts: int = 8) -> None:
    """os.replace with a short retry. On Windows, replacing a file that another process (typically
    antivirus or the search indexer) has just opened fails with "Access is denied" for a moment;
    a few retries over about 3 seconds ride that out. Any other error, or a lock that persists, is
    raised as before."""
    for k in range(attempts):
        try:
            os.replace(tmp, path)
            return
        except PermissionError:
            if k == attempts - 1:
                raise
            time.sleep(0.025 * 2 ** k)


def atomic_write(path: Path | str, data: bytes) -> None:
    """Write `data` to `path` all or nothing: a temp file in the same folder, flushed to disk
    (fsync), then swapped in with replace_file. A reader, or a crash, sees the old file or the
    new one, never part of either. The temp file is removed if the write fails."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    try:
        with open(tmp, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        replace_file(tmp, path)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


_atomic_write = atomic_write


# --------------------------------------------------------------------------- #
# Reading and verifying a run.
# --------------------------------------------------------------------------- #
def load_run(run_dir: Path | str) -> tuple[dict, list[dict]]:
    run_dir = Path(run_dir)
    manifest = json.loads((run_dir / "manifest.json").read_bytes().decode("utf-8"))
    raw = (run_dir / "captures.jsonl").read_bytes().decode("utf-8")
    return manifest, [json.loads(l) for l in raw.split("\n") if l]


def _type_problems(where: str, obj: dict, required: dict, optional: dict | None = None) -> list[str]:
    out = []
    for k, t in required.items():
        if k not in obj:
            out.append(f"{where}: missing {k}")
        elif not isinstance(obj[k], t) or (t is int and isinstance(obj[k], bool)):
            out.append(f"{where}: {k} has type {type(obj[k]).__name__}")
    for k, t in (optional or {}).items():
        if k in obj and not isinstance(obj[k], t):
            out.append(f"{where}: {k} has type {type(obj[k]).__name__}")
    return out


def verify_run(run_dir: Path | str, *, check_stored: bool = True,
               store_root: Path | str | None = None) -> list[str]:
    """Every way the run folder disagrees with its own record. An empty list means it holds.

    Stored files must lie inside the run folder unless ``store_root`` names a parent folder the
    run shares with others; verifying such a run needs that folder too.
    """
    run_dir = Path(run_dir)
    root = Path(store_root).resolve() if store_root else run_dir.resolve()
    problems: list[str] = []
    try:
        manifest = json.loads((run_dir / "manifest.json").read_bytes().decode("utf-8"))
        raw = (run_dir / "captures.jsonl").read_bytes()
    except (OSError, ValueError) as e:
        return [f"cannot read run: {e}"]

    problems += _type_problems("manifest", manifest, MANIFEST_REQUIRED)
    if problems:
        return problems
    if manifest["manifest_version"] != MANIFEST_VERSION:
        problems.append(f"manifest: version {manifest['manifest_version']} is not {MANIFEST_VERSION}")
    if _sha256(raw) != manifest["captures_sha256"]:
        problems.append("captures.jsonl does not hash to captures_sha256")
    if b"\r" in raw:
        problems.append("captures.jsonl has CR line endings")
    for k in ("started_at_utc", "ended_at_utc"):
        try:
            parse_iso(manifest[k])
        except ValueError:
            problems.append(f"manifest: {k} is not an RFC 3339 time")

    text = raw.decode("utf-8")
    if text and not text.endswith("\n"):
        problems.append("captures.jsonl does not end with a newline")
    lines = [l for l in text.split("\n") if l]
    if len(lines) != manifest["request_count"]:
        problems.append(f"request_count {manifest['request_count']} but {len(lines)} lines")

    prev_at = None
    for i, l in enumerate(lines, 1):
        where = f"line {i}"
        try:
            c = json.loads(l)
        except ValueError:
            problems.append(f"{where}: not JSON")
            continue
        tp = _type_problems(where, c, CAPTURE_REQUIRED, CAPTURE_OPTIONAL)
        if tp:
            problems += tp
            continue
        if dumps_line(c) != l + "\n":
            problems.append(f"{where}: not in canonical form (sorted keys)")
        if c["seq"] != i:
            problems.append(f"{where}: seq is {c['seq']}")
        if c["purpose"] not in PURPOSES:
            problems.append(f"{where}: purpose {c['purpose']!r} not in the closed set")
        bad = [f for f in c["flags"] if f not in FLAGS]
        if bad:
            problems.append(f"{where}: unknown flags {bad}")
        try:
            at = parse_iso(c["requested_at_utc"])
            if prev_at is not None and at < prev_at:
                problems.append(f"{where}: requested_at_utc goes backwards")
            prev_at = at
        except ValueError:
            problems.append(f"{where}: requested_at_utc is not an RFC 3339 time")
        if not c["redaction"] and c["stored_sha256"] != c["raw_sha256"]:
            problems.append(f"{where}: nothing redacted but stored_sha256 != raw_sha256")
        rel = PurePosixPath(c["stored_path"])
        p = _resolve_stored(run_dir, rel, root)
        if p is None:
            problems.append(f"{where}: stored_path {rel} leaves "
                            + ("the store root" if store_root else "the run folder"))
        elif check_stored:
            if not p.is_file():
                problems.append(f"{where}: stored file {rel} is missing")
            else:
                data = p.read_bytes()
                if _sha256(data) != c["stored_sha256"]:
                    problems.append(f"{where}: stored file {rel} does not match stored_sha256")
                if not c["redaction"] and len(data) != c["raw_bytes"]:
                    problems.append(f"{where}: stored file {rel} is not raw_bytes long")

    for j, g in enumerate(manifest["gaps"]):
        if not isinstance(g, dict) or not isinstance(g.get("after_seq"), int):
            problems.append(f"gap {j}: needs an integer after_seq")
        elif not 0 <= g["after_seq"] <= len(lines):
            problems.append(f"gap {j}: after_seq {g['after_seq']} is outside the run")
        elif "kind" in g and g["kind"] not in GAP_KINDS:
            problems.append(f"gap {j}: kind {g['kind']!r} not in {GAP_KINDS}")
    return problems


def derive_host_gaps(captures: list[dict], pace: float, *,
                     expected_interval: Callable[[dict], float] | None = None) -> list[dict]:
    """Recompute host gaps from the log alone: idle = this request's send time minus the previous
    request's send time plus its elapsed_ms. Lets older runs be re-read under the corrected rule.

    The expected interval for a request is, in order: ``expected_interval(capture)`` if given, the
    capture's own ``expected_interval_seconds``, else ``pace``. The log keeps milliseconds, so a
    derived duration can differ from the live one by about 0.1 s after rounding.
    """
    gaps = []
    for prev, cur in zip(captures, captures[1:]):
        done = parse_iso(prev["requested_at_utc"]).timestamp() + prev["elapsed_ms"] / 1000
        idle = parse_iso(cur["requested_at_utc"]).timestamp() - done
        if expected_interval is not None:
            expected = float(expected_interval(cur))
        else:
            expected = float(cur.get("expected_interval_seconds", pace))
        if idle > host_gap_threshold(pace, expected):
            gaps.append({"after_seq": prev["seq"], "kind": "host",
                         "expected_seconds": round(expected, 1), "observed_seconds": round(idle, 1)})
    return gaps
