# anchorkey: research/educational reference implementation for a technical paper series.
# Provided as-is under Apache-2.0 (no warranty); a personal learning project, not a commercial product.
"""
run_bench.py: run any `anchorkey` command unchanged, and write run_metrics.json for it.

    pip install -e ".[bench]"
    python benchmarks/run_bench.py [options] -- run --source opensensemap --entities examples/boxes.txt --out OUT

Metrics go to --run-dir (default: <OUT>-bench/<UTC time>, beside the store, never in it).

A pass alternates between fetching and storing, one response at a time, so a stage cannot be a block
around the command. For this process only, the functions in PROBES are wrapped with a timer, and put
back at the end. The package's source is untouched, and a renamed function stops the benchmark before
it starts instead of leaving a stage quietly empty.

WHAT THE STAGES MEAN
  raw_ingest        HttpTransport.fetch: the request, the wait for the source, the polite pause between
                    requests (1.1 s here) and saving the raw response. Its rows_per_sec is the pace we
                    allow ourselves, not how fast this machine is.
  bronze_normalize  parse, redact, write readings, append the change index and late arrivals
  spine_update      identity observations and the identity timeline. Only a box-detail request brings
                    these, so an ordinary hourly pass has none and the stage reads "not_run".
  silver_write      one `anchorkey silver` build or replay, waiting for the store lock included
rows_processed counts readings (identity observations for spine_update) handed to the store,
duplicates included; for silver_write, the rows built.

INVARIANTS (--check-silver, after a `silver` build; null when not checked)
  idempotency_hash_match       the build made again from its manifest gives the same bytes
  overlapping_valid_intervals  pairs of live verdicts on one target with overlapping valid time
  overlapping_system_intervals the same, at any time in the ledger's history up to the build's as_of
  silent_valid_time_gaps       holes between the live verdicts on one target. In a hole a broader
                               verdict, if there is one, takes over without a word: a channel known
                               to be an SDS011 goes back to being what its owner typed, resolved
                               and wrong, so quarantine_count does not show it. Each is printed.
                               It can be meant, so it does not fail the run.
  quarantine_count             silver rows with no verdict (unresolved or missing_key)
The ledger refuses to load with either kind of overlap, so those two are a second opinion and should
be 0. auto_matched_count stays null: nothing here is matched automatically.
 Time outside the stages is the clock check, checkpoints, and sleep between passes.
"""

from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import functools
import hashlib
import json
import sys
import tempfile
from pathlib import Path

try:
    from .monitor import BenchRun, DuckConfig
except ImportError:                                # run as a script
    from monitor import BenchRun, DuckConfig

from anchorkey import cli, labels
from anchorkey.pipeline import load_source, run, silver, store, transport
from anchorkey.rules import load_rules


def _log_stage(path, *_):
    return "spine_update" if Path(path).name == store.TIMELINE else "bronze_normalize"


# (owner, function, stage or a function of its arguments choosing one)
PROBES = [
    (transport.HttpTransport, "fetch", "raw_ingest"),
    (run, "redact", "bronze_normalize"),
    (run, "extract", "bronze_normalize"),
    (store, "range_readings", "bronze_normalize"),
    (run, "write_readings", "bronze_normalize"),
    (run, "append_log", _log_stage),
    (run, "write_identity", "spine_update"),
    (store, "identities", "spine_update"),
    (store, "identity_lines", "spine_update"),
    (store, "confirm", "spine_update"),
    (silver, "build", "silver_write"),
    (silver, "replay", "silver_write"),
]


def _wrap(b: BenchRun, name: str, fn, stage):
    @functools.wraps(fn)
    def timed(*args, **kwargs):
        if b.active is not None:                   # called by another probed function: already timed
            return fn(*args, **kwargs)
        with b.stage(stage(*args) if callable(stage) else stage) as s:
            out = fn(*args, **kwargs)
        if name == "write_readings":               # (root, readings, *, capture)
            s.add_rows(len(args[1]))
            b.stages["raw_ingest"].add_rows(len(args[1]))
        elif name == "write_identity":             # (root, observations)
            s.add_rows(len(args[1]))
        elif name in ("build", "replay"):
            s.add_rows(out["rows_built"])
        return out
    return timed


@contextlib.contextmanager
def probes(b: BenchRun):
    originals = [(owner, name, getattr(owner, name), stage) for owner, name, stage in PROBES]
    try:
        for owner, name, fn, stage in originals:
            setattr(owner, name, _wrap(b, name, fn, stage))
        yield
    finally:
        for owner, name, fn, _ in originals:
            setattr(owner, name, fn)


def readback(b: BenchRun, root: Path) -> tuple[int, int]:
    """Count bronze through DuckDB: (rows, distinct record keys). They must be equal."""
    files = (root / "readings").as_posix().replace("'", "''") + "/**/*.jsonl"
    with b.stage("duckdb_readback") as s:
        rows, keys = b.connect().execute(
            "SELECT count(*), count(DISTINCT record_key) FROM read_json("
            f"'{files}', format = 'newline_delimited', columns = {{record_key: 'VARCHAR'}})").fetchone()
        s.add_rows(rows)
    return rows, keys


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


def check_silver(b: BenchRun, args: argparse.Namespace) -> None:
    """Fill the invariants a silver build can answer for."""
    root = Path(args.out)
    rules = load_rules(args.rules) if args.rules else load_source(args.source)
    manifest = silver.read_builds(root)[-1]
    with b.stage("silver_check"):
        with tempfile.TemporaryDirectory(prefix="replay-", dir=b.run_dir) as d:
            silver.replay(rules, root, args.ledger, manifest, Path(d) / "silver")
            b.invariants["idempotency_hash_match"] = _digest(Path(d) / "silver") == _digest(root / "silver")
        ledger = labels.load(args.ledger)
        live = ledger.view(as_of=manifest["as_of"])
        b.invariants["overlapping_valid_intervals"] = valid_overlaps(live)
        b.invariants["overlapping_system_intervals"] = system_overlaps(ledger.entries[:manifest["ledger"]["seq"]])
        gaps = valid_gaps(live)
        b.invariants["silent_valid_time_gaps"] = len(gaps)
        for target, start, end in gaps:
            print(f"GAP: no verdict on {labels._show(target)} from {start:%Y-%m-%dT%H:%M:%SZ} to "
                  f"{end:%Y-%m-%dT%H:%M:%SZ}; a broader verdict applies there, if any", file=sys.stderr)
        open_rows = 0
        for f in (root / "silver" / "readings").rglob("*.jsonl"):
            with open(f, encoding="utf-8") as lines:
                open_rows += sum(json.loads(l)["resolution"] in ("unresolved", "missing_key") for l in lines)
        b.invariants["quarantine_count"] = open_rows


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    p = argparse.ArgumentParser(prog="run_bench.py", description="run an anchorkey command and write run_metrics.json",
                                usage="%(prog)s [options] -- COMMAND ...")
    p.add_argument("--run-dir", help="where the metrics go (default: <--out>-bench/<UTC time>)")
    p.add_argument("--memory-limit", help="DuckDB memory_limit (default 12GB)")
    p.add_argument("--threads", type=int, help="DuckDB threads (default 8)")
    p.add_argument("--temp-directory", help="DuckDB spill folder, on a fast local disk (default: in the run dir)")
    p.add_argument("--preserve-insertion-order", action=argparse.BooleanOptionalAction, default=None)
    p.add_argument("--readback", action="store_true",
                   help="afterwards count bronze with DuckDB (adds DuckDB's memory to the peak)")
    p.add_argument("--check-silver", action="store_true",
                   help="after a silver build, replay it and fill the invariants (takes about as long as a full build)")
    cut = argv.index("--") if "--" in argv else len(argv)
    args, command = p.parse_args(argv[:cut]), argv[cut + 1:]
    if not command:
        p.error("give the anchorkey command after --")
    known, _ = cli.build_parser().parse_known_args(command)
    out = getattr(known, "out", None)
    if args.run_dir is None and out is None:
        p.error("this command has no --out: give --run-dir")
    if args.readback and out is None:
        p.error("--readback needs a command with --out")
    if args.check_silver and (known.command != "silver" or known.replay is not None):
        p.error("--check-silver needs a silver build")
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    run_dir = Path(args.run_dir) if args.run_dir else Path(f"{Path(out).resolve()}-bench") / stamp
    config = DuckConfig.resolve(memory_limit=args.memory_limit, threads=args.threads,
                                temp_directory=args.temp_directory,
                                preserve_insertion_order=args.preserve_insertion_order)
    with BenchRun(run_dir, store=out, config=config, command=["anchorkey", *command]) as b:
        with probes(b):
            b.exit_code = cli.main(command)
        if args.readback and not b.exit_code:
            rows, keys = readback(b, Path(out))
            if rows != keys:
                print(f"READBACK: {rows} rows but {keys} distinct record keys", file=sys.stderr)
                b.exit_code = 1
        if args.check_silver and not b.exit_code:
            check_silver(b, known)
            if (b.invariants["idempotency_hash_match"] is False or b.invariants["overlapping_valid_intervals"]
                    or b.invariants["overlapping_system_intervals"]):
                print("CHECK FAILED: see invariants", file=sys.stderr)
                b.exit_code = 1
    print(f"metrics -> {b.run_dir / 'run_metrics.json'}", file=sys.stderr)
    return b.exit_code


if __name__ == "__main__":
    raise SystemExit(main())
