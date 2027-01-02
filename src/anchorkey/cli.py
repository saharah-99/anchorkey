# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
cli.py — the `anchorkey` command. Standard library only (argparse).

    anchorkey demo [--out DIR]
    anchorkey labels validate LEDGER [LEDGER ...]
    anchorkey labels warnings LEDGER [--as-of TS]
    anchorkey labels record DECISIONS.json --ledger LEDGER --source S [--recorded-at TS] [--dry-run]
    anchorkey labels add LEDGER --source S --action A [--regime R --key K ...] --evidence E
    anchorkey run --source opensensemap --entities BOXES.txt --out DIR [--passes N]
    anchorkey repair --source opensensemap --out DIR (--run RUN_ID | --rebuild)
    anchorkey queue --source opensensemap --out DIR [--ledger LEDGER] [--as-of TS] [--write FILE] [--html FILE]
    anchorkey silver --source opensensemap --out DIR --ledger LEDGER [--full | --replay N --to DIR]

`validate` exits 0 when every ledger is valid and 1 otherwise, so it can gate a CI job or a
pre-commit hook. `warnings` lists allowed divergences worth a look and always exits 0 for a valid
ledger: they are never errors. `add` checks the new verdict against the whole ledger before writing it, then
reads the file back.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

from . import labels


def _cmd_validate(args: argparse.Namespace) -> int:
    status = 0
    for path in args.ledgers:
        problems = labels.validate(path)
        if problems:
            status = 1
            print(f"INVALID {path}: {len(problems)} problem(s)")
            for p in problems:
                print(f"  {p}")
            continue
        ledger = labels.load(path)
        live = len(ledger.view(as_of=ledger.entries[-1].recorded_at)) if len(ledger) else 0
        print(f"OK {path}: {len(ledger)} entries ({live} live), sha256 {ledger.sha256()}")
    return status


_ADD_FIELDS = ("source", "action", "regime", "key", "label", "entity_id", "sensor_id", "canonical",
               "other", "valid_from", "valid_to", "retracts", "reason", "evidence", "evidence_grade",
               "decided_by", "note")


def _cmd_warnings(args: argparse.Namespace) -> int:
    try:
        found = labels.warnings(args.ledger, as_of=args.as_of)
    except (labels.LedgerError, OSError, ValueError) as exc:
        print(f"INVALID {args.ledger}: {exc}", file=sys.stderr)
        return 1
    print(f"{len(found)} warning(s) in {args.ledger}")
    for w in found:
        print(f"  {w}")
    return 0


def _cmd_record(args: argparse.Namespace) -> int:
    """Record the queue page's decisions: each item whole or not at all; rules edits printed, never written."""
    import datetime as dt
    from .pipeline import load_source
    from .pipeline.decisions import record
    from .rules import load_rules

    rules = load_rules(args.rules) if args.rules else load_source(args.source)
    when = args.recorded_at
    if when is None:
        # recorded_at must come from a checked clock (workspace rule): ask the source's server.
        from .pipeline.transport import check_clock
        clock = check_clock(rules.base_url + "/", "anchorkey (labels record)")
        offset = clock.pop("_offset")
        if offset is None:
            print(f"REFUSED: the clock could not be checked ({clock['verdict']}); pass --recorded-at "
                  "with a UTC time you trust", file=sys.stderr)
            return 2
        now = dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=offset)
        when = now.replace(microsecond=0)
        print(f"clock {clock['verdict']} (server minus local {clock['offset_seconds']} s); "
              f"recorded_at {when.strftime('%Y-%m-%dT%H:%M:%SZ')}")
    try:
        result = record(args.decisions, args.ledger, rules, recorded_at=when, dry_run=args.dry_run)
    except (ValueError, OSError, labels.LedgerError) as exc:
        print(f"REFUSED: {exc}", file=sys.stderr)
        return 1
    tag = "would record" if args.dry_run else "recorded"
    for r in result["recorded"]:
        print(f"{tag} {r['kind']} {'/'.join(r['keys'])}: seq {r['seqs'][0]}-{r['seqs'][-1]} "
              f"({len(r['batches'])} batch{'es' if len(r['batches']) > 1 else ''})")
    for r in result["refused"]:
        print(f"REFUSED {r['kind']} {'/'.join(r['keys'])}: nothing written for it", file=sys.stderr)
        for p in r["problems"]:
            print(f"  {p}", file=sys.stderr)
    for d in result["deferred"]:
        print(f"deferred {d['kind']} {'/'.join(d['keys'] or [])}: {d['reason']}")
    for e in result["rules_edits"]:
        print(f"RULES EDIT (apply by hand, then rebuild silver in full): {e}")
    print(f"{len(result['recorded'])} item(s) {tag}, {len(result['refused'])} refused, "
          f"{len(result['deferred'])} deferred, {len(result['rules_edits'])} rules edit(s)")
    return 1 if result["refused"] else 0


def _cmd_add(args: argparse.Namespace) -> int:
    record = {f: getattr(args, f) for f in _ADD_FIELDS if getattr(args, f) is not None}
    try:
        if args.action == "retract" and args.retracts and not args.whole_batch and Path(args.ledger).exists():
            also = [e for e in labels.withdrawn_by(args.ledger, args.retracts) if e.seq != args.retracts]
            if also:
                print(f"REFUSED: nothing was written to {args.ledger}\n  seq {args.retracts} was recorded in one "
                      f"batch with {len(also)} other live line(s); retracting it withdraws them too:", file=sys.stderr)
                for e in also:
                    where = " ".join(x for x in (e.entity_id and f"box {e.entity_id}", e.sensor_id and
                                                 f"channel {e.sensor_id}", e.label and f"title {e.label!r}") if x)
                    print(f"    seq {e.seq}: {e.action} {e.key} {where or '(every record)'}", file=sys.stderr)
                print("  To withdraw them all, add --whole-batch, then record again the ones that still hold.",
                      file=sys.stderr)
                return 1
        entry = labels.append(args.ledger, record, recorded_at=args.recorded_at)
    except (labels.LedgerError, ValueError) as exc:
        print(f"REFUSED: nothing was written to {args.ledger}", file=sys.stderr)
        for line in str(exc).splitlines():
            print(f"  {line}", file=sys.stderr)
        return 1
    ledger = labels.load(args.ledger)
    print(f"added seq {entry.seq} ({entry.action}) to {args.ledger}; sha256 {ledger.sha256()}")
    return 0


def _cmd_run(args: argparse.Namespace) -> int:
    """Poll the listed boxes on the rules' cadence, storing readings in OUT (see pipeline.run).
    Runs on your machine, for your own use; it is not a service."""
    from .pipeline import load_source
    from .pipeline.run import run_pass
    from .pipeline.transport import ClockUnresolved, HttpTransport
    from .rules import load_rules

    rules = load_rules(args.rules) if args.rules else load_source(args.source)
    entities = [l.strip() for l in Path(args.entities).read_text(encoding="utf-8").splitlines()
                if l.strip() and not l.lstrip().startswith("#")]
    if not entities:
        print("no entities listed", file=sys.stderr)
        return 1
    out = Path(args.out)
    for n in range(args.passes):
        t = HttpTransport(rules, out / "captures")
        start = time.monotonic()                     # immune to clock changes while sleeping
        try:
            report = run_pass(rules, entities, out, t.fetch, t.now, capture=t.last_capture,
                              run_id=t.run_id)
        except ClockUnresolved as exc:
            t.close()
            print(f"REFUSED: {exc}", file=sys.stderr)
            return 2
        run_dir = t.close()
        print(json.dumps({"pass": n + 1, "capture_run": run_dir.name, **report.__dict__}, sort_keys=True))
        if n + 1 < args.passes:
            time.sleep(max(0.0, rules.cadence.interval_seconds - (time.monotonic() - start)))
    return 0


def _cmd_repair(args: argparse.Namespace) -> int:
    """Append what a crashed pass should have logged (--run), or regenerate both logs from bronze
    and the captures (--rebuild, keeping the replaced files). Holds the store lock."""
    from .pipeline import load_source
    from .pipeline import store
    from .rules import load_rules

    rules = load_rules(args.rules) if args.rules else load_source(args.source)
    out = Path(args.out)
    try:
        with store.StoreLock(out, timeout=args.wait):
            result = store.rebuild(rules, out) if args.rebuild else store.repair_run(rules, out, args.run)
    except (store.StoreBusy, FileNotFoundError) as exc:
        print(f"REFUSED: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0


def _cmd_silver(args: argparse.Namespace) -> int:
    """Resolve bronze to anchors (pipeline.silver): only what changed, or all of it with --full, or
    a past build again with --replay."""
    import datetime as dt
    from .pipeline import check, load_source, silver
    from .pipeline.store import StoreBusy
    from .rules import load_rules

    rules = load_rules(args.rules) if args.rules else load_source(args.source)
    if (args.replay is None) != (args.to is None):
        print("REFUSED: --replay and --to go together", file=sys.stderr)
        return 1
    if args.check_silver and args.replay is not None:
        print("REFUSED: --check-silver checks a build; --replay already makes one again", file=sys.stderr)
        return 1
    if not Path(args.ledger).is_file():              # a mistyped path must not mean "nothing is decided"
        print(f"REFUSED: no ledger at {args.ledger}", file=sys.stderr)
        return 1
    if not (Path(args.out) / "changes.jsonl").is_file():
        print(f"REFUSED: {args.out} is not a store (no changes.jsonl)", file=sys.stderr)
        return 1
    try:
        if args.replay is not None:
            past = [m for m in silver.read_builds(args.out) if m["build"] == args.replay]
            if not past:
                print(f"REFUSED: no build {args.replay} in silver/builds.jsonl", file=sys.stderr)
                return 1
            result = silver.replay(rules, args.out, args.ledger, past[-1], args.to, lock_timeout=args.wait)
        else:
            from .pipeline.transport import check_clock
            clock = check_clock(rules.base_url + "/", "anchorkey (silver)")
            offset = clock.pop("_offset")
            if offset is None:
                print(f"REFUSED: the clock could not be checked ({clock['verdict']})", file=sys.stderr)
                return 2
            now = dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=offset)
            result = silver.build(rules, args.out, args.ledger, now=now, full=args.full, lock_timeout=args.wait)
        used = result.get("ledger", {}).get("seq")
        gaps, bad = [], []
        if args.check_silver:
            found, gaps = check.check(rules, args.out, args.ledger, lock_timeout=args.wait)
            bad = check.failed(found)
            result = {**result, "invariants": found}           # printed, never stored
    except (silver.SilverRefused, StoreBusy, labels.LedgerError, OSError) as exc:
        print(f"REFUSED: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True))
    # A build sees only what was recorded before it started (silver.build), so say what it left out.
    late = labels.load(args.ledger).entries[used:] if args.replay is None else ()
    if late:
        again = late[-1].recorded_at + dt.timedelta(seconds=1)
        print(f"NOTE: {len(late)} ledger line(s) not used: recorded after {result['as_of']}, the latest time this "
              f"build could see. Build again at or after {again:%Y-%m-%dT%H:%M:%SZ} to use them.", file=sys.stderr)
    if args.check_silver:
        for name, value in result["invariants"].items():
            print(f"  {name:<30}{json.dumps(value)}", file=sys.stderr)
        for gap in gaps:
            print(check.describe_gap(gap), file=sys.stderr)
        print(f"CHECK FAILED: {', '.join(bad)}" if bad else "CHECK PASSED", file=sys.stderr)
    return 1 if bad else 0


def _cmd_export(args: argparse.Namespace) -> int:
    """Silver as one Parquet file (pipeline.export)."""
    from .pipeline.export import ExportRefused, export
    from .pipeline.store import StoreBusy

    if not (Path(args.out) / "changes.jsonl").is_file():
        print(f"REFUSED: {args.out} is not a store (no changes.jsonl)", file=sys.stderr)
        return 1
    try:
        print(json.dumps(export(args.out, args.to, lock_timeout=args.wait), sort_keys=True))
    except (ExportRefused, StoreBusy, OSError) as exc:
        print(f"REFUSED: {exc}", file=sys.stderr)
        return 1
    return 0


def _cmd_demo(args: argparse.Namespace) -> int:
    """The whole loop on a bundled sample, offline (pipeline.demo)."""
    from .pipeline.demo import DemoRefused, run

    try:
        result = run(args.out)
    except (DemoRefused, OSError) as exc:
        print(f"REFUSED: {exc}", file=sys.stderr)
        return 1
    return 1 if result["failed"] else 0


def _cmd_queue(args: argparse.Namespace) -> int:
    """The review queue for a local store: one item per identity question (pipeline.queue)."""
    from .pipeline import load_source
    from .pipeline.queue import build_queue
    from .rules import load_rules

    rules = load_rules(args.rules) if args.rules else load_source(args.source)
    try:
        doc = build_queue(rules, args.out, ledger=args.ledger, as_of=args.as_of, proposals=args.proposals)
    except (labels.LedgerError, OSError, ValueError) as exc:
        print(f"REFUSED: {exc}", file=sys.stderr)
        return 1
    text = json.dumps(doc, indent=1, ensure_ascii=False, default=str) + "\n"
    if args.html:
        from .pipeline.queue_html import render
        Path(args.html).write_text(render(doc), encoding="utf-8")
        print(f"{len(doc['items'])} item(s) -> {args.html} (open it in a browser; it downloads decisions.json)")
        if doc["unmatched_proposals"]:
            print(f"WARNING: {len(doc['unmatched_proposals'])} proposal(s) match no item", file=sys.stderr)
    if args.write:
        Path(args.write).write_text(text, encoding="utf-8")
        print(f"{len(doc['items'])} item(s), {len(doc['missing_key'])} missing-key channel(s) -> {args.write}")
    elif not args.html:
        sys.stdout.write(json.dumps(doc, indent=1, ensure_ascii=True, default=str) + "\n")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="anchorkey", description="anchorkey command-line tools")
    sub = parser.add_subparsers(dest="command", required=True)

    dm = sub.add_parser("demo", help="see the whole loop on a small bundled sample (offline, a few seconds)")
    dm.add_argument("--out", default="anchorkey-demo", help="a new or empty folder (default: anchorkey-demo)")
    dm.set_defaults(func=_cmd_demo)

    lab = sub.add_parser("labels", help="the effective-dated label ledger")
    lab_sub = lab.add_subparsers(dest="labels_command", required=True)

    v = lab_sub.add_parser("validate", help="check one or more ledger files")
    v.add_argument("ledgers", nargs="+", metavar="LEDGER")
    v.set_defaults(func=_cmd_validate)

    a = lab_sub.add_parser("add", help="append one verdict to a ledger (created if missing)")
    a.add_argument("ledger", metavar="LEDGER")
    a.add_argument("--source", required=True, help="the data source this ledger is for")
    a.add_argument("--action", required=True, choices=labels.ACTIONS)
    a.add_argument("--regime", choices=labels.REGIMES)
    a.add_argument("--key", help="the key the verdict is about")
    a.add_argument("--label", help="narrow the verdict to records with this label")
    a.add_argument("--entity-id", dest="entity_id", help="narrow the verdict to one entity (device)")
    a.add_argument("--sensor-id", dest="sensor_id",
                   help="narrow the verdict to one channel of that entity (needs --entity-id; not with --label)")
    a.add_argument("--canonical", help="same_as: the key this one refers to")
    a.add_argument("--other", help="distinct_from: the key this one must never merge with")
    a.add_argument("--valid-from", dest="valid_from", help="UTC, e.g. 2026-01-01T00:00:00Z (omit: unbounded)")
    a.add_argument("--valid-to", dest="valid_to", help="UTC, exclusive (omit: unbounded)")
    a.add_argument("--retracts", type=int, help="retract: the seq to withdraw")
    a.add_argument("--reason", help="retract: why")
    a.add_argument("--whole-batch", action="store_true",
                   help="retract: go ahead although other lines recorded in the same batch are withdrawn too")
    a.add_argument("--evidence", help="where the verdict comes from (e.g. a datasheet URL)")
    a.add_argument("--evidence-grade", dest="evidence_grade", choices=labels.EVIDENCE_GRADES,
                   help="High: the manufacturer settles it; Medium: partly; Low: secondary sources only")
    a.add_argument("--decided-by", dest="decided_by", help="who made the decision (optional; as public as the ledger)")
    a.add_argument("--note")
    a.add_argument("--recorded-at", dest="recorded_at",
                   help="UTC transaction time (default: now from the local clock)")
    a.set_defaults(func=_cmd_add)

    rc = lab_sub.add_parser("record", help="record the review page's decisions.json: each item whole or not at all")
    rc.add_argument("decisions", metavar="DECISIONS", help="the decisions.json the queue page downloaded")
    rc.add_argument("--ledger", required=True, help="the ledger file (created if missing)")
    rsrc = rc.add_mutually_exclusive_group(required=True)
    rsrc.add_argument("--source", help="a bundled rules file, e.g. opensensemap")
    rsrc.add_argument("--rules", help="path to a rules file")
    rc.add_argument("--recorded-at", dest="recorded_at",
                    help="UTC transaction time (default: now, from a clock checked against the source)")
    rc.add_argument("--dry-run", action="store_true", help="check everything; write nothing")
    rc.set_defaults(func=_cmd_record)

    w = lab_sub.add_parser("warnings", help="allowed divergences worth a look (never errors)")
    w.add_argument("ledger", metavar="LEDGER")
    w.add_argument("--as-of", dest="as_of", help="UTC transaction time (default: the whole ledger)")
    w.set_defaults(func=_cmd_warnings)

    r = sub.add_parser("run", help="poll boxes on the rules' cadence into a local store")
    src = r.add_mutually_exclusive_group(required=True)
    src.add_argument("--source", help="a bundled rules file, e.g. opensensemap")
    src.add_argument("--rules", help="path to a rules file")
    r.add_argument("--entities", required=True, help="text file: one box id per line (# comments)")
    r.add_argument("--out", required=True, help="folder for readings, state and captures")
    r.add_argument("--passes", type=int, default=1, help="passes to run, one per interval (default 1)")
    r.set_defaults(func=_cmd_run)

    rp = sub.add_parser("repair", help="repair the logs beside a local store after a crash")
    src = rp.add_mutually_exclusive_group(required=True)
    src.add_argument("--source", help="a bundled rules file, e.g. opensensemap")
    src.add_argument("--rules", help="path to a rules file")
    rp.add_argument("--out", required=True, help="the store folder (as given to run)")
    what = rp.add_mutually_exclusive_group(required=True)
    what.add_argument("--run", help="the crashed run id (named in state/pulling)")
    what.add_argument("--rebuild", action="store_true",
                      help="regenerate both logs from bronze and every capture (old files kept)")
    rp.add_argument("--wait", type=float, default=600.0, help="seconds to wait for the store lock")
    rp.set_defaults(func=_cmd_repair)

    qu = sub.add_parser("queue", help="the review queue for a local store")
    src = qu.add_mutually_exclusive_group(required=True)
    src.add_argument("--source", help="a bundled rules file, e.g. opensensemap")
    src.add_argument("--rules", help="path to a rules file")
    qu.add_argument("--out", required=True, help="the store folder (as given to run)")
    qu.add_argument("--ledger", help="the label ledger (omit: every key is undecided)")
    qu.add_argument("--as-of", dest="as_of", help="UTC transaction time (default: the ledger's last line)")
    qu.add_argument("--write", help="write the queue to this JSON file instead of standard output")
    qu.add_argument("--html", help="write the queue as a page to read and decide on (no server needed)")
    qu.add_argument("--proposals", help="step 4's proposals (anchorkey-proposals/1) to pre-fill the items")
    qu.set_defaults(func=_cmd_queue)

    sv = sub.add_parser("silver", help="resolve a local store's readings to anchors")
    src = sv.add_mutually_exclusive_group(required=True)
    src.add_argument("--source", help="a bundled rules file, e.g. opensensemap")
    src.add_argument("--rules", help="path to a rules file")
    sv.add_argument("--out", required=True, help="the store folder (as given to run)")
    sv.add_argument("--ledger", required=True, help="the label ledger")
    how = sv.add_mutually_exclusive_group()
    how.add_argument("--full", action="store_true", help="rebuild every partition")
    how.add_argument("--replay", type=int, metavar="N", help="make build N again (its number in silver/builds.jsonl)")
    sv.add_argument("--check-silver", action="store_true",
                    help="after the build, make it a second time and compare, and check the ledger's times "
                         "(takes about as long as a full build; exits 1 if a check fails)")
    sv.add_argument("--to", help="with --replay: an empty folder outside the store")
    sv.add_argument("--wait", type=float, default=600.0, help="seconds to wait for the store lock")
    sv.set_defaults(func=_cmd_silver)

    ex = sub.add_parser("export", help="write silver to one Parquet file (needs the duckdb extra)")
    ex.add_argument("--out", required=True, help="the store folder (as given to run)")
    ex.add_argument("--to", required=True, help="the Parquet file to write (replaced if it exists)")
    ex.add_argument("--wait", type=float, default=600.0, help="seconds to wait for the store lock")
    ex.set_defaults(func=_cmd_export)
    return parser


def main(argv: list[str] | None = None) -> int:
    # Units and titles are not ASCII (μg/m³, Lautstärke). A console whose code page cannot show a
    # character (Windows cp1252) must not stop the command halfway: escape what it cannot print.
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(errors="backslashreplace")
        except (AttributeError, ValueError):
            pass
    args = build_parser().parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
