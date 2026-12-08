# anchorkey: research/educational reference implementation for a technical paper series.
# Provided as-is under Apache-2.0 (no warranty); a personal learning project, not a commercial product.
"""
cli.py — the `anchorkey` command. Standard library only (argparse).

    anchorkey labels validate LEDGER [LEDGER ...]
    anchorkey labels add LEDGER --source S --action A [--regime R --key K ...] --evidence E

`validate` exits 0 when every ledger is valid and 1 otherwise, so it can gate a CI job or a
pre-commit hook. `add` checks the new verdict against the whole ledger before writing it, then
reads the file back.
"""

from __future__ import annotations

import argparse
import sys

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


_ADD_FIELDS = ("source", "action", "regime", "key", "label", "entity_id", "canonical", "other",
               "valid_from", "valid_to", "retracts", "reason", "evidence", "note")


def _cmd_add(args: argparse.Namespace) -> int:
    record = {f: getattr(args, f) for f in _ADD_FIELDS if getattr(args, f) is not None}
    try:
        entry = labels.append(args.ledger, record, recorded_at=args.recorded_at)
    except (labels.LedgerError, ValueError) as exc:
        print(f"REFUSED: nothing was written to {args.ledger}", file=sys.stderr)
        for line in str(exc).splitlines():
            print(f"  {line}", file=sys.stderr)
        return 1
    ledger = labels.load(args.ledger)
    print(f"added seq {entry.seq} ({entry.action}) to {args.ledger}; sha256 {ledger.sha256()}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="anchorkey", description="anchorkey command-line tools")
    sub = parser.add_subparsers(dest="command", required=True)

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
    a.add_argument("--canonical", help="same_as: the key this one refers to")
    a.add_argument("--other", help="distinct_from: the key this one must never merge with")
    a.add_argument("--valid-from", dest="valid_from", help="UTC, e.g. 2026-01-01T00:00:00Z (omit: unbounded)")
    a.add_argument("--valid-to", dest="valid_to", help="UTC, exclusive (omit: unbounded)")
    a.add_argument("--retracts", type=int, help="retract: the seq to withdraw")
    a.add_argument("--reason", help="retract: why")
    a.add_argument("--evidence", help="where the verdict comes from (e.g. a datasheet URL)")
    a.add_argument("--note")
    a.add_argument("--recorded-at", dest="recorded_at",
                   help="UTC transaction time (default: now from the local clock)")
    a.set_defaults(func=_cmd_add)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
