"""CLI for independently operating ingress, contracts and delivery."""
import argparse
import json
from pathlib import Path
import sqlite3
import sys

from . import evidence
from .model import Refused, decode, encode
from .store import ACTION_NAMES, INSPECTORS, apply_all, audit, connect, execute, raw_inputs, read_commands, replay, transaction


FIXTURES = Path(__file__).with_name("fixtures")
TIMELINES = {("producer", "history"): evidence.producer_history, ("contract", "feed"): evidence.contract_feed}


def parser():
    options = argparse.ArgumentParser(prog="joinbench", description="Cold-dock event-time arbitration")
    options.add_argument("--db", required=True, help="SQLite state file")
    commands = options.add_subparsers(dest="command", required=True)
    for system, handlers in ACTION_NAMES.items():
        group = commands.add_parser(system)
        actions = group.add_subparsers(dest="action", required=True)
        inspect = actions.add_parser("show")
        inspect.add_argument("name")
        for context, name in TIMELINES:
            if context == system:
                timeline = actions.add_parser(name, help="page through durable evidence")
                timeline.add_argument("name")
                timeline.add_argument("--after", type=int, default=0)
                timeline.add_argument("--limit", type=int, default=100)
        if system == "delivery":
            trace = actions.add_parser("trace", help="show an intent, attempts and sink receipt")
            trace.add_argument("name")
            trace.add_argument("publication", type=int)
        for name in handlers:
            command = actions.add_parser(name)
            command.add_argument("--op", required=True, help="stable operation ID for retries")
            payload = command.add_mutually_exclusive_group(required=True)
            payload.add_argument("--json", help="JSON object containing command data")
            payload.add_argument("--file", type=Path, help="UTF-8 JSON file containing command data")
    batch = commands.add_parser("apply", help="apply commands from a raw JSONL recording")
    batch.add_argument("file", type=Path)
    demo = commands.add_parser("demo", help="load the packaged cold-dock scenario")
    demo.add_argument("--fixture", default="cold-dock", choices=[p.stem for p in sorted(FIXTURES.glob("*.jsonl"))])
    commands.add_parser("export", help="print the raw command journal as JSONL")
    commands.add_parser("audit", help="replay independently and compare materialized tables")
    rebuild = commands.add_parser("replay", help="rebuild into a new SQLite file")
    rebuild.add_argument("--target", type=Path, required=True)
    return options


def process(db, args):
    system = args.command
    if system in ACTION_NAMES:
        if args.action == "show":
            with transaction(db):
                return INSPECTORS[system](db, args.name)
        if (system, args.action) in TIMELINES:
            with transaction(db):
                return TIMELINES[(system, args.action)](db, args.name, args.after, args.limit)
        if args.action == "trace":
            with transaction(db):
                return evidence.delivery_trace(db, args.name, args.publication)
        data = decode(args.file.read_text(encoding="utf-8-sig") if args.file else args.json)
        result = execute(db, {"op": args.op, "system": system, "action": args.action, "data": data})
        return result
    if system == "apply":
        return apply_all(db, read_commands(args.file))
    if system == "demo":
        return apply_all(db, read_commands(FIXTURES / f"{args.fixture}.jsonl"))
    if system == "audit":
        return audit(db)
    if system == "replay":
        return replay(db, args.target)
    with transaction(db):
        inputs = raw_inputs(db)
    for command in inputs:
        print(encode(command))
    return None


def main(argv=None):
    args = parser().parse_args(argv)
    try:
        with connect(args.db) as db:
            result = process(db, args)
    except (Refused, OSError, ValueError, sqlite3.Error) as error:
        reason = error.reason if isinstance(error, Refused) else type(error).__name__
        print(json.dumps({"status": "error", "reason": reason, "detail": str(error)}, ensure_ascii=True), file=sys.stderr)
        return 2
    if result is not None:
        print(json.dumps(result, ensure_ascii=True, indent=2, sort_keys=True))
    if isinstance(result, dict) and (result.get("verified") is False or result.get("status") == "refused"):
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
