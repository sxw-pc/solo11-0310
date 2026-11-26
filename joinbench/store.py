"""SQLite command transactions and independent replay from raw inputs."""
from contextlib import contextmanager
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory

from . import contracts, delivery, ingress
from .model import Refused, decode, digest, encode, fields, identifier, reject_unless


ACTIONS = {
    "producer": {"create": ingress.create, "event": ingress.event, "progress": ingress.progress,
                 "rotate": ingress.rotate, "advance": ingress.advance},
    "contract": {"grant": contracts.grant, "install": contracts.install, "evaluate": contracts.evaluate},
    "delivery": {"create": delivery.create, "sync": delivery.sync, "claim": delivery.claim,
                 "accept": delivery.accept, "ack": delivery.ack, "fail": delivery.fail, "redrive": delivery.redrive},
}
INSPECTORS = {"producer": ingress.inspect, "contract": contracts.inspect, "delivery": delivery.inspect}
SCHEMA = Path(__file__).with_name("schema.sql")
SCHEMA_VERSION = 1
APPLICATION_ID = 0x4A4F494E


@contextmanager
def connect(path):
    db = sqlite3.connect(path, isolation_level=None, timeout=10)
    db.row_factory = sqlite3.Row
    try:
        db.execute("PRAGMA foreign_keys=ON")
        initialize(db)
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA synchronous=FULL")
        yield db
    finally:
        db.close()


@contextmanager
def transaction(db, write=False):
    db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
    try:
        yield
        db.execute("COMMIT")
    except BaseException:
        if db.in_transaction:
            db.execute("ROLLBACK")
        raise


def initialize(db):
    version = db.execute("PRAGMA user_version").fetchone()[0]
    if version == 0:
        with transaction(db, write=True):
            version = db.execute("PRAGMA user_version").fetchone()[0]
            if version == 0:
                occupied = db.execute("SELECT 1 FROM sqlite_schema WHERE name NOT GLOB 'sqlite_*' LIMIT 1").fetchone()
                if occupied or db.execute("PRAGMA application_id").fetchone()[0] != 0:
                    raise ValueError("database belongs to another application")
                statement = ""
                for line in SCHEMA.read_text(encoding="utf-8").splitlines(keepends=True):
                    statement += line
                    if sqlite3.complete_statement(statement):
                        db.execute(statement)
                        statement = ""
                if statement.strip():
                    raise ValueError("incomplete SQLite schema statement")
                version = SCHEMA_VERSION
    if version != SCHEMA_VERSION:
        raise ValueError(f"unsupported database schema {version}")
    if db.execute("PRAGMA application_id").fetchone()[0] != APPLICATION_ID:
        raise ValueError("database belongs to another application")


def execute(db, command):
    fields(command, "op", "system", "action", "data")
    op = identifier(command["op"])
    system, action = identifier(command["system"]), identifier(command["action"])
    handler = ACTIONS.get(system, {}).get(action)
    reject_unless(handler is not None, "unknown_command")
    raw = encode(command)
    with transaction(db, write=True):
        prior = db.execute("SELECT seq,raw FROM command_journal WHERE op=?", (op,)).fetchone()
        if prior is not None:
            reject_unless(prior["raw"] == raw, "operation_id_conflict", op)
            result = db.execute("SELECT result FROM command_results WHERE seq=?", (prior["seq"],)).fetchone()
            if result is None:
                raise ValueError(f"missing command result for {op}")
            return {"op": op, "seq": prior["seq"], "replayed": True, **decode(result["result"])}
        seq = db.execute("INSERT INTO command_journal(op,raw) VALUES(?,?)", (op, raw)).lastrowid
        db.execute("SAVEPOINT business")
        try:
            result = handler(db, command["data"], seq)
        except Refused as error:
            db.execute("ROLLBACK TO business")
            result = {"status": "refused", "reason": error.reason, "detail": error.detail}
        db.execute("RELEASE business")
        db.execute("INSERT INTO command_results VALUES(?,?)", (seq, encode(result)))
        return {"op": op, "seq": seq, "replayed": False, **result}


def raw_inputs(db):
    inputs = []
    for expected, item in enumerate(db.execute("SELECT * FROM command_journal ORDER BY seq"), 1):
        command = decode(item["raw"])
        if (not isinstance(command, dict) or expected != item["seq"]
                or command.get("op") != item["op"] or encode(command) != item["raw"]):
            raise ValueError(f"inconsistent raw command journal at sequence {expected}")
        inputs.append(command)
    return inputs


def read_commands(file):
    # Parse the entire file before committing its first operation.
    inputs = []
    with Path(file).open(encoding="utf-8-sig") as stream:
        for lineno, line in enumerate(stream, 1):
            if line.strip():
                try:
                    inputs.append(decode(line))
                except ValueError as error:
                    raise ValueError(f"{file}:{lineno}: {error}") from error
    return inputs


def apply_all(db, inputs):
    return [execute(db, command) for command in inputs]


def snapshot(db):
    """Read every business table, including command outcomes but excluding raw inputs."""
    states = {}
    for item in db.execute("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name"):
        name = item["name"]
        if name == "command_journal" or name.startswith("sqlite_"):
            continue
        # Schema-provided identifiers are quoted before interpolation.
        quoted = '"' + name.replace('"', '""') + '"'
        states[name] = sorted((dict(item) for item in db.execute(f"SELECT * FROM {quoted}")), key=encode)
    return states


def audit(db):
    with transaction(db):
        inputs, expected = raw_inputs(db), snapshot(db)
    with TemporaryDirectory(prefix="joinbench-audit-") as scratch:
        with connect(Path(scratch) / "recomputed.sqlite") as rebuilt:
            apply_all(rebuilt, inputs)
            actual = snapshot(rebuilt)
    differences = sorted(name for name in actual.keys() | expected.keys() if actual.get(name) != expected.get(name))
    return {"verified": not differences, "commands": len(inputs), "differences": differences,
            "state_digest": digest(actual), "tables": {name: len(rows) for name, rows in actual.items()}}


def replay(db, target):
    # Materialize from raw operations before publishing a new file. The exclusive
    # create below also protects an existing target selected by a concurrent caller.
    with transaction(db):
        inputs = raw_inputs(db)
    target = Path(target)
    with TemporaryDirectory(prefix="joinbench-replay-") as scratch:
        with connect(Path(scratch) / "recomputed.sqlite") as rebuilt:
            apply_all(rebuilt, inputs)
            with target.open("xb"):
                pass
            try:
                output = sqlite3.connect(target)
                try:
                    rebuilt.backup(output)
                finally:
                    output.close()
            except BaseException:
                target.unlink()
                raise
            return {"status": "rebuilt", "commands": len(inputs), "state_digest": digest(snapshot(rebuilt))}
