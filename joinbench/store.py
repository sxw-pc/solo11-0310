"""SQLite command transactions and independent replay from raw inputs."""
from contextlib import contextmanager
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import threading
import time

from . import contracts, delivery, ingress
from .model import Refused, decode, digest, encode, fields, identifier, reject_unless


ACTIONS = {
    "producer": {"create": ingress.create, "event": ingress.event, "progress": ingress.progress,
                 "rotate": ingress.rotate, "advance": ingress.advance},
    # evaluate is routed through evaluate_command's multi-transaction orchestration.
    "contract": {"grant": contracts.grant, "install": contracts.install},
    "delivery": {"create": delivery.create, "sync": delivery.sync, "claim": delivery.claim,
                 "accept": delivery.accept, "ack": delivery.ack, "fail": delivery.fail, "redrive": delivery.redrive},
}
# The CLI builds its parser from this complete action list; evaluate stays a normal command.
ACTION_NAMES = {system: dict(mapping) for system, mapping in ACTIONS.items()}
ACTION_NAMES["contract"]["evaluate"] = contracts.evaluate
INSPECTORS = {"producer": ingress.inspect, "contract": contracts.inspect, "delivery": delivery.inspect}
SCHEMA = Path(__file__).with_name("schema.sql")
SCHEMA_VERSION = 2
APPLICATION_ID = 0x4A4F494E
# Bounded wait for another evaluation holding the same (contract, cargo, dock)
# allocation scope. Only same-group business rights ever wait here; the slow
# read phase holds no write lock, so independent groups and other subsystems
# keep committing. A stuck run is abandoned when its op is retried.
SCOPE_WAIT_SECONDS = 30
POLL_INTERVAL = 0.02

# Connection/thread-scoped replay state. Live threads leave it inactive and observe
# every committed row. An empty-database audit replay activates it and carries an
# op -> publication horizon map, so feed readers reproduce exactly the publications
# committed at each point in the interleaved original run. Being thread-local, a
# replay never changes what a concurrent live connection on another thread observes.
_REPLAY = threading.local()


def _replay_state():
    if not hasattr(_REPLAY, "active"):
        _REPLAY.active = False
        _REPLAY.horizon = None
        _REPLAY.horizons = {}
    return _REPLAY


def replay_horizon():
    return _replay_state().horizon


def replay_active():
    return _replay_state().active


@contextmanager
def replay_session(horizons=None):
    state = _replay_state()
    previous = (state.active, state.horizon, dict(state.horizons))
    state.active = True
    if horizons is not None:
        state.horizons = dict(horizons)
    try:
        yield
    finally:
        state.active, state.horizon, state.horizons = previous


@contextmanager
def replay_bounded(horizon):
    state = _replay_state()
    previous = state.horizon
    state.horizon = horizon
    try:
        yield
    finally:
        state.horizon = previous


# Test seam: invoked right after an evaluation run is journaled and its run row is
# inserted, while no read snapshot is open yet. Tests use it to learn the run seq.
def RUN_REGISTERED(seq, contract):
    return None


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


def publication_horizon(db):
    """Highest command sequence whose publications are currently committed."""
    row = db.execute("SELECT MAX(published_seq) AS horizon FROM publications").fetchone()
    return row["horizon"]


def execute(db, command):
    fields(command, "op", "system", "action", "data")
    op = identifier(command["op"])
    system, action = identifier(command["system"]), identifier(command["action"])
    if (system, action) == ("contract", "evaluate"):
        return evaluate_command(db, op, command["data"])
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
        seq = db.execute("INSERT INTO command_journal(op,raw,read_horizon) VALUES(?,?,?)",
                         (op, raw, publication_horizon(db))).lastrowid
        db.execute("SAVEPOINT business")
        try:
            result = handler(db, command["data"], seq)
        except Refused as error:
            db.execute("ROLLBACK TO business")
            result = {"status": "refused", "reason": error.reason, "detail": error.detail}
        db.execute("RELEASE business")
        db.execute("INSERT INTO command_results VALUES(?,?)", (seq, encode(result)))
        return {"op": op, "seq": seq, "replayed": False, **result}


def evaluate_command(db, op, data):
    """Multi-transaction evaluation that never holds the write lock during reads.

    The command is registered in the journal *before* the read-only investigation
    opens its snapshot. Its sequence therefore fixes which committed evidence the
    snapshot can see, and an empty-database replay reproduces the same snapshot
    deterministically. Slow scanning and selection run in a deferred read
    transaction while other connections keep writing.
    """
    raw = encode({"op": op, "system": "contract", "action": "evaluate", "data": data})
    # Fast path for retries and replays: no write needed when the op is finished.
    with transaction(db):
        prior = db.execute("SELECT seq,raw FROM command_journal WHERE op=?", (op,)).fetchone()
    if prior is not None:
        reject_unless(prior["raw"] == raw, "operation_id_conflict", op)
        with transaction(db):
            result = db.execute("SELECT result FROM command_results WHERE seq=?", (prior["seq"],)).fetchone()
        if result is not None:
            return {"op": op, "seq": prior["seq"], "replayed": True, **decode(result["result"])}
        with transaction(db):
            stale = db.execute("SELECT seq FROM evaluation_runs WHERE seq=?", (prior["seq"],)).fetchone()
        # A registered run without a result is a crashed or abandoned attempt
        # at this same op: reclaim its sequence and finish the work now.
        if stale is None:
            raise ValueError(f"missing command result for {op}")
        seq = prior["seq"]
        with transaction(db, write=True):
            contracts.abandon(db, seq)
        return _finish_evaluation(db, op, raw, data, seq, resumed=True)
    return _finish_evaluation(db, op, raw, data, None, resumed=False)


def _finish_evaluation(db, op, raw, data, seq, resumed):
    # Phase 1 (new run only): register the command and open the run record. The
    # sequence allocated here is the read horizon anchor for the whole evaluation.
    if seq is None:
        with transaction(db, write=True):
            seq = db.execute("INSERT INTO command_journal(op,raw,read_horizon) VALUES(?,?,?)",
                             (op, raw, publication_horizon(db))).lastrowid
            db.execute("INSERT INTO evaluation_runs(seq,contract,actor,lane,state) VALUES(?,?,?,?,'gathering')",
                       (seq, data["contract"], data["actor"], ""))
        RUN_REGISTERED(seq, data["contract"])
    # Phase 2: read-only validation and allocation-group discovery.
    try:
        with transaction(db):
            auth, contract, groups = contracts.discover_evaluate(db, data["contract"], data["actor"])
    except Refused as error:
        return _refuse_evaluation(db, op, seq, error)
    # Phase 3: claim only the same-contract allocation groups this run touches.
    # The wait is a recognizable same-group business-right conflict, never a
    # database-wide lock, and is bounded by SCOPE_WAIT_SECONDS.
    wanted = set(groups)
    deadline = time.monotonic() + SCOPE_WAIT_SECONDS
    while True:
        try:
            with transaction(db, write=True):
                if not resumed:
                    db.execute("UPDATE evaluation_runs SET contract=?,actor=?,lane=? WHERE seq=?",
                               (contract, data["actor"], auth["lane"], seq))
                held = {(item["cargo"], item["dock"]): item["owner_seq"] for item in db.execute(
                    "SELECT cargo,dock,owner_seq FROM evaluation_scopes WHERE contract=?", (contract,))}
                blockers = {owner for group, owner in held.items()
                            if group in wanted and owner != seq}
                if blockers:
                    raise sqlite3.OperationalError("evaluation_scope_busy")
                db.executemany(
                    "INSERT INTO evaluation_scopes VALUES(?,?,?,?)",
                    [(contract, cargo, dock, seq) for cargo, dock in groups])
                db.execute("UPDATE evaluation_runs SET state='claimed' WHERE seq=?", (seq,))
            break
        except sqlite3.OperationalError as error:
            if str(error) != "evaluation_scope_busy":
                raise
            reject_unless(time.monotonic() < deadline, "evaluation_scope_busy",
                          f"op {op} waiting on same-group evaluation")
            time.sleep(POLL_INTERVAL)
    # Phase 4: the slow part. A single deferred read transaction gives one WAL
    # snapshot; other connections commit ingress and delivery work concurrently.
    try:
        with transaction(db):
            plan = contracts.investigate(db, auth, contract, seq)
    except BaseException:
        with transaction(db, write=True):
            contracts.abandon(db, seq)
        raise
    # Phase 5: publish the frozen plan in a short write transaction. The source
    # tail is never re-read; only rows committed before the snapshot are used.
    try:
        with transaction(db, write=True):
            owners = db.execute(
                "SELECT COUNT(*) AS n FROM evaluation_scopes WHERE owner_seq=?", (seq,)).fetchone()["n"]
            reject_unless(owners == len(groups), "evaluation_scope_lost")
            result = contracts.commit_plan(db, plan, seq)
            db.execute("INSERT INTO command_results VALUES(?,?)", (seq, encode(result)))
    except Refused as error:
        with transaction(db, write=True):
            contracts.abandon(db, seq)
        return _refuse_evaluation(db, op, seq, error)
    except BaseException:
        # The publish transaction itself rolled back; release the held scopes in
        # a separate transaction so a crashed run never blocks its group forever.
        if db.in_transaction:
            db.execute("ROLLBACK")
        with transaction(db, write=True):
            contracts.abandon(db, seq)
        raise
    return {"op": op, "seq": seq, "replayed": False, **result}


def _refuse_evaluation(db, op, seq, error):
    result = {"status": "refused", "reason": error.reason, "detail": error.detail}
    with transaction(db, write=True):
        contracts.abandon(db, seq)
        db.execute("INSERT OR REPLACE INTO command_results VALUES(?,?)", (seq, encode(result)))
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
    # In replay mode each command re-runs under the publication horizon captured when
    # it originally ran, so feed readers see exactly the publications committed at that
    # moment even when multi-phase evaluations had registered but not yet published.
    if replay_active():
        state = _replay_state()
        results = []
        for command in inputs:
            # The horizon travels with the raw journal row; read it from the source
            # snapshot captured for this replay before the command recreates its row.
            horizon = state.horizons.get(command["op"])
            with replay_bounded(horizon):
                results.append(execute(db, command))
        return results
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


def replay_horizons(db):
    return {row["op"]: row["read_horizon"] for row in db.execute("SELECT op,read_horizon FROM command_journal")}


def audit(db):
    with transaction(db):
        inputs, expected = raw_inputs(db), snapshot(db)
    horizons = replay_horizons(db)
    with TemporaryDirectory(prefix="joinbench-audit-") as scratch:
        with connect(Path(scratch) / "recomputed.sqlite") as rebuilt:
            with replay_session(horizons):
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
    horizons = replay_horizons(db)
    target = Path(target)
    with TemporaryDirectory(prefix="joinbench-replay-") as scratch:
        with connect(Path(scratch) / "recomputed.sqlite") as rebuilt:
            with replay_session(horizons):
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
