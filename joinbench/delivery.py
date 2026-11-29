"""Independent route cursors, leased correction delivery and transactional sink receipts."""
from . import contracts
from .model import choice, decode, fields, identifier, number, reject_unless, row


def route(db, name):
    return row(db, "SELECT * FROM routes WHERE route=?", (identifier(name),), "unknown_route")


def create(db, data, seq):
    fields(data, "route", "contract", "actor", "mode", "lease_ticks", "retry_ticks", "max_attempts")
    name = identifier(data["route"])
    auth = contracts.opened(db, data["contract"])
    contracts.verify_owner(auth, data["actor"])
    mode = choice(data["mode"], "live", "final")
    reject_unless(mode == "final" or auth["purpose"] == "dock_hint", "provisional_delivery_forbidden")
    reject_unless(db.execute("SELECT 1 FROM routes WHERE route=?", (name,)).fetchone() is None,
                  "route_already_exists")
    lease = number(data["lease_ticks"], 1, 3600)
    retry = number(data["retry_ticks"], 1, 3600)
    attempts = number(data["max_attempts"], 1, 10)
    db.execute("INSERT INTO routes(route,contract,owner,mode,lease_ticks,retry_ticks,max_attempts) VALUES(?,?,?,?,?,?,?)",
               (name, auth["contract"], auth["owner"], mode, lease, retry, attempts))
    return {"status": "route_opened", "route": name, "mode": mode}


def sync(db, data, seq):
    fields(data, "route", "limit")
    current = route(db, data["route"])
    limit = number(data["limit"], 1, 1000)
    # During an empty-database replay, bound the feed to publications committed by the
    # sequence of this sync command, matching what the original interleaved run saw.
    from . import store
    horizon = store.replay_horizon() if store.replay_active() else None
    if horizon is None:
        items = db.execute("""
            SELECT * FROM publications WHERE contract=? AND publication>?
            ORDER BY publication LIMIT ?
            """, (current["contract"], current["cursor"], limit)).fetchall()
    else:
        items = db.execute("""
            SELECT * FROM publications WHERE contract=? AND publication>? AND published_seq<=?
            ORDER BY publication LIMIT ?
            """, (current["contract"], current["cursor"], horizon, limit)).fetchall()
    cursor, created = current["cursor"], []
    for item in items:
        cursor = item["publication"]
        if current["mode"] == "final" and item["kind"] != "final":
            continue
        expected, phase = (item["replaces"], item["prior_phase"]) if current["mode"] == "live" else (None, None)
        payload = decode(item["payload"])
        db.execute("""
            INSERT INTO intents(route,publication,scan,cargo,dock,expected_revision,expected_phase,state)
            VALUES(?,?,?,?,?,?,?,'ready')
            """, (current["route"], cursor, item["scan"], payload["cargo"], payload["dock"], expected, phase))
        created.append(cursor)
    db.execute("UPDATE routes SET cursor=? WHERE route=?", (cursor, current["route"]))
    return {"status": "synced", "cursor": cursor, "intents": created}


def tick(db, current, value):
    at = number(value)
    reject_unless(at >= current["tick"], "route_clock_regression")
    db.execute("UPDATE routes SET tick=? WHERE route=?", (at, current["route"]))
    return at


def defer(db, current, intent, at, reason):
    attempt = intent["attempt"]
    failures = intent["failures"] + 1
    state = "parked" if failures >= current["max_attempts"] else "retry"
    available = at + current["retry_ticks"] * (2 ** (failures - 1))
    key = (current["route"], intent["publication"])
    db.execute("UPDATE attempts SET ended_at=?,result=? WHERE route=? AND publication=? AND attempt=?",
               (at, reason, *key, attempt))
    db.execute("UPDATE intents SET state=?,failures=?,available=? WHERE route=? AND publication=?",
               (state, failures, available, *key))
    return state


def expire(db, current, at):
    expired = db.execute("""
        SELECT i.*,a.lease_until FROM intents i JOIN attempts a
        ON a.route=i.route AND a.publication=i.publication AND a.attempt=i.attempt
        WHERE i.route=? AND i.state='leased' AND a.lease_until<=? ORDER BY i.publication
        """, (current["route"], at)).fetchall()
    for intent in expired:
        defer(db, current, intent, intent["lease_until"], "expired")
    return len(expired)


def claim(db, data, seq):
    fields(data, "route", "worker", "at")
    current = route(db, data["route"])
    worker = identifier(data["worker"])
    at = tick(db, current, data["at"])
    expired = expire(db, current, at)
    # The cargo/dock stream orders all scans that can share an allocation.
    intent = db.execute("""
        SELECT i.*, p.kind,p.payload,p.revision FROM intents i JOIN publications p USING(publication)
        WHERE i.route=? AND i.state IN ('ready','retry') AND i.available<=?
        AND NOT EXISTS (SELECT 1 FROM intents earlier WHERE earlier.route=i.route
            AND earlier.cargo=i.cargo AND earlier.dock=i.dock
            AND earlier.publication<i.publication AND earlier.state!='acked')
        ORDER BY i.publication LIMIT 1
        """, (current["route"], at)).fetchone()
    if intent is None:
        return {"status": "nothing_claimable", "expired": expired}
    attempt, until = intent["attempt"] + 1, at + current["lease_ticks"]
    key = (current["route"], intent["publication"])
    db.execute("UPDATE intents SET state='leased',attempt=? WHERE route=? AND publication=?", (attempt, *key))
    db.execute("INSERT INTO attempts VALUES(?,?,?,?,?,?,NULL,'open')", (*key, attempt, worker, at, until))
    return {"status": "leased", "route": key[0], "publication": key[1], "attempt": attempt, "worker": worker,
            "until": until, "expired": expired, "scan": intent["scan"], "kind": intent["kind"],
            "revision": intent["revision"], "expected_revision": intent["expected_revision"],
            "expected_phase": intent["expected_phase"],
            "payload": decode(intent["payload"])}


def attempt_context(db, data):
    fields(data, "route", "worker", "publication", "attempt", "at")
    current = route(db, data["route"])
    key = (current["route"], number(data["publication"], 1))
    worker, attempt = identifier(data["worker"]), number(data["attempt"], 1)
    intent = row(db, "SELECT * FROM intents WHERE route=? AND publication=?", key, "unknown_intent")
    entry = row(db, "SELECT * FROM attempts WHERE route=? AND publication=? AND attempt=?", (*key, attempt),
                "unknown_attempt")
    reject_unless(entry["worker"] == worker, "worker_mismatch")
    reject_unless(intent["attempt"] == attempt, "lease_fenced")
    return current, key, intent, entry, number(data["at"])


def require_live_lease(db, current, intent, entry, at):
    reject_unless(intent["state"] == "leased" and entry["claimed_at"] <= at < entry["lease_until"], "lease_fenced")
    tick(db, current, at)


def fail(db, data, seq):
    current, key, intent, entry, at = attempt_context(db, data)
    require_live_lease(db, current, intent, entry, at)
    return {"status": defer(db, current, intent, at, "failed"), "publication": key[1]}


def effect(auth, item, payload):
    if item["kind"] == "retract":
        return "withdraw_hint", "withdrawn", item["revision"]
    if auth["purpose"] == "dock_hint":
        action = "stage_at_dock" if payload["verdict"] == "matched" else "pause_staging"
    else:
        action = "issue_gate_permit" if payload["verdict"] == "matched" else "hold_at_gate"
    return action, item["kind"], item["revision"]


def accept(db, data, seq):
    current, key, intent, entry, at = attempt_context(db, data)
    receipt = db.execute("SELECT * FROM sink_receipts WHERE route=? AND publication=?", key).fetchone()
    if intent["state"] == "acked" and receipt is not None:
        return {"status": "already_applied", "action": receipt["applied_action"], "publication": key[1]}
    require_live_lease(db, current, intent, entry, at)
    if receipt is not None:
        return {"status": "already_applied", "action": receipt["applied_action"], "publication": key[1]}
    item = row(db, "SELECT * FROM publications WHERE publication=?", (key[1],))
    auth = contracts.opened(db, current["contract"])
    sink_key = (key[0], item["scan"])
    prior = db.execute("SELECT * FROM sink_records WHERE route=? AND scan=?", sink_key).fetchone()
    predecessor = (prior["revision"], prior["phase"]) if prior is not None else (None, None)
    reject_unless(predecessor == (intent["expected_revision"], intent["expected_phase"]),
                  "unexpected_sink_revision")
    reject_unless(auth["purpose"] != "gate_permit" or item["kind"] == "final", "provisional_delivery_forbidden")
    action, phase, revision = effect(auth, item, decode(item["payload"]))
    db.execute("""
        INSERT INTO sink_records VALUES(?,?,?,?,?,?)
        ON CONFLICT(route,scan) DO UPDATE SET revision=excluded.revision,phase=excluded.phase,
            action=excluded.action,payload=excluded.payload
        """, (*sink_key, revision, phase, action, item["payload"]))
    db.execute("INSERT INTO sink_receipts VALUES(?,?,?,?,?)", (*key, intent["attempt"], at, action))
    return {"status": "applied", "action": action, "publication": key[1]}


def ack(db, data, seq):
    current, key, intent, entry, at = attempt_context(db, data)
    if intent["state"] == "acked":
        return {"status": "already_acked", "publication": key[1]}
    require_live_lease(db, current, intent, entry, at)
    row(db, "SELECT 1 FROM sink_receipts WHERE route=? AND publication=?", key, "sink_receipt_required")
    db.execute("UPDATE attempts SET ended_at=?,result='acked' WHERE route=? AND publication=? AND attempt=?",
               (at, *key, intent["attempt"]))
    db.execute("UPDATE intents SET state='acked' WHERE route=? AND publication=?", key)
    return {"status": "acked", "publication": key[1]}


def redrive(db, data, seq):
    fields(data, "route", "actor", "publication", "at")
    current = route(db, data["route"])
    contracts.verify_owner(current, data["actor"])
    at = tick(db, current, data["at"])
    key = (current["route"], number(data["publication"], 1))
    intent = row(db, "SELECT * FROM intents WHERE route=? AND publication=?", key, "unknown_intent")
    reject_unless(intent["state"] == "parked", "parked_intent_required")
    db.execute("UPDATE intents SET state='ready',failures=0,available=? WHERE route=? AND publication=?", (at, *key))
    return {"status": "redriven", "publication": key[1], "prior_attempts": intent["attempt"]}


def inspect(db, name):
    current = dict(route(db, name))
    current["intents"] = [dict(item) for item in db.execute("""
        SELECT i.*,p.kind,p.revision FROM intents i JOIN publications p USING(publication)
        WHERE route=? ORDER BY publication
        """, (name,))]
    current["sink"] = [dict(item) | {"payload": decode(item["payload"])} for item in db.execute(
        "SELECT * FROM sink_records WHERE route=? ORDER BY scan", (name,))]
    return current
