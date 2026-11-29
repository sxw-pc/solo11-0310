"""Time-effective policies, exclusive evidence allocation and revision publication."""
from bisect import bisect_right
from collections import Counter

from .model import choice, decode, encode, fields, identifier, number, reject_unless, row


# Test seam: fired inside the read-only investigation transaction, after every
# evidence row has been read and the publication plan frozen, but before the
# write transaction that publishes. Pausing here holds only a WAL snapshot.
def INVESTIGATION_BARRIER(contract, seq):
    return None


def authority(db, contract):
    return row(db, "SELECT * FROM grants WHERE contract=?", (identifier(contract),), "ungranted_contract")


def opened(db, contract):
    grant = authority(db, contract)
    row(db, "SELECT 1 FROM contracts WHERE contract=?", (contract,), "unopened_contract")
    return grant


def verify_owner(grant, actor):
    reject_unless(identifier(actor) == grant["owner"], "owner_required")


def grant(db, data, seq):
    fields(data, "grant", "lane", "owner", "purpose", "contract")
    key, lane, owner, contract = (identifier(data[name]) for name in ("grant", "lane", "owner", "contract"))
    purpose = choice(data["purpose"], "dock_hint", "gate_permit")
    row(db, "SELECT 1 FROM lanes WHERE lane=?", (lane,), "unknown_lane")
    reject_unless(db.execute("SELECT 1 FROM grants WHERE grant_id=? OR contract=?", (key, contract)).fetchone()
                  is None, "grant_already_exists")
    db.execute("INSERT INTO grants VALUES(?,?,?,?,?)", (key, lane, owner, purpose, contract))
    return {"status": "authorized", "contract": contract, "purpose": purpose}


def install(db, data, seq):
    fields(data, "contract", "actor", "version", "starts", "earlier", "later", "min_grams", "max_grams")
    auth = authority(db, data["contract"])
    verify_owner(auth, data["actor"])
    contract = auth["contract"]
    version, starts = number(data["version"], 1), number(data["starts"])
    earlier, later = number(data["earlier"], 0, 3600), number(data["later"], 0, 3600)
    low, high = number(data["min_grams"], 1), number(data["max_grams"], 1)
    reject_unless(low <= high, "inverted_mass_range")
    prior = db.execute("SELECT * FROM contract_versions WHERE contract=? ORDER BY version DESC LIMIT 1",
                       (contract,)).fetchone()
    if prior is None:
        reject_unless(version == 1 and starts == 0, "invalid_first_policy")
        db.execute("INSERT INTO contracts VALUES(?,?)", (contract, auth["grant_id"]))
    else:
        reject_unless(version == prior["version"] + 1 and starts > prior["starts"], "policy_version_conflict")
        frontier = db.execute("SELECT frontier FROM lanes WHERE lane=?", (auth["lane"],)).fetchone()[0]
        max_scan = db.execute("SELECT MAX(event_time) FROM events WHERE lane=? AND role='scan'",
                              (auth["lane"],)).fetchone()[0]
        reject_unless(all(bound is None or starts > bound for bound in (frontier, max_scan)),
                      "policy_would_rebind_evidence")
    db.execute("INSERT INTO contract_versions VALUES(?,?,?,?,?,?,?)",
               (contract, version, starts, earlier, later, low, high))
    return {"status": "policy_installed", "contract": contract, "version": version, "starts": starts}


def publish(db, contract, scan, revision, replaces, kind, payload, watermark, prior_phase, published_seq):
    db.execute("""
        INSERT INTO publications(contract,scan,revision,replaces,kind,payload,watermark,prior_phase,published_seq)
        VALUES(?,?,?,?,?,?,?,?,?)
        """, (contract, scan, revision, replaces, kind, payload, watermark, prior_phase, published_seq))


def record(db, contract, scan, old, payload, final, frontier, seq):
    new = encode(payload)
    previous = old["revision"] if old is not None else None
    prior_phase = None
    if old is not None:
        prior_phase = "provisional" if old["payload"] == new else "withdrawn"
    revision = 1 if old is None else old["revision"] + 1
    phase = "final" if final else "provisional"
    watermark = frontier if final else None
    db.execute("""
        INSERT INTO decisions VALUES(?,?,?,?,?,?,?)
        ON CONFLICT(contract,scan) DO UPDATE SET revision=excluded.revision,phase=excluded.phase,
            payload=excluded.payload,final_watermark=excluded.final_watermark
        """, (contract, scan, payload["policy"], revision, phase, new, watermark))
    if final and payload["weight"] is not None:
        db.execute("INSERT INTO reservations VALUES(?,?,?)", (contract, scan, payload["weight"]))
    publish(db, contract, scan, revision, previous, phase, new, watermark, prior_phase, seq)
    return phase


def log_read(reads, kind, detail, event_id=None, accepted_seq=None, event_time=None):
    """Capture one row the investigation actually observed under its snapshot."""
    reads.append({"kind": kind, "event_id": event_id, "accepted_seq": accepted_seq,
                  "event_time": event_time, "detail": detail})


def discover_evaluate(db, contract, actor):
    """Read-only validation and discovery of the allocation groups this run touches."""
    fields({"contract": contract, "actor": actor}, "contract", "actor")
    contract = identifier(contract)
    auth = opened(db, contract)
    verify_owner(auth, actor)
    groups = [tuple(item) for item in db.execute("""
        SELECT DISTINCT cargo,dock FROM events
        WHERE lane=? AND role='scan' ORDER BY cargo,dock
        """, (auth["lane"],))]
    return auth, contract, groups


def decide_with_reads(db, auth, scan, policy, reserved, reads):
    start, end = scan["event_time"] - policy["earlier"], scan["event_time"] + policy["later"]
    options = db.execute("""
        SELECT event_id,event_time,grams,producer,epoch,sequence,accepted_seq FROM events
        WHERE lane=? AND role='weigh' AND cargo=? AND dock=? AND event_time BETWEEN ? AND ?
        ORDER BY event_time,producer,epoch,sequence
        """, (scan["lane"], scan["cargo"], scan["dock"], start, end)).fetchall()
    eligible = []
    for weight in options:
        # Every candidate row the window query actually returned, reserved or not.
        log_read(reads, "weight", encode({"window": [start, end], "reserved": weight["event_id"] in reserved}),
                 event_id=weight["event_id"], accepted_seq=weight["accepted_seq"],
                 event_time=weight["event_time"])
        if weight["event_id"] not in reserved:
            eligible.append(weight)
    payload = {"cargo": scan["cargo"], "dock": scan["dock"], "scan_time": scan["event_time"],
               "policy": policy["version"], "weight": None}
    if not eligible:
        return payload | {"verdict": "hold_missing"}
    if auth["purpose"] == "gate_permit" and len(eligible) != 1:
        return payload | {"verdict": "hold_ambiguous", "conflicting_weights": [w["event_id"] for w in eligible]}
    # candidates are already sorted by event time and producer identity for tie breaks.
    selected = min(eligible, key=lambda weight: abs(weight["event_time"] - scan["event_time"]))
    weight = selected["event_id"]
    reserved.add(weight)
    verdict = "matched" if policy["min_grams"] <= selected["grams"] <= policy["max_grams"] else "hold_weight"
    return payload | {"verdict": verdict, "weight": weight, "weight_time": selected["event_time"],
                      "grams": selected["grams"]}


def investigate(db, auth, contract, seq):
    """Read-only snapshot phase: scan, pick and freeze a publication plan.

    The whole investigation runs in one deferred read transaction, so all rows
    share a single WAL snapshot. Evidence admitted after the snapshot opened is
    never visible here and never re-read at publish time.
    """
    lane = auth["lane"]
    horizon = db.execute("SELECT MAX(seq) AS horizon FROM command_journal").fetchone()["horizon"]
    frontier = db.execute("SELECT frontier FROM lanes WHERE lane=?", (lane,)).fetchone()[0]
    policies = db.execute("SELECT * FROM contract_versions WHERE contract=? ORDER BY starts", (contract,)).fetchall()
    starts = [policy["starts"] for policy in policies]
    decisions = {old["scan"]: old for old in db.execute("SELECT * FROM decisions WHERE contract=?", (contract,))}
    reserved = {result[0] for result in db.execute("SELECT weight FROM reservations WHERE contract=?", (contract,))}
    reads = []
    log_read(reads, "frontier", encode({"lane": lane, "frontier": frontier}))
    for policy in policies:
        log_read(reads, "policy", encode(dict(policy)))
    for old in decisions.values():
        log_read(reads, "decision", encode({"revision": old["revision"], "phase": old["phase"]}),
                 event_id=old["scan"])
    for weight in sorted(reserved):
        log_read(reads, "reservation", encode({"weight": weight}), event_id=weight)
    open_groups = set()
    changes = []
    unchanged = 0
    for scan in db.execute("""
        SELECT * FROM events WHERE lane=? AND role='scan' ORDER BY event_time,producer,epoch,sequence
        """, (lane,)):
        log_read(reads, "scan", encode({"observed_at": scan["observed_at"]}), event_id=scan["event_id"],
                 accepted_seq=scan["accepted_seq"], event_time=scan["event_time"])
        key = scan["event_id"]
        old = decisions.get(key)
        if old is not None and old["phase"] == "final":
            continue
        policy = policies[bisect_right(starts, scan["event_time"]) - 1]
        group = (scan["cargo"], scan["dock"])
        # A short new policy can close sooner than an older scan in the same allocation group.
        final = (frontier is not None and frontier >= scan["event_time"] + policy["later"]
                 and group not in open_groups)
        if not final:
            open_groups.add(group)
        payload = decide_with_reads(db, auth, scan, policy, reserved, reads)
        if old is not None and old["payload"] == encode(payload):
            if not final:
                unchanged += 1
                continue
        changes.append({"scan": key, "old": old, "payload": payload, "final": final})
    # Test seam: the snapshot is fully read and the plan frozen, nothing is published yet.
    INVESTIGATION_BARRIER(contract, seq)
    return {"contract": contract, "lane": lane, "frontier": frontier, "horizon": horizon,
            "changes": changes, "reads": reads, "unchanged": unchanged}


def commit_plan(db, plan, seq):
    """Short write transaction: validate the held scopes and publish the frozen plan."""
    contract, frontier = plan["contract"], plan["frontier"]
    counts = Counter()
    if plan["unchanged"]:
        counts["unchanged"] = plan["unchanged"]
    for change in plan["changes"]:
        old = change["old"]
        if old is not None and old["payload"] != encode(change["payload"]):
            # Withdraw all prior allocations before publishing any replacement in this run.
            publish(db, contract, change["scan"], old["revision"], old["revision"], "retract",
                    old["payload"], None, "provisional", seq)
    for change in plan["changes"]:
        status = record(db, contract, change["scan"], change["old"], change["payload"], change["final"],
                        frontier, seq)
        counts[status] += 1
    db.executemany("""
        INSERT INTO evaluation_reads(seq,kind,event_id,accepted_seq,event_time,detail)
        VALUES(?,?,?,?,?,?)
        """, [(seq, item["kind"], item["event_id"], item["accepted_seq"], item["event_time"], item["detail"])
              for item in plan["reads"]])
    db.execute("UPDATE evaluation_runs SET state='committed',read_horizon=? WHERE seq=?", (plan["horizon"], seq))
    db.execute("DELETE FROM evaluation_scopes WHERE owner_seq=?", (seq,))
    return {"status": "evaluated", "contract": contract, "frontier": frontier, "changes": dict(counts),
            "read_horizon": plan["horizon"]}


def abandon(db, seq):
    db.execute("UPDATE evaluation_runs SET state='abandoned' WHERE seq=?", (seq,))
    db.execute("DELETE FROM evaluation_scopes WHERE owner_seq=?", (seq,))


def evaluate(db, data, seq):
    """Synchronous single-transaction evaluation for callers already inside a write txn.

    The production command path in store.py runs the same discovery, investigation
    and commit primitives as separate short transactions so the slow read phase
    never holds the database write lock.
    """
    auth, contract, _ = discover_evaluate(db, data["contract"], data["actor"])
    plan = investigate(db, auth, contract, seq)
    return commit_plan(db, plan, seq)


def inspect(db, contract):
    auth = opened(db, contract)
    decisions = [dict(item) | {"payload": decode(item["payload"])} for item in db.execute(
        "SELECT * FROM decisions WHERE contract=? ORDER BY scan", (contract,))]
    versions = [dict(item) for item in db.execute(
        "SELECT * FROM contract_versions WHERE contract=? ORDER BY version", (contract,))]
    return {"authorization": dict(auth), "versions": versions, "decisions": decisions}
