"""Time-effective policies, exclusive evidence allocation and revision publication."""
from bisect import bisect_right
from collections import Counter

from .model import choice, decode, encode, fields, identifier, number, reject_unless, row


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


def candidates(db, scan, policy, reserved):
    start, end = scan["event_time"] - policy["earlier"], scan["event_time"] + policy["later"]
    options = db.execute("""
        SELECT event_id,event_time,grams,producer,epoch,sequence FROM events
        WHERE lane=? AND role='weigh' AND cargo=? AND dock=? AND event_time BETWEEN ? AND ?
        ORDER BY event_time,producer,epoch,sequence
        """, (scan["lane"], scan["cargo"], scan["dock"], start, end))
    return [weight for weight in options if weight["event_id"] not in reserved]


def decide(db, auth, scan, policy, reserved):
    eligible = candidates(db, scan, policy, reserved)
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


def publish(db, contract, scan, revision, replaces, kind, payload, watermark, prior_phase):
    db.execute("""
        INSERT INTO publications(contract,scan,revision,replaces,kind,payload,watermark,prior_phase)
        VALUES(?,?,?,?,?,?,?,?)
        """, (contract, scan, revision, replaces, kind, payload, watermark, prior_phase))


def record(db, contract, scan, old, payload, final, frontier):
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
    publish(db, contract, scan, revision, previous, phase, new, watermark, prior_phase)
    return phase


def evaluate(db, data, seq):
    fields(data, "contract", "actor")
    contract = identifier(data["contract"])
    auth = opened(db, contract)
    verify_owner(auth, data["actor"])
    lane = auth["lane"]
    frontier = db.execute("SELECT frontier FROM lanes WHERE lane=?", (lane,)).fetchone()[0]
    policies = db.execute("SELECT * FROM contract_versions WHERE contract=? ORDER BY starts", (contract,)).fetchall()
    starts = [policy["starts"] for policy in policies]
    decisions = {old["scan"]: old for old in db.execute("SELECT * FROM decisions WHERE contract=?", (contract,))}
    reserved = {result[0] for result in db.execute("SELECT weight FROM reservations WHERE contract=?", (contract,))}
    open_groups = set()
    counts = Counter()
    changes = []
    for scan in db.execute("""
        SELECT * FROM events WHERE lane=? AND role='scan' ORDER BY event_time,producer,epoch,sequence
        """, (lane,)):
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
        payload = decide(db, auth, scan, policy, reserved)
        if old is not None and old["payload"] == encode(payload):
            if not final:
                counts["unchanged"] += 1
                continue
        elif old is not None:
            # Withdraw all prior allocations before publishing any replacement in this run.
            publish(db, contract, key, old["revision"], old["revision"], "retract", old["payload"], None, "provisional")
        changes.append((key, old, payload, final))
    for key, old, payload, final in changes:
        status = record(db, contract, key, old, payload, final, frontier)
        counts[status] += 1
    return {"status": "evaluated", "contract": contract, "frontier": frontier, "changes": dict(counts)}


def inspect(db, contract):
    auth = opened(db, contract)
    decisions = [dict(item) | {"payload": decode(item["payload"])} for item in db.execute(
        "SELECT * FROM decisions WHERE contract=? ORDER BY scan", (contract,))]
    versions = [dict(item) for item in db.execute(
        "SELECT * FROM contract_versions WHERE contract=? ORDER BY version", (contract,))]
    return {"authorization": dict(auth), "versions": versions, "decisions": decisions}
