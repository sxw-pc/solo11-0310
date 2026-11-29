"""Producer epochs, evidence admission, and event-time closure for a fixed lane."""
from .model import choice, encode, fields, identifier, number, reject_unless, row


def floor(source):
    """Inclusive coverage. The lowest still admissible time is one above it."""
    inferred = None if source["max_seen"] is None else source["max_seen"] - source["disorder"] - 1
    return max((x for x in (source["inherited"], source["promised"], inferred) if x is not None),
               default=None)


def origin(db, data):
    lane = identifier(data["lane"])
    producer = identifier(data["producer"])
    source = row(db, "SELECT * FROM producers WHERE lane=? AND producer=?", (lane, producer),
                 "unknown_producer")
    state = row(db, "SELECT * FROM lanes WHERE lane=?", (lane,))
    return source, state


def advance_tick(db, lane, at):
    at = number(at)
    reject_unless(at >= lane["tick"], "ingress_clock_regression")
    db.execute("UPDATE lanes SET tick=? WHERE lane=?", (at, lane["lane"]))
    return at


def activity(db, lane, producer, at):
    db.execute("UPDATE producers SET last_activity=?,mode='active' WHERE lane=? AND producer=?",
               (at, lane, producer))


def create(db, data, seq):
    fields(data, "lane", "at", "roster")
    lane, at = identifier(data["lane"]), number(data["at"])
    roster = data["roster"]
    reject_unless(isinstance(roster, list) and 2 <= len(roster) <= 64, "invalid_roster_size")
    reject_unless(db.execute("SELECT 1 FROM lanes WHERE lane=?", (lane,)).fetchone() is None,
                  "lane_already_exists")
    db.execute("INSERT INTO lanes VALUES(?,?,NULL)", (lane, at))
    roles, names = set(), set()
    for spec in roster:
        fields(spec, "producer", "role", "disorder", "idle_after")
        producer = identifier(spec["producer"])
        reject_unless(producer not in names, "duplicate_producer")
        names.add(producer)
        role = choice(spec["role"], "scan", "weigh")
        roles.add(role)
        disorder, idle_after = number(spec["disorder"]), number(spec["idle_after"], 1)
        db.execute("INSERT INTO producers VALUES(?,?,?,?,?,1,?,'active',NULL,NULL,NULL)",
                   (lane, producer, role, disorder, idle_after, at))
        db.execute("INSERT INTO epoch_history VALUES(?,?,1,?,NULL,NULL)", (lane, producer, at))
    reject_unless(roles == {"scan", "weigh"}, "missing_evidence_role")
    return {"status": "lane_opened", "lane": lane, "producers": sorted(names)}


def quarantine(db, seq, event_id, reason, state, source, data):
    db.execute("INSERT INTO quarantined VALUES(?,?,?,?,?,?,?)",
               (seq, event_id, state["lane"], reason, state["frontier"], floor(source), encode(data)))
    return {"status": "quarantined", "event": event_id, "reason": reason}


def event(db, data, seq):
    fields(data, "lane", "producer", "epoch", "sequence", "at", "time", "cargo", "dock", "grams")
    source, state = origin(db, data)
    lane, producer = source["lane"], source["producer"]
    epoch, sequence = number(data["epoch"], 1), number(data["sequence"], 1)
    event_time = number(data["time"])
    cargo, dock = identifier(data["cargo"]), identifier(data["dock"])
    grams = data["grams"]
    if source["role"] == "weigh":
        number(grams, 1)
    else:
        reject_unless(grams is None, "scan_cannot_weigh")
    at = number(data["at"])
    key = f"{lane}:{producer}:{epoch}:{sequence}"
    original = db.execute("SELECT * FROM events WHERE event_id=?", (key,)).fetchone()
    if original is not None and (original["event_time"], original["cargo"], original["dock"], original["grams"]) == (
            event_time, cargo, dock, grams):
        return {"status": "event_duplicate", "event": key}
    advance_tick(db, state, at)
    reason = None
    producer_floor = floor(source)
    if original is not None:
        reason = "sequence_conflict"
    elif epoch != source["epoch"]:
        reason = "epoch_fenced"
    elif state["frontier"] is not None and event_time <= state["frontier"]:
        reason = "watermark_closed"
    elif producer_floor is not None and event_time <= producer_floor:
        reason = "producer_coverage_closed"
    if reason is not None:
        return quarantine(db, seq, key, reason, state, source, data)
    db.execute("INSERT INTO events VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
               (key, lane, producer, epoch, sequence, source["role"], event_time, cargo, dock, grams, at, seq))
    highest = max(event_time, source["max_seen"]) if source["max_seen"] is not None else event_time
    db.execute("UPDATE producers SET max_seen=? WHERE lane=? AND producer=?", (highest, lane, producer))
    activity(db, lane, producer, at)
    return {"status": "event_accepted", "event": key}


def progress(db, data, seq):
    fields(data, "lane", "producer", "epoch", "at", "through")
    source, state = origin(db, data)
    reject_unless(number(data["epoch"], 1) == source["epoch"], "epoch_fenced")
    at = advance_tick(db, state, data["at"])
    through = number(data["through"])
    existing = floor(source)
    reject_unless(existing is None or through >= existing, "coverage_regression")
    db.execute("UPDATE producers SET promised=? WHERE lane=? AND producer=?",
               (through, source["lane"], source["producer"]))
    activity(db, source["lane"], source["producer"], at)
    return {"status": "coverage_promised", "through": through}


def rotate(db, data, seq):
    fields(data, "lane", "producer", "epoch", "at")
    source, state = origin(db, data)
    epoch = number(data["epoch"], 1)
    reject_unless(epoch == source["epoch"], "epoch_fenced")
    at = advance_tick(db, state, data["at"])
    lane, producer = source["lane"], source["producer"]
    inherited = floor(source)
    db.execute("UPDATE epoch_history SET closed_at=? WHERE lane=? AND producer=? AND epoch=?",
               (at, lane, producer, epoch))
    db.execute("INSERT INTO epoch_history VALUES(?,?,?,?,NULL,?)",
               (lane, producer, epoch + 1, at, inherited))
    db.execute("UPDATE producers SET epoch=?,max_seen=NULL,promised=NULL,inherited=? WHERE lane=? AND producer=?",
               (epoch + 1, inherited, lane, producer))
    activity(db, lane, producer, at)
    return {"status": "epoch_rotated", "epoch": epoch + 1, "inherited": inherited}


def advance(db, data, seq):
    fields(data, "lane", "at")
    lane = identifier(data["lane"])
    state = row(db, "SELECT * FROM lanes WHERE lane=?", (lane,), "unknown_lane")
    at = advance_tick(db, state, data["at"])
    db.execute("UPDATE producers SET mode='idle' WHERE lane=? AND ?-last_activity>=idle_after", (lane, at))
    contributors, idle = {}, []
    for source in db.execute("SELECT * FROM producers WHERE lane=? ORDER BY producer", (lane,)):
        if source["mode"] == "idle":
            idle.append(source["producer"])
        else:
            contributors[source["producer"]] = floor(source)
    previous = frontier = state["frontier"]
    if not contributors:
        reason = "all_idle"
    elif None in contributors.values():
        reason = "awaiting_coverage"
    else:
        candidate = min(contributors.values())
        frontier = candidate if previous is None else max(previous, candidate)
        reason = "advanced" if frontier != previous else "held"
    db.execute("UPDATE lanes SET frontier=? WHERE lane=?", (frontier, lane))
    db.execute("INSERT INTO watermark_history VALUES(?,?,?,?,?,?,?,?)",
               (seq, lane, at, previous, frontier, encode(contributors), encode(idle), reason))
    return {"status": reason, "frontier": frontier, "active": contributors, "idle": idle}


def inspect(db, lane):
    state = dict(row(db, "SELECT * FROM lanes WHERE lane=?", (identifier(lane),), "unknown_lane"))
    state["producers"] = [dict(source) | {"coverage": floor(source)} for source in db.execute(
        "SELECT * FROM producers WHERE lane=? ORDER BY producer", (lane,))]
    return state
