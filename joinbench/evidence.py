"""Read-only evidence views for auditing a decision or a failed route."""
from . import contracts, delivery
from .model import decode, identifier, number, row


def page(after, limit):
    return number(after), number(limit, 1, 1000)


def producer_history(db, lane, after, limit):
    lane = identifier(lane)
    row(db, "SELECT 1 FROM lanes WHERE lane=?", (lane,), "unknown_lane")
    after, limit = page(after, limit)
    items = db.execute("""
        SELECT seq, 'watermark' AS kind FROM watermark_history WHERE lane=? AND seq>?
        UNION ALL
        SELECT seq, 'quarantine' FROM quarantined WHERE lane=? AND seq>?
        ORDER BY seq LIMIT ?
        """, (lane, after, lane, after, limit)).fetchall()
    records = []
    for item in items:
        if item["kind"] == "watermark":
            record = dict(row(db, "SELECT * FROM watermark_history WHERE seq=?", (item["seq"],)))
            record["active_evidence"] = decode(record["active_evidence"])
            record["idle_producers"] = decode(record["idle_producers"])
        else:
            record = dict(row(db, "SELECT * FROM quarantined WHERE seq=?", (item["seq"],)))
            record["raw"] = decode(record["raw"])
        records.append({"kind": item["kind"], **record})
    return {"lane": lane, "after": records[-1]["seq"] if records else after, "records": records}


def contract_feed(db, name, after, limit):
    auth = contracts.opened(db, name)
    after, limit = page(after, limit)
    rows = db.execute("SELECT * FROM publications WHERE contract=? AND publication>? ORDER BY publication LIMIT ?",
                      (auth["contract"], after, limit))
    records = [dict(item) | {"payload": decode(item["payload"])} for item in rows]
    return {"contract": name, "after": records[-1]["publication"] if records else after, "records": records}


def delivery_trace(db, name, publication):
    current = delivery.route(db, name)
    key = (current["route"], number(publication, 1))
    intent = row(db, "SELECT * FROM intents WHERE route=? AND publication=?", key, "unknown_intent")
    item = row(db, "SELECT * FROM publications WHERE publication=?", (key[1],))
    attempts = db.execute("SELECT * FROM attempts WHERE route=? AND publication=? ORDER BY attempt", key)
    receipt = db.execute("SELECT * FROM sink_receipts WHERE route=? AND publication=?", key).fetchone()
    return {"intent": dict(intent), "publication": dict(item) | {"payload": decode(item["payload"])},
            "attempts": [dict(entry) for entry in attempts], "receipt": dict(receipt) if receipt else None}
