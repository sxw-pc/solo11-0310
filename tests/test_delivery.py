import unittest

from joinbench.delivery import inspect
from tests.support import BenchCase


class DeliveryTests(BenchCase):
    def setup_route(self, attempts=2):
        self.setup_hint()
        self.route(attempts=attempts)

    def enqueue(self, finalize=False):
        self.event("scan", 1, 100)
        self.event("east", 1, 101)
        if finalize:
            self.close(110)
        self.evaluate()
        return self.relay("sync", limit=100)["intents"][0]

    def claim(self, at, worker="worker", route="radio"):
        return self.relay("claim", route=route, at=at, worker=worker)

    def complete(self, lease, at):
        effect = self.respond("accept", lease, at)
        self.assertIn(effect["status"], ("applied", "already_applied"))
        self.assertEqual(self.respond("ack", lease, at)["status"], "acked")
        return effect

    def test_final_route_skips_retractions_but_advances_bounded_cursor(self):
        self.setup_hint()
        self.route("live", mode="live")
        self.route("archive", mode="final")
        scan = self.event("scan", 1, 100)
        self.evaluate()
        self.event("east", 1, 101)
        self.evaluate()
        self.close(110)
        self.evaluate()
        self.assertEqual(self.relay("sync", route="archive", limit=2)["intents"], [])
        self.assertEqual(inspect(self.db, "archive")["cursor"], 2)
        self.assertEqual(inspect(self.db, "live")["cursor"], 0)
        self.assertEqual(self.relay("sync", route="archive", limit=2)["intents"], [4])
        self.assertEqual(self.relay("sync", route="archive", limit=2)["intents"], [])
        final = self.claim(1, route="archive")
        self.assertIsNone(final["expected_revision"])
        self.assertEqual(final["kind"], "final")
        self.assertEqual(final["scan"], scan["event"])
        self.complete(final, 1)
        self.assertEqual(inspect(self.db, "archive")["sink"][0]["revision"], 3)
        self.assertEqual(self.relay("sync", route="live", limit=10)["intents"], [1, 2, 3, 4])
        for expected in ((None, None), (1, "provisional"), (1, "withdrawn"), (2, "provisional")):
            lease = self.claim(1, route="live")
            self.assertEqual((lease["expected_revision"], lease["expected_phase"]), expected)
            self.complete(lease, 1)
        self.assertEqual(inspect(self.db, "live")["sink"][0]["revision"], 3)

    def test_lease_expiry_backoff_and_unconfirmed_sink_commit(self):
        self.setup_route()
        publication = self.enqueue()
        first = self.claim(1)
        self.assertEqual(first["until"], 4)
        self.assertEqual(self.respond("ack", first, 1)["reason"], "sink_receipt_required")
        self.assertEqual(self.respond("accept", first, 1, worker="impostor")["reason"], "worker_mismatch")
        self.assertEqual(self.respond("accept", first, 2)["status"], "applied")
        self.assertEqual(self.respond("ack", first, 4)["reason"], "lease_fenced")
        self.assertEqual(self.claim(4)["expired"], 1)
        self.assertEqual(self.claim(5)["status"], "nothing_claimable")
        second = self.claim(6, worker="second")
        self.assertEqual((second["publication"], second["attempt"]), (publication, 2))
        self.assertEqual(self.respond("ack", first, 6)["reason"], "lease_fenced")
        self.assertEqual(self.complete(second, 6)["status"], "already_applied")
        self.assertEqual(self.respond("ack", second, 8)["status"], "already_acked")
        receipts = self.db.execute("SELECT applied_attempt,applied_at FROM sink_receipts").fetchall()
        self.assertEqual([tuple(row) for row in receipts], [(1, 2)])
        attempts = self.db.execute("SELECT result,ended_at FROM attempts ORDER BY attempt").fetchall()
        self.assertEqual([tuple(row) for row in attempts], [("expired", 4), ("acked", 6)])

    def test_failures_park_then_authorized_redrive_preserves_attempt_identity(self):
        self.setup_route()
        publication = self.enqueue()
        first = self.claim(1)
        self.assertEqual(self.respond("fail", first, 1)["status"], "retry")
        self.assertEqual(self.claim(2)["status"], "nothing_claimable")
        second = self.claim(3)
        self.assertEqual(self.respond("fail", second, 3)["status"], "parked")
        self.assertEqual(self.claim(30)["status"], "nothing_claimable")
        self.assertEqual(self.relay("redrive", publication=publication, actor="other", at=31)["reason"],
                         "owner_required")
        self.assertEqual(self.relay("redrive", publication=publication, actor="dock-chief", at=29)["reason"],
                         "route_clock_regression")
        reset = self.relay("redrive", publication=publication, actor="dock-chief", at=31)
        self.assertEqual(reset["prior_attempts"], 2)
        third = self.claim(31)
        self.assertEqual(third["attempt"], 3)
        self.complete(third, 31)
        self.assertEqual(inspect(self.db, "radio")["intents"][0]["failures"], 0)

    def test_gate_never_gets_live_route_and_single_final_pair_issues_permit(self):
        self.lane()
        self.grant("gate", "warden", "gate_permit")
        self.install("gate", "warden")
        self.assertEqual(self.route("gate-radio", "gate", "warden")["reason"], "provisional_delivery_forbidden")
        self.assertEqual(self.route("gate-ledger", "gate", "dock-chief", "final")["reason"], "owner_required")
        self.assertEqual(self.route("gate-ledger", "gate", "warden", "final")["status"], "route_opened")
        self.assertEqual(self.relay("sync", route="gate-ledger", limit=2)["intents"], [])
        self.assertEqual(self.claim(0, route="gate-ledger")["status"], "nothing_claimable")
        self.event("scan", 1, 100)
        self.event("east", 1, 101)
        self.evaluate("gate", "warden")
        self.relay("sync", route="gate-ledger", limit=2)
        self.assertEqual(self.claim(1, route="gate-ledger")["status"], "nothing_claimable")
        self.close(110)
        self.evaluate("gate", "warden")
        self.relay("sync", route="gate-ledger", limit=2)
        lease = self.claim(2, route="gate-ledger")
        self.assertEqual(self.complete(lease, 2)["action"], "issue_gate_permit")

    def test_reallocation_withdraws_before_reuse_and_different_cargo_keeps_moving(self):
        self.setup_route(attempts=1)
        young = self.event("scan", 2, 104)
        reading = self.event("east", 1, 103)
        self.evaluate()
        self.relay("sync", limit=100)
        self.complete(self.claim(1), 1)
        old = self.event("scan", 1, 100, at=2)
        independent = self.event("scan", 3, 104, at=2, cargo="independent")
        self.event("east", 2, 103, at=2, cargo="independent")
        self.evaluate()
        self.relay("sync", limit=100)
        retract = self.claim(2)
        self.assertEqual((retract["scan"], retract["kind"]), (young["event"], "retract"))
        self.assertEqual(self.respond("fail", retract, 2)["status"], "parked")
        free = self.claim(2)
        self.assertEqual(free["scan"], independent["event"])
        self.complete(free, 2)
        self.assertEqual(self.claim(3)["status"], "nothing_claimable")
        self.assertNotIn(old["event"], {item["scan"] for item in inspect(self.db, "radio")["sink"]})
        self.relay("redrive", actor="dock-chief", publication=retract["publication"], at=3)
        self.assertEqual(self.complete(self.claim(3), 3)["action"], "withdraw_hint")
        new = self.claim(3)
        self.assertEqual(new["scan"], old["event"])
        self.complete(new, 3)
        fallback = self.claim(3)
        self.assertEqual(fallback["scan"], young["event"])
        self.assertEqual(self.complete(fallback, 3)["action"], "pause_staging")
        records = inspect(self.db, "radio")["sink"]
        uses = [item["scan"] for item in records if item["payload"]["weight"] == reading["event"]]
        self.assertEqual(uses, [old["event"]])

    def test_new_subscription_backfills_existing_publications_and_uses_fresh_route_clock(self):
        self.setup_route()
        self.enqueue(finalize=True)
        self.complete(self.claim(100), 100)
        self.route("late", mode="final")
        self.assertEqual(self.relay("sync", route="late", limit=20)["intents"], [1])
        self.assertEqual(self.complete(self.claim(1, route="late"), 1)["action"], "stage_at_dock")
        self.assertEqual(inspect(self.db, "radio")["tick"], 100)
        self.assertEqual(inspect(self.db, "late")["tick"], 1)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM sink_receipts").fetchone()[0], 2)

    def test_replacement_requires_the_exact_withdrawn_revision(self):
        self.setup_route()
        self.enqueue()
        self.complete(self.claim(1), 1)
        self.event("west", 1, 100, at=2)
        self.evaluate()
        self.relay("sync", limit=100)
        self.complete(self.claim(2), 2)
        replacement = self.claim(2)
        self.assertEqual((replacement["expected_revision"], replacement["expected_phase"]), (1, "withdrawn"))
        self.assertEqual(inspect(self.db, "radio")["sink"][0]["phase"], "withdrawn")
        # Losing a tombstone after acknowledgement is observably different from never receiving a record.
        self.db.execute("DELETE FROM sink_records WHERE route='radio'")
        self.assertEqual(self.respond("accept", replacement, 2)["reason"], "unexpected_sink_revision")
        self.assertEqual(self.respond("ack", replacement, 2)["reason"], "sink_receipt_required")

    def test_sink_rejects_wrong_predecessor_without_consuming_lease(self):
        self.setup_route()
        self.enqueue()
        self.complete(self.claim(1), 1)
        self.event("west", 1, 100, at=2)
        self.evaluate()
        self.relay("sync", limit=100)
        correction = self.claim(2)
        self.assertEqual(correction["expected_revision"], 1)
        # Model an independently lost downstream row, leaving delivery history intact.
        self.db.execute("DELETE FROM sink_records WHERE route='radio'")
        refused = self.respond("accept", correction, 2)
        self.assertEqual(refused["reason"], "unexpected_sink_revision")
        self.assertEqual(self.respond("ack", correction, 2)["reason"], "sink_receipt_required")
        self.assertEqual(inspect(self.db, "radio")["intents"][1]["state"], "leased")


if __name__ == "__main__":
    unittest.main()
