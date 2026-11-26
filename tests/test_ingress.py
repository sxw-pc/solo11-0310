import unittest

from joinbench.ingress import inspect
from joinbench.store import apply_all
from tests.support import BenchCase, fixture


class IngressTests(BenchCase):
    def test_unknown_active_blocks_then_exact_idle_threshold_releases(self):
        self.lane()
        initial = self.producer("advance", at=0)
        self.assertIsNone(initial["frontier"])
        self.assertEqual(initial["status"], "awaiting_coverage")
        self.progress("scan", 108, at=4)
        self.progress("east", 110, at=4)
        blocked = self.producer("advance", at=4)
        self.assertIsNone(blocked["active"]["west"])
        self.assertEqual(blocked["status"], "awaiting_coverage")
        advance = self.producer("advance", at=5)
        self.assertEqual(advance["idle"], ["west"])
        self.assertEqual(advance["frontier"], 108)
        all_idle = self.producer("advance", at=104)
        self.assertEqual(all_idle["status"], "all_idle")
        self.assertEqual(all_idle["frontier"], 108)
        self.assertEqual(len(inspect(self.db, "lane")["producers"]), 3)

    def test_idle_resume_equal_frontier_quarantined_and_later_event_rejoins(self):
        self.lane(disorder=10)
        self.assertEqual(self.close(105)["frontier"], 105)
        late = self.event("west", 1, 105, at=6)
        self.assertEqual(late["reason"], "watermark_closed")
        after_late = inspect(self.db, "lane")["producers"][-1]
        self.assertEqual((after_late["mode"], after_late["last_activity"]), ("idle", 0))
        self.assertEqual(self.event("west", 2, 106, at=7)["status"], "event_accepted")
        self.progress("scan", 120, at=8)
        self.progress("east", 120, at=8)
        held = self.producer("advance", at=8)
        self.assertEqual((held["frontier"], held["active"]["west"]), (105, 95))
        self.progress("west", 112, at=9)
        self.assertEqual(self.producer("advance", at=9)["frontier"], 112)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM events").fetchone()[0], 1)

    def test_disorder_accepts_out_of_order_at_boundary_and_rejects_lower(self):
        self.lane(disorder=10)
        self.event("east", 5, 100)
        edge = self.event("east", 2, 90, at=2)
        rejected = self.event("east", 1, 89, at=2)
        self.assertEqual(edge["status"], "event_accepted")
        self.assertEqual(rejected["reason"], "producer_coverage_closed")
        proof = self.db.execute("SELECT frontier,producer_floor FROM quarantined").fetchone()
        self.assertEqual(tuple(proof), (None, 89))
        promise = self.progress("east", 88, at=3)
        self.assertEqual(promise["reason"], "coverage_regression")
        self.assertEqual(inspect(self.db, "lane")["tick"], 2)
        self.assertEqual(inspect(self.db, "lane")["producers"][0]["max_seen"], 100)

    def test_epoch_rotation_preserves_coverage_and_exact_duplicate(self):
        results = {item["op"]: item for item in apply_all(self.db, fixture("roster-restart"))}
        self.assertEqual(results["replace-east"]["inherited"], 40)
        self.assertEqual(results["stale-east"]["reason"], "epoch_fenced")
        self.assertEqual(results["closed-by-old-epoch"]["reason"], "producer_coverage_closed")
        self.assertEqual(results["good-new-epoch"]["status"], "event_accepted")
        self.assertEqual(results["advance-with-idle-west"]["frontier"], 40)
        self.assertEqual(results["all-idle-freeze"]["status"], "all_idle")
        replay = self.producer("event", lane="refrigerated", producer="east-scale", epoch=1, sequence=1,
                               time=30, at=1, cargo="crate-7", dock="D2", grams=1000)
        self.assertEqual(replay["status"], "event_duplicate")
        entries = self.db.execute("SELECT epoch,opened_at,closed_at FROM epoch_history WHERE producer='east-scale'")
        self.assertEqual([tuple(row) for row in entries], [(1, 0, 3), (2, 3, None)])

    def test_sequence_conflict_preserves_original_and_cannot_revive_idle(self):
        self.lane()
        accepted = self.event("west", 1, 100, at=1, grams=990)
        self.producer("advance", at=6)
        conflict = self.event("west", 1, 101, at=7, grams=1050)
        self.assertEqual(conflict["reason"], "sequence_conflict")
        original = self.db.execute("SELECT event_id,grams FROM events").fetchone()
        self.assertEqual(tuple(original), (accepted["event"], 990))
        self.assertEqual(self.event("west", 1, 100, at=1, grams=990)["status"], "event_duplicate")
        self.assertEqual(inspect(self.db, "lane")["producers"][-1]["mode"], "idle")

    def test_rotation_without_promise_carries_inferred_floor(self):
        self.lane(disorder=0)
        self.event("east", 1, 21)
        rotated = self.producer("rotate", producer="east", epoch=1, at=2)
        self.assertEqual(rotated["inherited"], 20)
        self.assertEqual(self.producer("rotate", producer="east", epoch=1, at=3)["reason"], "epoch_fenced")
        blocked = self.event("east", 1, 20, at=3, epoch=2)
        self.assertEqual(blocked["reason"], "producer_coverage_closed")
        self.assertEqual(self.event("east", 1, 21, at=3, epoch=2)["status"], "event_accepted")

    def test_invalid_roster_is_atomic_and_lane_identity_is_scoped(self):
        bad = self.producer("create", at=0, roster=[
            {"producer": "first", "role": "scan", "idle_after": 1, "disorder": 0},
            {"producer": "first", "role": "weigh", "idle_after": 1, "disorder": 0},
        ])
        self.assertEqual(bad["reason"], "duplicate_producer")
        for table in ("lanes", "producers", "epoch_history"):
            self.assertEqual(self.db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0], 0)
        self.lane()
        self.lane(lane="lane-b")
        self.close(120)
        self.assertEqual(self.event("scan", 1, 100, lane="lane-b")["status"], "event_accepted")
        self.assertIsNone(inspect(self.db, "lane-b")["frontier"])
        self.assertEqual(self.event("scan", 1, 100, at=5)["reason"], "watermark_closed")

    def test_quarantine_and_invalid_inputs_use_distinct_durable_paths(self):
        self.lane()
        self.assertEqual(self.event("scan", 1, 40, grams=1)["reason"], "scan_cannot_weigh")
        self.assertEqual(self.event("scan", 1, 40, at=True)["reason"], "invalid_integer")
        self.assertEqual(self.event("scan", 1, 40, epoch=2)["reason"], "epoch_fenced")
        self.assertEqual(self.event("scan", 1, 40, at=0)["reason"], "ingress_clock_regression")
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM quarantined").fetchone()[0], 1)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM command_results").fetchone()[0], 5)


if __name__ == "__main__":
    unittest.main()
