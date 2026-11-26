import unittest

from joinbench.contracts import inspect
from tests.support import BenchCase


class ContractTests(BenchCase):
    def decision(self, scan, name="hint"):
        return next(item for item in inspect(self.db, name)["decisions"] if item["scan"] == scan["event"])

    def publications(self, name="hint"):
        return [tuple(row) for row in self.db.execute("""
            SELECT kind,revision,replaces,watermark FROM publications WHERE contract=? ORDER BY publication
            """, (name,))]

    def test_grant_purpose_owner_and_install_boundary(self):
        self.lane()
        self.assertEqual(self.install()["reason"], "ungranted_contract")
        self.grant()
        self.assertEqual(self.install(owner="gate-controller")["reason"], "owner_required")
        self.assertEqual(self.install(version=1, starts=1)["reason"], "invalid_first_policy")
        self.assertEqual(self.install(low=1100, high=900)["reason"], "inverted_mass_range")
        self.assertEqual(self.install()["status"], "policy_installed")
        self.assertEqual(self.evaluate(owner="gate-controller")["reason"], "owner_required")
        self.assertEqual(self.evaluate()["changes"], {})
        self.event("scan", 1, 100)
        self.assertEqual(self.install(version=2, starts=100)["reason"], "policy_would_rebind_evidence")
        self.close(105)
        self.assertEqual(self.install(version=2, starts=105)["reason"], "policy_would_rebind_evidence")
        self.assertEqual(self.install(version=3, starts=106)["reason"], "policy_version_conflict")
        self.assertEqual(self.install(version=2, starts=106)["status"], "policy_installed")
        self.assertEqual([v["starts"] for v in inspect(self.db, "hint")["versions"]], [0, 106])

    def test_exact_join_key_inclusive_window_and_stable_nearest_tie(self):
        self.setup_hint(earlier=4, later=4)
        scan = self.event("scan", 1, 100)
        self.event("east", 3, 100, cargo="other")
        self.event("east", 4, 100, dock="D9")
        self.event("east", 5, 95)
        self.event("east", 6, 105)
        self.event("west", 2, 96, grams=1020)
        winner = self.event("east", 8, 96, grams=1110)
        self.event("east", 9, 104)
        self.lane(lane="annex")
        self.event("east", 1, 100, lane="annex")
        self.evaluate()
        result = self.decision(scan)["payload"]
        self.assertEqual(result["weight"], winner["event"])
        self.assertEqual(result["verdict"], "hold_weight")
        self.assertEqual(self.evaluate()["changes"], {"unchanged": 1})
        self.assertEqual(len(self.publications()), 1)

    def test_out_of_order_scan_reallocates_unfrozen_evidence(self):
        self.setup_hint()
        younger = self.event("scan", 3, 104)
        reading = self.event("east", 1, 103)
        self.evaluate()
        self.assertEqual(self.decision(younger)["payload"]["weight"], reading["event"])
        older = self.event("scan", 1, 100, at=2)
        result = self.evaluate()
        self.assertEqual(result["changes"], {"provisional": 2})
        self.assertEqual(self.decision(older)["payload"]["weight"], reading["event"])
        self.assertEqual(self.decision(younger)["payload"]["verdict"], "hold_missing")
        self.assertEqual(self.publications()[1:], [("retract", 1, 1, None), ("provisional", 1, None, None),
                                                   ("provisional", 2, 1, None)])
        self.close(114)
        self.evaluate()
        reservation = self.db.execute("SELECT scan,weight FROM reservations").fetchall()
        self.assertEqual([tuple(row) for row in reservation], [(older["event"], reading["event"])])

    def test_version_horizon_preserves_allocation_prefix_per_cargo_dock(self):
        self.setup_hint(earlier=10, later=20)
        older = self.event("scan", 1, 100)
        self.install(version=2, starts=103, earlier=15, later=0)
        younger = self.event("scan", 2, 105)
        unrelated = self.event("scan", 3, 105, cargo="unrelated")
        shared = self.event("east", 1, 92)
        self.event("east", 2, 105, cargo="unrelated")
        self.close(105)
        self.evaluate()
        self.assertEqual(self.decision(older)["payload"]["weight"], shared["event"])
        self.assertEqual(self.decision(younger)["phase"], "provisional")
        self.assertEqual(self.decision(younger)["payload"]["verdict"], "hold_missing")
        self.assertEqual(self.decision(unrelated)["phase"], "final")
        closer = self.event("east", 3, 106, at=6)
        self.evaluate()
        self.assertEqual(self.decision(older)["payload"]["weight"], closer["event"])
        self.assertEqual(self.decision(younger)["payload"]["weight"], shared["event"])
        self.close(120, at=7)
        self.evaluate()
        self.assertEqual((self.decision(older)["version"], self.decision(older)["phase"]), (1, "final"))
        self.assertEqual((self.decision(younger)["version"], self.decision(younger)["phase"]), (2, "final"))
        self.assertEqual(self.decision(unrelated)["final_watermark"], 105)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM reservations").fetchone()[0], 3)

    def test_horizon_is_inclusive_and_final_reservation_is_immutable(self):
        self.setup_hint(earlier=2, later=3)
        scan = self.event("scan", 1, 100)
        weight = self.event("east", 1, 103)
        self.close(102)
        self.evaluate()
        self.assertEqual(self.decision(scan)["phase"], "provisional")
        self.close(103, at=6)
        self.evaluate()
        self.assertEqual(self.publications(), [("provisional", 1, None, None), ("final", 2, 1, 103)])
        fixed = self.decision(scan)
        self.assertEqual(fixed["payload"]["weight"], weight["event"])
        self.assertEqual(self.event("west", 1, 102, at=7)["reason"], "watermark_closed")
        later = self.event("scan", 2, 104, at=7)
        self.close(107, at=8)
        self.evaluate()
        self.assertEqual(self.decision(scan), fixed)
        self.assertEqual(self.decision(later)["payload"]["verdict"], "hold_missing")

    def test_changed_payload_at_final_emits_retract_before_final(self):
        self.setup_hint(later=5)
        scan = self.event("scan", 1, 100)
        self.evaluate()
        self.assertEqual(self.decision(scan)["payload"]["verdict"], "hold_missing")
        self.event("east", 1, 105, at=4, grams=900)
        self.close(105)
        self.evaluate()
        self.assertEqual(self.publications(), [("provisional", 1, None, None), ("retract", 1, 1, None),
                                               ("final", 2, 1, 105)])
        self.assertEqual(self.decision(scan)["payload"]["verdict"], "matched")

    def test_closed_independent_gate_holds_missing_and_out_of_band(self):
        self.lane()
        self.grant("gate", "warden", "gate_permit")
        self.install("gate", "warden", low=1000, high=1000)
        scans = [self.event("scan", i, 100, cargo=cargo) for i, cargo in enumerate(("missing", "heavy", "pass"), 1)]
        self.event("east", 1, 101, cargo="heavy", grams=1001)
        self.event("east", 2, 101, cargo="pass", grams=1000)
        self.close(110)
        self.assertEqual(self.evaluate("gate", "warden")["changes"], {"final": 3})
        outcomes = [self.decision(scan, "gate")["payload"]["verdict"] for scan in scans]
        self.assertEqual(outcomes, ["hold_missing", "hold_weight", "matched"])


if __name__ == "__main__":
    unittest.main()
