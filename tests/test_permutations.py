"""Replay admissible delivery orders with the same terminal evidence set."""
import random
import unittest

from joinbench.contracts import inspect
from joinbench.store import apply_all, connect, execute
from tests.support import command, fixture


class ArrivalPermutationTests(unittest.TestCase):
    def resolved(self, order):
        with connect(":memory:") as db:
            apply_all(db, fixture()[:5])
            for at, (source, sequence, event_time, cargo, grams) in enumerate(order, 1):
                result = execute(db, command(f"event-{at}", "producer", "event", lane="refrigerated", producer=source,
                                             epoch=1, sequence=sequence, time=event_time, cargo=cargo, dock="D2",
                                             at=at, grams=grams))
                self.assertEqual(result["status"], "event_accepted")
                execute(db, command(f"hint-{at}", "contract", "evaluate", contract="dock-advice", actor="dock-chief"))
                execute(db, command(f"gate-{at}", "contract", "evaluate", contract="gate-clearance",
                                    actor="gate-controller"))
            apply_all(db, [
                command("scan-close", "producer", "progress", lane="refrigerated", producer="handheld", epoch=1,
                        at=20, through=113),
                command("east-close", "producer", "progress", lane="refrigerated", producer="east-scale", epoch=1,
                        at=20, through=113),
                command("advance-close", "producer", "advance", lane="refrigerated", at=20),
                command("hint-close", "contract", "evaluate", contract="dock-advice", actor="dock-chief"),
                command("gate-close", "contract", "evaluate", contract="gate-clearance", actor="gate-controller"),
            ])
            proofs = {}
            for key in ("dock-advice", "gate-clearance"):
                decisions = inspect(db, key)["decisions"]
                self.assertTrue(all(item["phase"] == "final" and item["final_watermark"] == 113 for item in decisions))
                proofs[key] = {item["scan"]: item["payload"] for item in decisions}
            reservations = tuple(tuple(row) for row in db.execute(
                "SELECT contract, scan, weight FROM reservations ORDER BY contract,scan"))
            return proofs, reservations

    def test_admissible_arrival_permutations_converge_to_same_final_allocations(self):
        evidence = [
            ("handheld", 1, 100, "crate-7", None),
            ("handheld", 2, 104, "crate-7", None),
            ("handheld", 3, 108, "crate-9", None),
            ("east-scale", 1, 96, "crate-7", 1020),
            ("west-scale", 1, 102, "crate-7", 980),
            ("east-scale", 2, 109, "crate-9", 1300),
        ]
        proofs, reservations = self.resolved(evidence)
        self.assertEqual([proofs["dock-advice"][f"refrigerated:handheld:1:{i}"]["verdict"] for i in (1, 2, 3)],
                         ["matched", "hold_missing", "hold_weight"])
        self.assertEqual([proofs["gate-clearance"][f"refrigerated:handheld:1:{i}"]["verdict"] for i in (1, 2, 3)],
                         ["hold_ambiguous", "matched", "hold_weight"])
        rng = random.Random(20261126)
        for _ in range(12):
            rng.shuffle(evidence)
            with self.subTest(order=[(item[0], item[1]) for item in evidence]):
                self.assertEqual(self.resolved(evidence), (proofs, reservations))


if __name__ == "__main__":
    unittest.main()
