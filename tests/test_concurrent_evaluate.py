"""Concurrent evaluation: read-only investigations interleave with independent writes.

These tests use two real SQLite connections over a WAL file and finite threading
barriers. No external services are involved. The producer, contract and delivery
commands are the original joinbench handlers driven through store.execute.
"""
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from joinbench.store import audit, connect, execute
from tests.support import command


class ConcurrentEvaluateCase(unittest.TestCase):
    def setUp(self):
        # A file database is required: the interleaving guarantees rely on WAL
        # snapshot semantics across two distinct connections.
        self.tmp = tempfile.TemporaryDirectory(prefix="joinbench-conc-")
        self.addCleanup(self.tmp.cleanup)
        self.db_path = Path(self.tmp.name) / "dock.sqlite"
        connection = connect(self.db_path)
        self.db = connection.__enter__()
        self.addCleanup(connection.__exit__, None, None, None)
        self.counter = 0

    # ------------------------------------------------------------------ helpers
    def op(self, system, action, **data):
        self.counter += 1
        return execute(self.db, command(f"op-{self.counter}", system, action, **data))

    def producer(self, action, **data):
        return self.op("producer", action, lane="lane", **data)

    def event(self, producer, sequence, time, at, cargo, dock, grams=None):
        if producer != "scan" and grams is None:
            grams = 1000
        return self.producer("event", producer=producer, epoch=1, sequence=sequence, time=time, at=at,
                             cargo=cargo, dock=dock, grams=grams)

    def progress(self, producer, through, at):
        return self.producer("progress", producer=producer, epoch=1, at=at, through=through)

    def advance(self, at):
        return self.producer("advance", at=at)

    def grant_install(self, name, owner, purpose, earlier=10, later=5, low=900, high=1100):
        self.op("contract", "grant", grant=f"grant-{name}", lane="lane", owner=owner, purpose=purpose,
                contract=name)
        self.op("contract", "install", contract=name, actor=owner, version=1, starts=0, earlier=earlier,
                later=later, min_grams=low, max_grams=high)

    def evaluate(self, conn, operation_id, name, owner):
        return execute(conn, command(operation_id, "contract", "evaluate", contract=name, actor=owner))

    def open_lane(self, disorder=1000, idle_after=10000):
        # Generous disorder keeps every test event admissible; large idle_after keeps
        # producers active until a test closes the watermark explicitly.
        self.producer("create", at=0, roster=[
            {"producer": "scan", "role": "scan", "disorder": disorder, "idle_after": idle_after},
            {"producer": "east", "role": "weigh", "disorder": disorder, "idle_after": idle_after},
            {"producer": "west", "role": "weigh", "disorder": disorder, "idle_after": idle_after},
        ])

    def close_watermark(self, through, at):
        for producer in ("scan", "east", "west"):
            self.progress(producer, through, at)
        return self.advance(at)["frontier"]

    def paused_evaluation(self, operation_id, name, owner):
        """Start an evaluation that parks after its plan is frozen, off-thread.

        Two store seams coordinate it: RUN_REGISTERED publishes the allocated run
        sequence, and INVESTIGATION_BARRIER (filtered to that sequence) blocks the
        worker on a ``reached`` event until the test calls ``release``. Matching the
        specific run sequence means a concurrent evaluation of the same contract is
        never caught. Returns a handle with .thread, .box, .reached, .release, .seq.
        """
        box, state = {}, {"seq": None}
        reached, release = threading.Event(), threading.Event()

        def worker():
            def on_registered(seq, contract):
                if contract == name:
                    state["seq"] = seq

            def on_barrier(contract, seq):
                if seq == state["seq"]:
                    reached.set()
                    release.wait(timeout=20)

            with connect(self.db_path) as conn, \
                    patch("joinbench.store.RUN_REGISTERED", side_effect=on_registered), \
                    patch("joinbench.contracts.INVESTIGATION_BARRIER", side_effect=on_barrier):
                try:
                    box["value"] = self.evaluate(conn, operation_id, name, owner)
                except BaseException as error:  # noqa: BLE001 - surfaced to assertions
                    box["error"] = error

        thread = threading.Thread(target=worker)
        thread.start()

        class Handle:
            pass

        handle = Handle()
        handle.thread, handle.box, handle.reached, handle.release = thread, box, reached, release
        handle.seq = lambda: state["seq"]
        return handle

    def run_seq(self, operation_id):
        row = self.db.execute("SELECT seq FROM command_journal WHERE op=?", (operation_id,)).fetchone()
        return None if row is None else row["seq"]

    def wait_until(self, predicate, timeout=5):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return
            time.sleep(0.02)
        self.fail("condition was not reached before timeout")


class InvestigationInterleavesWritesTests(ConcurrentEvaluateCase):
    def make_scenario(self):
        self.open_lane()
        self.grant_install("gate", "warden", "gate_permit")  # gate window [90, 105]
        # An independent box that is fully finalized up front; only its ACK is held.
        self.event("scan", 9, 90, at=1, cargo="boxX", dock="D9")
        self.event("east", 9, 90, at=1, cargo="boxX", dock="D9", grams=1000)
        self.assertEqual(self.close_watermark(95, at=2), 95)
        self.op("delivery", "create", route="ledger", contract="gate", actor="warden", mode="final",
                lease_ticks=1000, retry_ticks=10, max_attempts=3)
        self.assertEqual(self.evaluate(self.db, "x-final", "gate", "warden")["status"], "evaluated")
        self.x_scan = "lane:scan:1:9"
        self.assertEqual(self.db.execute(
            "SELECT phase FROM decisions WHERE contract='gate' AND scan=?",
            (self.x_scan,)).fetchone()[0], "final")
        # Scan A at 100 with its unique weight ticket at 100, watermark advanced to 105.
        self.event("scan", 1, 100, at=3, cargo="boxA", dock="D1")
        self.event("east", 1, 100, at=3, cargo="boxA", dock="D1", grams=1000)
        self.assertEqual(self.close_watermark(105, at=4), 105)

    def test_paused_investigation_allows_ingress_and_independent_ack_then_publishes_only_frozen_a(self):
        self.make_scenario()
        # E1 is the first evaluation that touches A, so it has real work and reaches
        # the frozen-snapshot barrier with A fully gathered but not yet published.
        paused = self.paused_evaluation("e1", "gate", "warden")
        self.assertTrue(paused.reached.wait(timeout=10))  # frozen in its read-only snapshot.
        e1_seq = paused.seq()
        self.assertIsNotNone(e1_seq)

        with connect(self.db_path) as other:
            # B is admitted through the original ingress handlers on a second connection.
            self.assertEqual(execute(other, command("b-scan", "producer", "event", lane="lane", producer="scan",
                                                    epoch=1, sequence=2, time=106, at=5, cargo="boxB", dock="D1",
                                                    grams=None))["status"], "event_accepted")
            self.assertEqual(execute(other, command("b-weight", "producer", "event", lane="lane", producer="east",
                                                    epoch=1, sequence=2, time=106, at=5, cargo="boxB", dock="D1",
                                                    grams=1000))["status"], "event_accepted")
            for producer in ("scan", "east", "west"):
                self.assertEqual(execute(other, command(f"b-prog-{producer}", "producer", "progress",
                                                        lane="lane", producer=producer, epoch=1, at=6,
                                                        through=111))["status"], "coverage_promised")
            self.assertEqual(execute(other, command("b-advance", "producer", "advance", lane="lane",
                                                    at=6))["frontier"], 111)
            # The independent box X is physically issued via the original delivery path;
            # only its ACK is held while E1 stays paused.
            self.assertEqual(execute(other, command("x-sync", "delivery", "sync", route="ledger",
                                                    limit=100))["status"], "synced")
            lease = execute(other, command("x-claim", "delivery", "claim", route="ledger", worker="w-x", at=7))
            self.assertEqual(lease["status"], "leased")
            self.assertEqual(lease["scan"], self.x_scan)
            applied = execute(other, command("x-accept", "delivery", "accept", route="ledger", worker="w-x",
                                             publication=lease["publication"], attempt=lease["attempt"], at=7))
            self.assertEqual(applied["action"], "issue_gate_permit")
            self.lease = lease

        paused.release.set()  # release E1
        paused.thread.join(timeout=15)
        box = paused.box
        self.assertNotIn("error", box, box.get("error"))
        e1 = box["value"]
        self.assertEqual(e1["status"], "evaluated")
        # E1's snapshot horizon predates every B command.
        self.assertLess(e1["read_horizon"], self.run_seq("b-scan"))
        scans = {row["scan"]: row["phase"] for row in self.db.execute(
            "SELECT scan,phase FROM decisions WHERE contract='gate'")}
        self.assertNotIn("lane:scan:1:2", scans, "paused evaluation must not publish the unseen B")
        self.assertEqual(scans["lane:scan:1:1"], "final")
        self.assertEqual(scans[self.x_scan], "final")

        # A real successor evaluation against watermark 111 completes B.
        successor = self.evaluate(self.db, "e2", "gate", "warden")
        self.assertEqual(successor["status"], "evaluated")
        b = self.db.execute(
            "SELECT phase,payload FROM decisions WHERE contract='gate' AND scan='lane:scan:1:2'").fetchone()
        self.assertEqual(b["phase"], "final")
        self.assertIn('"verdict":"matched"', b["payload"])

        # The independent ACK survives and can now be confirmed; it is never rolled back.
        with connect(self.db_path) as other:
            ack = execute(other, command("x-ack", "delivery", "ack", route="ledger", worker="w-x",
                                         publication=self.lease["publication"], attempt=self.lease["attempt"],
                                         at=8))
            self.assertEqual(ack["status"], "acked")
            self.assertEqual(other.execute(
                "SELECT COUNT(*) FROM sink_receipts WHERE route='ledger'").fetchone()[0], 1)
            self.assertEqual(other.execute(
                "SELECT state FROM intents WHERE route='ledger' AND publication=?",
                (self.lease["publication"],)).fetchone()[0], "acked")
        self.assertTrue(audit(self.db)["verified"], audit(self.db)["differences"])

    def test_control_low_watermark_keeps_a_open_and_late_ticket_can_change_its_candidate(self):
        # The watermark stops at 95: above any admissible late reading, yet below A's
        # window end 105, so A has gathered its one ticket but cannot be finalized.
        self.open_lane(disorder=1000)
        self.grant_install("gate", "warden", "gate_permit")
        self.event("scan", 1, 100, at=1, cargo="boxA", dock="D1")
        self.event("east", 1, 100, at=1, cargo="boxA", dock="D1", grams=1000)
        self.assertEqual(self.close_watermark(95, at=2), 95)

        paused = self.paused_evaluation("e1", "gate", "warden")
        self.assertTrue(paused.reached.wait(timeout=10))
        self.assertIsNotNone(paused.seq())
        try:
            with connect(self.db_path) as other:
                # A legal in-window ticket at 96 (above watermark 95) would make the gate
                # ambiguous, but it lands after E1's snapshot and cannot justify issuance.
                self.assertEqual(execute(other, command("late-weight", "producer", "event", lane="lane",
                                                        producer="west", epoch=1, sequence=1, time=96, at=5,
                                                        cargo="boxA", dock="D1", grams=1000))["status"],
                                 "event_accepted")
        finally:
            paused.release.set()
            paused.thread.join(timeout=15)
        box = paused.box
        self.assertNotIn("error", box, box.get("error"))
        a = self.db.execute(
            "SELECT phase,payload FROM decisions WHERE contract='gate' AND scan='lane:scan:1:1'").fetchone()
        self.assertEqual(a["phase"], "provisional", "a query that merely started cannot be grounds to issue")
        e1_seq = self.run_seq("e1")
        read_weights = {row["event_id"] for row in self.db.execute(
            "SELECT event_id FROM evaluation_reads WHERE seq=? AND kind='weight'", (e1_seq,))}
        self.assertIn("lane:east:1:1", read_weights)
        self.assertNotIn("lane:west:1:1", read_weights)

        # The successor sees both candidates and must hold the ambiguous gate.
        self.assertEqual(self.evaluate(self.db, "e2", "gate", "warden")["status"], "evaluated")
        a2 = self.db.execute(
            "SELECT phase,payload FROM decisions WHERE contract='gate' AND scan='lane:scan:1:1'").fetchone()
        self.assertEqual(a2["phase"], "provisional")
        self.assertIn('"verdict":"hold_ambiguous"', a2["payload"])
        self.assertTrue(audit(self.db)["verified"], audit(self.db)["differences"])


class SameGroupScopeTests(ConcurrentEvaluateCase):
    def make_group_scenario(self):
        self.open_lane()
        self.grant_install("gate", "warden", "gate_permit", earlier=10, later=5)  # A window [90,105]
        self.event("scan", 1, 100, at=1, cargo="box", dock="D1")
        # Weight 100 is proven for A; it will also fall inside B's window [96,111].
        self.event("east", 1, 100, at=1, cargo="box", dock="D1", grams=1000)
        self.assertEqual(self.close_watermark(105, at=2), 105)
        self.op("delivery", "create", route="ledger", contract="gate", actor="warden", mode="final",
                lease_ticks=1000, retry_ticks=10, max_attempts=3)

    def test_old_run_keeps_proven_weight_and_newer_run_delivers_conflict_free_prefix(self):
        self.make_group_scenario()
        # E1 (older work) starts for A and pauses before finishing its investigation.
        paused1 = self.paused_evaluation("e1", "gate", "warden")
        self.assertTrue(paused1.reached.wait(timeout=10))  # E1 holds the scope, mid-investigation.
        self.assertIsNotNone(paused1.seq())

        with connect(self.db_path) as other:
            # B is admitted and the watermark reaches 111 while E1 is still paused.
            self.assertEqual(execute(other, command("b-scan", "producer", "event", lane="lane", producer="scan",
                                                    epoch=1, sequence=2, time=106, at=5, cargo="box", dock="D1",
                                                    grams=None))["status"], "event_accepted")
            self.assertEqual(execute(other, command("b-weight", "producer", "event", lane="lane", producer="east",
                                                    epoch=1, sequence=2, time=106, at=5, cargo="box", dock="D1",
                                                    grams=1000))["status"], "event_accepted")
            for producer in ("scan", "east", "west"):
                execute(other, command(f"b-prog-{producer}", "producer", "progress", lane="lane",
                                       producer=producer, epoch=1, at=6, through=111))
            self.assertEqual(execute(other, command("b-advance", "producer", "advance", lane="lane",
                                                    at=6))["frontier"], 111)

            # E2 is the newer evaluation over the same group. It must wait on the
            # identifiable same-group scope rather than bypass the older run.
            box2 = {}

            def worker2():
                # Its own connection: SQLite connections are not shareable across threads.
                with connect(self.db_path) as conn2:
                    try:
                        box2["value"] = self.evaluate(conn2, "e2", "gate", "warden")
                    except BaseException as error:  # noqa: BLE001
                        box2["error"] = error

            thread2 = threading.Thread(target=worker2)
            thread2.start()
            # E2 registers its run, then blocks in phase 3 waiting for E1's scope. The
            # worker owns conn2, so observe it through a dedicated third connection.
            with connect(self.db_path) as watch:
                def e2_state():
                    row = watch.execute("""
                        SELECT r.state FROM evaluation_runs r JOIN command_journal j ON j.seq=r.seq
                        WHERE j.op='e2'
                        """).fetchone()
                    return None if row is None else row["state"]

                self.wait_until(lambda: "value" not in box2 and "error" not in box2
                                and e2_state() == "gathering")
                # While E2 waits, independent reads keep moving and no database-wide
                # write lock is held by the paused investigation.
                self.assertTrue(watch.execute("SELECT 1 AS ok").fetchone()["ok"])
                # E2's run exists but owns no scope while blocked behind E1.
                self.assertEqual(watch.execute(
                    "SELECT COUNT(*) FROM evaluation_scopes WHERE owner_seq="
                    "(SELECT seq FROM command_journal WHERE op='e2')").fetchone()[0], 0)

        # E1 resumes and publishes only what its own snapshot proved: final A, no B.
        paused1.release.set()
        paused1.thread.join(timeout=15)
        thread2.join(timeout=15)
        box1 = paused1.box
        self.assertNotIn("error", box1, box1.get("error"))
        self.assertNotIn("error", box2, box2.get("error"))
        a = self.db.execute(
            "SELECT phase,payload FROM decisions WHERE contract='gate' AND scan='lane:scan:1:1'").fetchone()
        self.assertEqual(a["phase"], "final")
        self.assertIn('"weight":"lane:east:1:1"', a["payload"])
        # The newer run, once it wins the same-group scope after E1, may deliver the
        # conflict-free prefix: it never re-issues A but it can finalize B. The hard
        # guarantee is that B cannot take weight 100 already proven and reserved by A.
        reservations = {row["scan"]: row["weight"] for row in self.db.execute(
            "SELECT scan,weight FROM reservations WHERE contract='gate'")}
        self.assertEqual(reservations["lane:scan:1:1"], "lane:east:1:1")
        # A appears exactly once across the whole publication history.
        self.assertEqual(self.db.execute(
            "SELECT COUNT(*) FROM publications WHERE contract='gate' AND scan='lane:scan:1:1'").fetchone()[0], 1)
        if "lane:scan:1:2" in reservations:
            # If the unblocked newer run already closed B, it was forced onto weight 106.
            self.assertEqual(reservations["lane:scan:1:2"], "lane:east:1:2")
        else:
            # Otherwise a genuine successor run closes B under the same constraint.
            self.assertEqual(self.evaluate(self.db, "e3", "gate", "warden")["status"], "evaluated")
            reservations = {row["scan"]: row["weight"] for row in self.db.execute(
                "SELECT scan,weight FROM reservations WHERE contract='gate'")}
            self.assertEqual(reservations["lane:scan:1:2"], "lane:east:1:2")
        self.assertEqual(reservations["lane:scan:1:1"], "lane:east:1:1")

        # Delivery order: A's real receipt completes first; B then issues its permit.
        with connect(self.db_path) as conn:
            execute(conn, command("sync", "delivery", "sync", route="ledger", limit=100))
            first = execute(conn, command("claim-a", "delivery", "claim", route="ledger", worker="w", at=10))
            self.assertEqual(first["scan"], "lane:scan:1:1")
            self.assertEqual(execute(conn, command("accept-a", "delivery", "accept", route="ledger", worker="w",
                                                   publication=first["publication"], attempt=first["attempt"],
                                                   at=10))["action"], "issue_gate_permit")
            self.assertEqual(execute(conn, command("ack-a", "delivery", "ack", route="ledger", worker="w",
                                                   publication=first["publication"], attempt=first["attempt"],
                                                   at=10))["status"], "acked")
            second = execute(conn, command("claim-b", "delivery", "claim", route="ledger", worker="w", at=11))
            self.assertEqual(second["scan"], "lane:scan:1:2")
            self.assertEqual(execute(conn, command("accept-b", "delivery", "accept", route="ledger", worker="w",
                                                   publication=second["publication"], attempt=second["attempt"],
                                                   at=11))["action"], "issue_gate_permit")
            self.assertEqual(execute(conn, command("ack-b", "delivery", "ack", route="ledger", worker="w",
                                                   publication=second["publication"], attempt=second["attempt"],
                                                   at=11))["status"], "acked")
            self.assertEqual([row["scan"] for row in conn.execute(
                "SELECT scan FROM sink_records WHERE route='ledger' ORDER BY revision")],
                ["lane:scan:1:1", "lane:scan:1:2"])

        # Reopening the older request never re-issues A, recomputes B under it, or
        # rewrites consumed publications: it returns the stored result.
        reopened = self.evaluate(self.db, "e1", "gate", "warden")
        self.assertTrue(reopened["replayed"])
        publication_count = self.db.execute(
            "SELECT COUNT(*) FROM publications WHERE contract='gate'").fetchone()[0]
        self.assertEqual(publication_count, 2)
        self.assertTrue(audit(self.db)["verified"], audit(self.db)["differences"])


class AuditReadSetTests(ConcurrentEvaluateCase):
    def test_reads_before_watermark_change_are_distinguishable_from_later_writes(self):
        self.open_lane()
        self.grant_install("gate", "warden", "gate_permit")
        self.event("scan", 1, 100, at=1, cargo="boxA", dock="D1")
        self.event("east", 1, 100, at=1, cargo="boxA", dock="D1", grams=1000)
        self.assertEqual(self.close_watermark(105, at=2), 105)
        e1 = self.evaluate(self.db, "e1", "gate", "warden")
        e1_seq = self.run_seq("e1")
        # Every evidence row E1 read was admitted no later than its own journal seq.
        self.assertEqual(self.db.execute(
            "SELECT COUNT(*) FROM evaluation_reads WHERE seq=? AND COALESCE(accepted_seq,0)>?",
            (e1_seq, e1_seq)).fetchone()[0], 0)

        # A later write: new evidence, a watermark move from 105 to 111, then another run.
        self.event("scan", 2, 106, at=5, cargo="boxB", dock="D1")
        self.event("east", 2, 106, at=5, cargo="boxB", dock="D1", grams=1000)
        self.assertEqual(self.close_watermark(111, at=6), 111)
        self.evaluate(self.db, "e2", "gate", "warden")
        e2_seq = self.run_seq("e2")
        # B appears in the second run's read set but never in the first run's.
        self.assertIsNotNone(self.db.execute(
            "SELECT 1 FROM evaluation_reads WHERE seq=? AND event_id='lane:scan:1:2'", (e2_seq,)).fetchone())
        self.assertIsNone(self.db.execute(
            "SELECT 1 FROM evaluation_reads WHERE seq=? AND event_id='lane:scan:1:2'", (e1_seq,)).fetchone())
        # The first run's horizon predates the B commands, which is why replaying the
        # journal in order cannot make E1 produce B.
        b_admitted = self.db.execute(
            "SELECT accepted_seq FROM events WHERE event_id='lane:scan:1:2'").fetchone()[0]
        self.assertLess(e1["read_horizon"], b_admitted)
        self.assertGreaterEqual(e2_seq, b_admitted)
        # Reads, later writes and final publication order all survive empty-DB replay.
        self.assertTrue(audit(self.db)["verified"], audit(self.db)["differences"])
        self.assertEqual(self.db.execute(
            "SELECT COUNT(*) FROM publications WHERE contract='gate' AND kind='final'").fetchone()[0], 2)


if __name__ == "__main__":
    unittest.main()
