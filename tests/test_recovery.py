from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import threading
import unittest
from unittest.mock import patch

from joinbench import contracts
from joinbench.model import Refused, encode
from joinbench.store import apply_all, audit, connect, execute, raw_inputs, replay, snapshot
from tests.support import command, fixture


ROOT = Path(__file__).resolve().parents[1]


class DiskTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory(prefix="joinbench-test-")
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.database = self.root / "dock.sqlite"

    def cli(self, *args, db=None, status=0):
        result = subprocess.run([sys.executable, "-B", "-m", "joinbench", "--db", str(db or self.database), *args],
                                cwd=ROOT, capture_output=True, text=True, encoding="utf-8", timeout=20)
        self.assertEqual(result.returncode, status, result.stderr or result.stdout)
        return result.stdout

    def stage(self, name, commands, db=None):
        source = self.root / f"{name}.jsonl"
        source.write_text("".join(encode(item) + "\n" for item in commands), encoding="utf-8")
        return {item["op"]: item for item in json.loads(self.cli("apply", str(source), db=db))}

    def test_idle_close_quarantines_resume_and_disjoint_authorities_commit_different_actions(self):
        commands = fixture()
        stop = next(i for i, item in enumerate(commands) if item["op"] == "close-through-105")
        self.stage("before-watermark", commands[:stop])
        # A gate comparison exists, but its final-only route has no right to act yet.
        before = json.loads(self.cli("contract", "show", "gate-clearance"))["decisions"][0]
        self.assertEqual((before["phase"], before["payload"]["verdict"]), ("provisional", "hold_ambiguous"))
        self.assertEqual(json.loads(self.cli("delivery", "show", "gate-ledger"))["sink"], [])
        finish = next(i for i, item in enumerate(commands) if item["op"] == "ack-record") + 1
        later = self.stage("finalize", commands[stop:finish])
        self.assertEqual(later["close-through-105"]["idle"], ["west-scale"])
        self.assertEqual(later["close-through-105"]["frontier"], 105)
        self.assertEqual(later["resumed-too-late"]["reason"], "watermark_closed")
        self.assertEqual(later["hint-end"]["changes"], {"final": 1})
        self.assertEqual(later["gate-end"]["changes"], {"final": 1})
        self.assertEqual(later["apply-gate-hold"]["action"], "hold_at_gate")
        self.assertEqual(later["apply-record"]["action"], "stage_at_dock")
        gate = json.loads(self.cli("delivery", "show", "gate-ledger"))
        archive = json.loads(self.cli("delivery", "show", "dock-record"))
        radio = json.loads(self.cli("delivery", "show", "dock-radio"))
        self.assertEqual((gate["sink"][0]["scan"], gate["sink"][0]["phase"]), (before["scan"], "final"))
        self.assertEqual(archive["sink"][0]["scan"], before["scan"])
        self.assertEqual(radio["sink"][0]["action"], "withdraw_hint")
        self.assertEqual([intent["state"] for intent in radio["intents"]], ["acked", "parked", "ready", "ready"])
        self.assertEqual([intent["state"] for intent in gate["intents"]], ["acked"])
        self.assertEqual(later["sync-gate-final"]["intents"], [8])
        self.assertTrue(json.loads(self.cli("audit"))["verified"])

    def test_process_restarts_after_sink_commit_and_recovers_from_raw_input(self):
        commands = fixture()
        stop = next(i for i, item in enumerate(commands) if item["op"] == "apply-withdrawal") + 1
        self.stage("through-sink-commit", commands[:stop])
        with connect(self.database) as db:
            self.assertEqual(db.execute("SELECT result FROM attempts WHERE publication=3").fetchone()[0], "open")
            self.assertEqual(db.execute("SELECT applied_attempt FROM sink_receipts WHERE publication=3").fetchone()[0], 1)
        radio_before = json.loads(self.cli("delivery", "show", "dock-radio"))
        self.assertEqual(radio_before["sink"][0]["phase"], "withdrawn")
        self.assertEqual(radio_before["intents"][1]["state"], "leased")
        # The previous process has exited without acknowledging the persisted sink receipt.
        results = self.stage("resume", commands[stop:])
        self.assertEqual(results["expire-withdrawal"]["expired"], 1)
        self.assertEqual(results["ack-from-old-lease"]["reason"], "lease_fenced")
        self.assertEqual(results["dedup-withdrawal"]["status"], "already_applied")
        self.assertEqual(results["apply-final-hint"]["action"], "stage_at_dock")
        radio_after = json.loads(self.cli("delivery", "show", "dock-radio"))
        self.assertEqual(radio_after["sink"][0]["phase"], "final")
        self.assertEqual(radio_after["sink"][0]["payload"]["weight"], "refrigerated:west-scale:1:1")
        self.assertEqual([item["state"] for item in radio_after["intents"]], ["acked"] * 4)
        source_audit = json.loads(self.cli("audit"))
        replayed = self.root / "from-journal.sqlite"
        report = json.loads(self.cli("replay", "--target", str(replayed)))
        self.assertEqual(source_audit["state_digest"], report["state_digest"])
        self.assertEqual(json.loads(self.cli("delivery", "show", "dock-radio", db=replayed)), radio_after)
        self.assertEqual(source_audit, json.loads(self.cli("audit", db=replayed)))
        replayed_raw = self.root / "from-export.sqlite"
        self.stage("export", [json.loads(line) for line in self.cli("export").splitlines()], db=replayed_raw)
        self.assertEqual(source_audit, json.loads(self.cli("audit", db=replayed_raw)))
        with connect(replayed) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM sink_receipts WHERE publication=3").fetchone()[0], 1)

    def test_audit_detects_materialization_loss_and_replay_has_no_cached_result_dependency(self):
        self.cli("demo")
        original = json.loads(self.cli("audit"))
        db = sqlite3.connect(self.database)
        try:
            with db:
                db.execute("DELETE FROM sink_records WHERE route='dock-record'")
                db.execute("DELETE FROM command_results WHERE seq=1")
        finally:
            db.close()
        detected = json.loads(self.cli("audit", status=1))
        self.assertFalse(detected["verified"])
        self.assertEqual(detected["differences"], ["command_results", "sink_records"])
        self.assertEqual(detected["state_digest"], original["state_digest"])
        target = self.root / "repaired.sqlite"
        self.cli("replay", "--target", str(target))
        self.assertEqual(json.loads(self.cli("audit", db=target)), original)
        self.cli("replay", "--target", str(target), status=2)
        self.cli("replay", "--target", str(self.database), status=2)
        self.assertEqual(json.loads(self.cli("audit", db=target)), original)

    def test_crash_during_publish_abandons_the_registered_run_and_same_op_finishes_it(self):
        commands = fixture()
        stop = next(i for i, item in enumerate(commands) if item["op"] == "hint-changed")
        with connect(self.database) as db:
            apply_all(db, commands[:stop])
            baseline, journal = snapshot(db), raw_inputs(db)
            publish = contracts.publish

            def interrupted(*args):
                publish(*args)
                if args[5] == "retract":
                    raise RuntimeError("injected interruption after writing withdrawal")

            with patch("joinbench.contracts.publish", side_effect=interrupted):
                with self.assertRaisesRegex(RuntimeError, "interruption"):
                    execute(db, commands[stop])
        with connect(self.database) as db:
            # The multi-phase command was journaled before its snapshot opened, but
            # the publish transaction rolled back: no partial feed and no held scope.
            self.assertEqual(snapshot(db)["publications"], baseline["publications"])
            self.assertEqual(snapshot(db)["evaluation_scopes"], [])
            run = db.execute("SELECT state FROM evaluation_runs WHERE seq=(SELECT seq FROM command_journal "
                             "WHERE op='hint-changed')").fetchone()
            self.assertEqual(run["state"], "abandoned")
            self.assertIsNone(db.execute(
                "SELECT 1 FROM command_results WHERE seq=(SELECT seq FROM command_journal WHERE op='hint-changed')"
            ).fetchone())
            # The registered command is part of the durable journal and stays ordered.
            self.assertEqual(len(raw_inputs(db)), len(journal) + 1)
            # Retrying the same operation id reclaims the abandoned run and completes it.
            result = execute(db, commands[stop])
            self.assertEqual(result["changes"], {"provisional": 1})
            repeated = execute(db, commands[stop])
            self.assertEqual(repeated, result | {"replayed": True})
            publications = db.execute("SELECT kind FROM publications WHERE contract='dock-advice' ORDER BY publication")
            self.assertEqual([row[0] for row in publications], ["provisional", "retract", "provisional"])
            self.assertTrue(audit(db)["verified"])

    def test_sink_write_and_receipt_abort_together_and_can_retry_same_input(self):
        commands = fixture()
        stop = next(i for i, item in enumerate(commands) if item["op"] == "apply-withdrawal")
        with connect(self.database) as db:
            apply_all(db, commands[:stop])
            db.execute("""
                CREATE TRIGGER interrupt_receipt BEFORE INSERT ON sink_receipts
                BEGIN SELECT RAISE(ABORT, 'sink write interrupted'); END
                """)
            with self.assertRaisesRegex(sqlite3.IntegrityError, "sink write interrupted"):
                execute(db, commands[stop])
        with connect(self.database) as db:
            self.assertEqual(db.execute("SELECT phase FROM sink_records").fetchone()[0], "provisional")
            self.assertNotIn(commands[stop], raw_inputs(db))
            self.assertIsNone(db.execute("SELECT 1 FROM sink_receipts WHERE publication=3").fetchone())
            db.execute("DROP TRIGGER interrupt_receipt")
            self.assertEqual(execute(db, commands[stop])["action"], "withdraw_hint")
            self.assertTrue(audit(db)["verified"])

    def test_concurrent_commands_clear_once_and_conflicting_id_cannot_replace_raw(self):
        commands = fixture()
        with connect(self.database) as db:
            apply_all(db, commands[:9])
        barrier = threading.Barrier(2, timeout=10)

        def writer():
            with connect(self.database) as db:
                barrier.wait()
                return execute(db, commands[9])

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = [future.result(timeout=20) for future in [pool.submit(writer), pool.submit(writer)]]
        self.assertEqual({item["replayed"] for item in results}, {True, False})
        self.assertEqual({item["seq"] for item in results}, {10})
        with connect(self.database) as db:
            altered = commands[9] | {"data": commands[9]["data"] | {"time": 200}}
            with self.assertRaisesRegex(Refused, commands[9]["op"]):
                execute(db, altered)
            self.assertEqual(raw_inputs(db)[-1], commands[9])
            self.assertEqual(db.execute("SELECT COUNT(*) FROM events").fetchone()[0], 1)
            self.assertTrue(audit(db)["verified"])

    def test_validation_preserves_clock_and_audit_replays_refusal(self):
        with connect(self.database) as db:
            execute(db, fixture()[0])
            invalid = command("invalid-through", "producer", "progress", lane="refrigerated",
                              producer="east-scale", epoch=1, at=9, through=-1)
            refused = execute(db, invalid)
            self.assertEqual(refused["status"], "refused")
            self.assertEqual(execute(db, invalid), refused | {"replayed": True})
            self.assertEqual(db.execute("SELECT tick FROM lanes").fetchone()[0], 0)
            target = self.root / "new.sqlite"
            replay(db, target)
        with connect(target) as db:
            self.assertEqual(execute(db, invalid), refused | {"replayed": True})
            self.assertIn(invalid, raw_inputs(db))

    def test_read_only_evidence_views_trace_the_durable_boundary_and_retried_withdrawal(self):
        self.cli("demo")
        history = json.loads(self.cli("producer", "history", "refrigerated", "--limit", "1"))
        first = history["records"][0]
        self.assertEqual((first["kind"], first["frontier"], first["idle_producers"]), ("watermark", 105, ["west-scale"]))
        suffix = json.loads(self.cli("producer", "history", "refrigerated", "--after", str(history["after"])))
        self.assertEqual([(row["kind"], row["raw"]["time"], row["reason"]) for row in suffix["records"]],
                         [("quarantine", 105, "watermark_closed")])
        feed = json.loads(self.cli("contract", "feed", "dock-advice", "--after", "1", "--limit", "2"))
        self.assertEqual(feed["after"], 4)
        self.assertEqual([(row["kind"], row["prior_phase"]) for row in feed["records"]],
                         [("retract", "provisional"), ("provisional", "withdrawn")])
        trace = json.loads(self.cli("delivery", "trace", "dock-radio", "3"))
        self.assertEqual([row["result"] for row in trace["attempts"]], ["expired", "acked"])
        self.assertEqual((trace["receipt"]["applied_attempt"], trace["receipt"]["applied_action"]), (1, "withdraw_hint"))
        self.assertEqual(trace["intent"]["state"], "acked")
        with connect(self.database) as db:
            self.assertEqual(len(raw_inputs(db)), 52)

    def test_cli_single_commands_and_strict_json_parsing(self):
        source = self.root / "roster.json"
        source.write_text(json.dumps(fixture()[0]["data"]), encoding="utf-8")
        opened = json.loads(self.cli("producer", "create", "--op", "create-lane", "--file", str(source)))
        self.assertEqual(opened["status"], "lane_opened")
        command_data = '{"lane":"refrigerated","at":0}'
        advanced = self.cli("producer", "advance", "--op", "advance-lane", "--json", command_data)
        self.assertEqual(json.loads(advanced)["status"], "awaiting_coverage")
        self.cli("producer", "advance", "--op", "dup", "--json", '{"lane":"refrigerated","at":0,"at":5}', status=2)
        self.cli("producer", "advance", "--op", "nan", "--json", '{"lane":"refrigerated","at":NaN}', status=2)
        source.write_text(self.cli("export") + "{\n", encoding="utf-8")
        self.cli("apply", str(source), db=self.root / "bad.sqlite", status=2)
        self.assertEqual(self.cli("export", db=self.root / "bad.sqlite"), "")

    def test_unsupported_schema_refuses_to_edit_database(self):
        db = sqlite3.connect(self.database)
        try:
            db.execute("PRAGMA user_version=44")
        finally:
            db.close()
        self.cli("audit", status=2)
        db = sqlite3.connect(self.database)
        try:
            self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], 44)
            self.assertEqual(db.execute("PRAGMA journal_mode").fetchone()[0], "delete")
            self.assertEqual(db.execute("SELECT COUNT(*) FROM sqlite_schema").fetchone()[0], 0)
        finally:
            db.close()


    def test_unversioned_foreign_database_is_preserved(self):
        db = sqlite3.connect(self.database)
        try:
            with db:
                db.execute("CREATE TABLE other_work(value TEXT)")
                db.execute("INSERT INTO other_work VALUES('keep')")
        finally:
            db.close()
        self.cli("audit", status=2)
        db = sqlite3.connect(self.database)
        try:
            self.assertEqual(db.execute("SELECT value FROM other_work").fetchone()[0], "keep")
            self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], 0)
        finally:
            db.close()


if __name__ == "__main__":
    unittest.main()
