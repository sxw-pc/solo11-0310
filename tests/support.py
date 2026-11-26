"""Small command authors for counterexamples with different evidence timelines."""
from pathlib import Path
import unittest

from joinbench.store import connect, execute, read_commands


FIXTURES = Path(__file__).resolve().parents[1] / "joinbench" / "fixtures"


def command(op, system, action, **data):
    return {"op": op, "system": system, "action": action, "data": data}


def fixture(name="cold-dock"):
    return read_commands(FIXTURES / f"{name}.jsonl")


class BenchCase(unittest.TestCase):
    def setUp(self):
        connection = connect(":memory:")
        self.db = connection.__enter__()
        self.addCleanup(connection.__exit__, None, None, None)
        self.counter = 0

    def run_op(self, system, action, **data):
        self.counter += 1
        return execute(self.db, command(f"test-{self.counter}", system, action, **data))

    def producer(self, action, lane="lane", **data):
        return self.run_op("producer", action, lane=lane, **data)

    def lane(self, disorder=100, west_idle=5, lane="lane"):
        return self.producer("create", lane=lane, at=0, roster=[
            {"producer": "scan", "role": "scan", "disorder": disorder, "idle_after": 100},
            {"producer": "east", "role": "weigh", "disorder": disorder, "idle_after": 100},
            {"producer": "west", "role": "weigh", "disorder": disorder, "idle_after": west_idle},
        ])

    def event(self, producer, seq, time, at=1, cargo="box", dock="D2", grams=None, epoch=1, lane="lane"):
        if producer != "scan" and grams is None:
            grams = 1000
        return self.producer("event", lane=lane, producer=producer, epoch=epoch, sequence=seq, time=time, at=at,
                             cargo=cargo, dock=dock, grams=grams)

    def progress(self, producer, through, at=5, epoch=1, lane="lane"):
        return self.producer("progress", lane=lane, producer=producer, epoch=epoch, at=at, through=through)

    def close(self, through, at=5):
        self.assertEqual(self.progress("scan", through, at)["status"], "coverage_promised")
        self.assertEqual(self.progress("east", through, at)["status"], "coverage_promised")
        return self.producer("advance", at=at)

    def grant(self, name="hint", owner="dock-chief", purpose="dock_hint", lane="lane"):
        return self.run_op("contract", "grant", grant=f"grant-{name}", lane=lane, owner=owner, purpose=purpose,
                           contract=name)

    def install(self, name="hint", owner="dock-chief", version=1, starts=0, earlier=10, later=10,
                low=900, high=1100):
        return self.run_op("contract", "install", contract=name, actor=owner, version=version, starts=starts,
                           earlier=earlier, later=later, min_grams=low, max_grams=high)

    def evaluate(self, name="hint", owner="dock-chief"):
        return self.run_op("contract", "evaluate", contract=name, actor=owner)

    def route(self, name="radio", contract="hint", actor="dock-chief", mode="live", attempts=2):
        return self.run_op("delivery", "create", route=name, contract=contract, actor=actor, mode=mode,
                           lease_ticks=3, retry_ticks=2, max_attempts=attempts)

    def relay(self, action, route="radio", **data):
        return self.run_op("delivery", action, route=route, **data)

    def respond(self, action, lease, at, **overrides):
        data = {key: lease[key] for key in ("route", "publication", "attempt", "worker")}
        return self.run_op("delivery", action, **(data | {"at": at} | overrides))

    def setup_hint(self, **policy):
        self.lane()
        self.grant()
        self.install(**policy)
