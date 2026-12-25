"""The release report must reject partial or contradictory evidence."""
import json
from pathlib import Path
import tempfile
import unittest

from phase11 import report


class Qualification(unittest.TestCase):
    def setUp(self):
        # Synthetic evidence keeps the invariants independent of a particular run.
        self.rows = []

        def add(event, **fields):
            self.rows.append(dict(event=event, postgres=16, elapsed_ms=len(self.rows)*1000, **fields))

        add("start", moves=4, requested_seconds=10, moving_messages=True, pending_age="both_primaries")
        add("sample", pending=0, oldest_ms=0)
        for i in range(4):
            add("worker_loss", id=str(i), pending=8)
            add("control_unreachable")
            if i == 1:
                add("promote")
                add("promoted")
                add("lost_target_commit")
            src, dst = ("A", "B") if i % 2 == 0 else ("B", "A")
            add("move", **{"from": src}, to=dst, writer=dst, generation=i+2, tombstones=1,
                north_events=i+1, image_bytes=100, catch_up_ms=10, pause_ms=50, base_ms=5)
            add("recovered", north_workflows=i+1, north_inbox=i+1, pending=0,
                oldest_ms=20, remote_pending_peak=1, recovery_ms=25)
        add("reconciled", generation=5, west_intents=24, south_effects=24, north_events=4,
            retries=4, duplicates_suppressed=4, oldest_ms=20, pending=0, north_intents=4,
            north_effects=4, ticks=20, ledgers=dict(intents=dict(A=26, B=2), outbox=dict(A=28, B=0),
                                                   inbox=dict(A=4, B=24), effects=dict(A=2, B=26)))

    def check(self, rows):
        with tempfile.TemporaryDirectory() as work:
            path = Path(work) / "trial.jsonl"
            path.write_text("\n".join(map(json.dumps, rows)), encoding="utf-8")
            return report(path)

    def reject(self, rows):
        with self.assertRaises(ValueError):
            self.check(rows)

    def test_short(self):
        result = self.check(self.rows)
        self.assertEqual(result["scope"], "short")
        self.assertEqual(result["total_intents"], 28)
        self.assertEqual(result["image_bytes"], 400)

    def test_interrupted(self):
        self.reject(self.rows[:-1])

    def test_missing_promotion(self):
        self.reject([r for r in self.rows if r["event"] != "promoted"])

    def test_stale_grant(self):
        next(r for r in self.rows if r["event"] == "move")["generation"] = 1
        self.reject(self.rows)

    def test_wrong_totals(self):
        for key in ["west_intents", "north_events", "retries", "duplicates_suppressed"]:
            with self.subTest(key=key):
                self.reject(self.rows[:-1] + [dict(self.rows[-1], **{key: 0})])

    def test_short_cannot_qualify(self):
        self.rows[0].update(requested_seconds=86400, moves=24)
        self.reject(self.rows)

    def test_accelerated_requires_full_volume(self):
        self.rows[0].update(requested_seconds=0, accelerated=True, moves=24)
        self.reject(self.rows)

    def test_moving_messages(self):
        rows = self.rows
        for key in ["north_intents", "north_effects"]:
            with self.subTest(key=key):
                self.reject(rows[:-1] + [dict(rows[-1], **{key: 0})])
        for key in ["north_inbox", "north_workflows"]:
            with self.subTest(key=key):
                self.reject([dict(r, **{key: 1}) if r["event"] == "recovered" else r
                             for r in rows])
        losses = [r for r in rows if r["event"] == "worker_loss"]
        losses[1]["id"] = losses[0]["id"]
        self.reject(rows)

    def test_cross_shard_qualification(self):
        rows = self.rows
        self.reject(rows[:1] + rows[2:])  # missed periodic sample
        self.reject(rows[:-1] + [dict(rows[-1], oldest_ms=0)])
        self.reject([dict(r, remote_pending_peak=0) if r["event"] == "recovered" else r
                     for r in rows])
        self.reject([dict(rows[0], pending_age="A")] + rows[1:])
        # Same global total, wrong physical placement.
        rows[-1]["ledgers"]["intents"] = {"A": 28, "B": 0}
        self.reject(rows)

    def test_mixed_or_reversed_timeline(self):
        self.reject(self.rows[:2] + [dict(self.rows[2], elapsed_ms=0)] + self.rows[3:])
        self.reject(self.rows[:2] + [dict(self.rows[2], postgres=17)] + self.rows[3:])
