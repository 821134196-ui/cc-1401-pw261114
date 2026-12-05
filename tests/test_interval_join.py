"""Tests.  Run with ``python3 -m unittest discover -s tests -v``."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from streamjoin import (  # noqa: E402
    DisconnectEvent,
    IntervalJoin,
    Record,
    ReconnectEvent,
    ReplayDoneEvent,
    StateLimitExceeded,
    WatermarkEvent,
    make_config,
)
from streamjoin.generator import Scenario, generate  # noqa: E402
from streamjoin.harness import run_scenario  # noqa: E402
from streamjoin.oracle import compare, correct_matches  # noqa: E402
from streamjoin.output import OutputStream  # noqa: E402


def row(seq, side, key, ts, at, payload=b"x"):
    return Record(seq, side, key, ts, payload, at)


def drive(op, events):
    stream = OutputStream()
    stream.extend(op.process(list(events)))
    return stream


class JoinSemantics(unittest.TestCase):
    def test_many_to_many_interval_pairing(self):
        """Every in-range partner pairs; the relation is not one-to-one."""
        op = IntervalJoin(make_config("retain", interval=4.0))
        s = drive(op, [
            row(0, "L", "a", 10.0, 10.2),
            row(1, "L", "a", 11.0, 11.2),
            row(2, "L", "a", 12.0, 12.2),
            row(0, "R", "a", 11.5, 20.0),
            WatermarkEvent("R", 20.0, 21.0),
            WatermarkEvent("L", 20.0, 21.0),
        ])
        pairs = {ev.rel_id for ev in s.live.values() if ev.kind == "match"}
        self.assertEqual(pairs, {"M|a|0|0", "M|a|1|0", "M|a|2|0"})
        self.assertFalse(s.errors)

    def test_boundary_is_inclusive(self):
        op = IntervalJoin(make_config("retain", interval=4.0))
        s = drive(op, [
            row(0, "L", "a", 10.0, 10.1),
            row(0, "R", "a", 14.0, 10.2),
            WatermarkEvent("L", 30.0, 31.0),
            WatermarkEvent("R", 30.0, 31.0),
        ])
        self.assertIn("M|a|0|0", s.live)
        self.assertFalse(s.errors)

    def test_key_isolation(self):
        op = IntervalJoin(make_config("retain", interval=100.0))
        s = drive(op, [
            row(0, "L", "a", 10.0, 10.1),
            row(0, "R", "b", 10.0, 10.2),
            WatermarkEvent("L", 400.0, 401.0),
            WatermarkEvent("R", 400.0, 401.0),
        ])
        self.assertEqual({ev.kind for ev in s.live.values()}, {"unmatched"})
        self.assertEqual(len(s.live), 2)


class Clocks(unittest.TestCase):
    def test_retain_pins_live_side_across_outage(self):
        """No physical clock exists in retain mode: the live side cannot release
        while its partner is disconnected, however much physical time passes."""
        op = IntervalJoin(make_config("retain", interval=2.0))
        s = OutputStream()
        s.extend(op.process([row(0, "R", "a", 5.0, 5.0), DisconnectEvent("L", 5.5)]))
        for n in range(1, 20):
            s.extend(op.process([row(n, "R", "a", 5.0 + n, 5.5 + n)]))
        self.assertEqual(len(op.cold), 0)
        self.assertGreater(len(op.hot["R"]), 0)
        s.extend(op.process([ReconnectEvent("L", 40.0), ReplayDoneEvent("L", 41.0),
                             WatermarkEvent("L", 40.0, 41.0)]))
        self.assertEqual(len(op.hot["R"]), 0, "final watermark releases it")

    def test_compensate_releases_on_physical_silence(self):
        op = IntervalJoin(make_config("compensate", interval=2.0, release_after=3.0))
        s = OutputStream()
        s.extend(op.process([row(0, "R", "a", 5.0, 5.0), DisconnectEvent("L", 5.3)]))
        # Physical silence of L releases R's rows and decides them provisionally.
        s.extend(op.process([row(1, "R", "b", 6.0, 20.0), WatermarkEvent("R", 6.0, 20.0)]))
        self.assertIn("U|a|R|0", s.live)
        self.assertIn("U|b|R|1", s.live)
        self.assertEqual(len(op.hot["R"]), 0)
        self.assertGreater(op.provisional_outstanding, 0)

    def test_disconnect_watermark_is_not_certified(self):
        """A watermark from a replaying side is buffered, not applied."""
        op = IntervalJoin(make_config("retain", interval=2.0))
        op.process([ReconnectEvent("L", 10.0), WatermarkEvent("L", 10.0, 10.0)])
        self.assertEqual(op.clocks.wm["L"], float("-inf"))
        op.process([ReplayDoneEvent("L", 11.0)])
        self.assertEqual(op.clocks.wm["L"], 10.0)

    def test_physical_clock_only_declares_provisional(self):
        """The physical clock never finalizes a decision by itself."""
        op = IntervalJoin(make_config("compensate", interval=2.0, release_after=1.0))
        s = OutputStream()
        s.extend(op.process([row(0, "L", "a", 5.0, 5.0), DisconnectEvent("R", 5.1)]))
        s.extend(op.process([row(1, "L", "b", 5.0, 30.0)]))
        self.assertEqual(op.provisional_outstanding, 2)
        self.assertTrue(all(ev.reason == "provisional"
                            for ev in s.events if ev.kind == "unmatched"))


class Compensation(unittest.TestCase):
    def test_late_partner_retracts_provisional_unmatched(self):
        op = IntervalJoin(make_config("compensate", interval=2.0, release_after=3.0))
        s = OutputStream()
        s.extend(op.process([row(0, "R", "a", 10.0, 10.0), DisconnectEvent("L", 10.2)]))
        s.extend(op.process([row(2, "R", "a", 20.0, 20.0)]))  # pushes arrival
        self.assertIn("U|a|R|0", s.live)
        # Backfill row: old ts, new larger seq, late arrival.
        s.extend(op.process([row(0, "L", "a", 10.5, 21.0), ReplayDoneEvent("L", 22.0),
                             WatermarkEvent("L", 22.0, 22.0)]))
        self.assertNotIn("U|a|R|0", s.live)
        self.assertIn("M|a|0|0", s.live)
        self.assertEqual(s.history["U|a|R|0"], 0)
        self.assertFalse(s.errors)

    def test_exact_hit_no_retract(self):
        """A hot partner pairs directly; nothing is retracted."""
        op = IntervalJoin(make_config("compensate", interval=2.0))
        s = drive(op, [row(0, "L", "a", 10.0, 10.1), row(0, "R", "a", 10.5, 10.2)])
        self.assertEqual(len(s.live), 1)
        self.assertEqual(s.history.get("M|a|0|0"), 1)
        self.assertEqual(len(s.retractions()), 0)

    def test_sealed_payload_gives_identity_only_value(self):
        """With cold_payload off, a late match still exists but has no value."""
        op = IntervalJoin(make_config("compensate", interval=2.0, release_after=1.0,
                                      cold_payload=False))
        s = OutputStream()
        s.extend(op.process([row(0, "L", "a", 5.0, 5.0), DisconnectEvent("R", 5.1)]))
        s.extend(op.process([row(1, "L", "b", 5.0, 9.0)]))
        s.extend(op.process([row(0, "R", "a", 5.0, 9.5), ReplayDoneEvent("R", 10.0)]))
        ev = s.live.get("M|a|0|0")
        self.assertIsNotNone(ev)
        self.assertIsNone(ev.value)


class Restart(unittest.TestCase):
    def _run(self, reseed):
        sc = Scenario(duration=40, reverse=True)
        ep = generate(sc)
        cfg = make_config("compensate", interval=sc.interval)
        op = IntervalJoin(cfg)
        stream = OutputStream()
        restarted = False
        for ev in ep.events:
            at = getattr(ev, "at", getattr(ev, "arrival", 0.0))
            if not restarted and at >= 18.0:
                snap = op.snapshot(reseed=reseed)
                op = IntervalJoin(cfg)
                op.restore(snap)
                restarted = True
            stream.extend(op.process(ev))
        stream.extend(op.process([]))
        return stream, ep

    def test_reseed_preserves_compensation(self):
        stream, ep = self._run(True)
        got = {rid for rid, ev in stream.live.items() if ev.kind == "match"}
        truth = {p.rel_id for p in correct_matches(ep.rows, 4.0)}
        self.assertEqual(got, truth)
        self.assertFalse(stream.errors)

    def test_cursor_only_restore_loses_pending_decisions(self):
        stream, ep = self._run(False)
        self.assertFalse(stream.errors)
        cmp = compare(stream, ep.rows, 4.0)
        self.assertFalse(cmp.ok, "without reseeding, provisional U rows cannot be revised")


class Budget(unittest.TestCase):
    def test_retain_refuses(self):
        op = IntervalJoin(make_config("retain", interval=4.0, max_state_bytes=400))
        with self.assertRaises(StateLimitExceeded):
            for n in range(20):
                op.process([row(n, "L", f"k{n}", 10.0 + n, 10.0 + n)])

    def test_compensate_keeps_progress(self):
        sc = Scenario(duration=80, down_for=30, down_at=20, left_rate=10,
                      right_rate=8, payload_bytes=300, burst=500, reverse=True, seed=3)
        retain = run_scenario(sc, "retain", max_state_bytes=20000)
        comp = run_scenario(sc, "compensate", max_state_bytes=20000)
        self.assertTrue(retain.stalled)
        self.assertGreater(retain.data_loss, comp.data_loss)
        self.assertGreater(comp.peak_bytes, 0)

    def test_peak_stays_bounded_under_pressure(self):
        sc = Scenario(duration=80, down_for=30, down_at=20, left_rate=10,
                      right_rate=8, payload_bytes=300, burst=500, reverse=True, seed=3)
        comp = run_scenario(sc, "compensate", max_state_bytes=20000)
        self.assertLessEqual(comp.peak_bytes, 20400,
                             f"peak {comp.peak_bytes} should stay near the budget")

    def test_bounded_history_is_the_only_correctness_trade(self):
        sc = Scenario(duration=40, reverse=True)
        bounded = run_scenario(sc, "compensate", history_for=4.0)
        unlimited = run_scenario(sc, "compensate", history_for=None)
        self.assertTrue(unlimited.comparison.ok)
        self.assertFalse(bounded.comparison.ok)
        self.assertGreater(bounded.stats["sealed"], 0)
        self.assertLess(bounded.peak_bytes, unlimited.peak_bytes)


class Golden(unittest.TestCase):
    CASES = [
        ("forward", Scenario(duration=40)),
        ("late-backfill", Scenario(duration=40, reverse=True)),
        ("restart-reseed", Scenario(duration=40, reverse=True,
                                    restart_at=18.0, restart_reseed=True)),
        ("slow-side", Scenario(duration=40, left_rate=1.0, right_rate=4.0, reverse=True)),
    ]

    def test_both_designs_exact_without_pressure(self):
        for name, sc in self.CASES:
            r = run_scenario(sc, "retain")
            c = run_scenario(sc, "compensate")
            self.assertTrue(r.comparison.ok, f"{name}/retain: {r.comparison.report()}")
            self.assertTrue(c.comparison.ok, f"{name}/compensate: {c.comparison.report()}")
            self.assertEqual(len(r.stream.errors), 0)
            self.assertEqual(len(c.stream.errors), 0)

    def test_compensation_converges_to_same_relation(self):
        sc = Scenario(duration=40, reverse=True)
        r = run_scenario(sc, "retain")
        c = run_scenario(sc, "compensate")
        self.assertEqual(r.stream.keys(), c.stream.keys())
        self.assertGreater(c.retractions, 0, "the late path must actually compensate")
        self.assertEqual(r.retractions, 0)

    def test_determinism(self):
        a = run_scenario(Scenario(duration=30, seed=99), "compensate")
        b = run_scenario(Scenario(duration=30, seed=99), "compensate")
        self.assertEqual([e.rel_id for e in a.stream.events],
                         [e.rel_id for e in b.stream.events])


if __name__ == "__main__":
    unittest.main()
