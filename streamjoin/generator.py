"""Deterministic scenario generator for the two streams.

Controls that matter for this problem
=====================================

``left_rate`` / ``right_rate``   rows per physical unit, per side
``reverse``                      run a side through a disconnect + delayed backfill
``down_for`` / ``backfill_lag``  outage length and how late the backlog arrives
``restart_at`` / ``restart_reseed``
                                 operator restart instant, and whether hot/cold/
                                 ledger state is carried across it
``burst``                        extra payload during a time window (state budget)
``join_rate``                    fraction of keys present on both sides

A backfill row keeps its old event time but gets a **new, larger source offset**
and a late physical arrival: precisely the case that invalidates a provisional
decision made by the physical clock.

The down side emits no watermarks while it is down, which freezes its frontier
and pins the *other* side in a retention-only design.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from .model import (
    DisconnectEvent,
    Record,
    ReconnectEvent,
    ReplayDoneEvent,
    SIDE_LEFT,
    SIDE_RIGHT,
    WatermarkEvent,
)


class _LCG:
    """Tiny deterministic PRNG, independent of the Python version."""

    MASK = (1 << 64) - 1

    def __init__(self, seed: int) -> None:
        self.state = (seed * 6364136223846793005 + 1442695040888963407) & self.MASK

    def next(self) -> float:
        self.state = (self.state * 6364136223846793005 + 1442695040888963407) & self.MASK
        return (self.state >> 11) / float(1 << 53)

    def randint(self, a: int, b: int) -> int:
        return a + int(self.next() * (b - a + 1))


@dataclass
class Scenario:
    name: str = "scenario"
    left_rate: float = 2.0
    right_rate: float = 1.0
    duration: float = 40.0
    interval: float = 4.0
    wm_lag: float = 3.0
    keys: int = 6
    join_rate: float = 0.7
    payload_bytes: int = 24
    burst: int = 0
    burst_from: float = 0.55
    burst_to: float = 0.65
    reverse: bool = False
    down_side: str = SIDE_LEFT
    down_at: float | None = None
    down_for: float = 10.0
    backfill_lag: float = 4.0
    restart_at: float | None = None
    restart_reseed: bool = False
    seed: int = 7


@dataclass
class Episode:
    events: list = field(default_factory=list)
    rows: list = field(default_factory=list)
    restart_at: float | None = None
    reseed: bool = False
    horizon: float = 0.0


def generate(sc: Scenario) -> Episode:
    rng = _LCG(sc.seed)
    down_at = sc.down_at
    if sc.reverse and down_at is None:
        down_at = sc.duration * 0.35
    up_at = None if down_at is None else down_at + sc.down_for

    rate = {SIDE_LEFT: sc.left_rate, SIDE_RIGHT: sc.right_rate}
    rows: list[Record] = []

    for side in (SIDE_LEFT, SIDE_RIGHT):
        step = 1.0 / rate[side]
        jitter = step * 0.4
        plan = []
        t = 0.0
        while t < sc.duration:
            ts = t + rng.next() * jitter
            size = sc.payload_bytes
            if sc.burst and sc.duration * sc.burst_from < ts < sc.duration * sc.burst_to:
                size += sc.burst
            at = ts + rng.next() * 0.6
            k = rng.randint(0, sc.keys - 1)
            if rng.next() > sc.join_rate:
                k = sc.keys + rng.randint(0, 3)
            plan.append([ts, at, size, f"k{k}", False])
            t += step

        if down_at is not None and side == sc.down_side:
            for item in plan:
                ts, at = item[0], item[1]
                if down_at <= ts < up_at:
                    # produced while down: only a backfill copy is delivered
                    item[1] = up_at + sc.backfill_lag + rng.next() * 2.0
                    item[4] = True
                elif at > down_at and ts >= down_at:
                    item[1] = up_at + sc.backfill_lag + rng.next() * 2.0
                elif at > down_at:
                    item[1] = up_at + rng.next() * 0.5

        # Source offsets are assigned in *delivery* order for the side.
        plan.sort(key=lambda it: (it[1], it[0]))
        for n, (ts, at, size, key, is_backfill) in enumerate(plan):
            payload = bytes((n * 37 + ord(side)) % 251 for _ in range(size))
            rec = Record(n, side, key, ts, payload, at)
            rows.append(rec)
            if is_backfill:
                rows[-1] = rec._replace() if False else rec

    events: list = list(rows)
    if down_at is not None:
        events.append(DisconnectEvent(sc.down_side, down_at))
        events.append(ReconnectEvent(sc.down_side, up_at))
        events.append(ReplayDoneEvent(sc.down_side, up_at + sc.backfill_lag + 2.5))

    for side in (SIDE_LEFT, SIDE_RIGHT):
        t = 0.0
        while t < sc.duration + sc.wm_lag + 1.0:
            if down_at is not None and side == sc.down_side and down_at <= t < up_at:
                t += 1.0
                continue
            events.append(WatermarkEvent(side, max(0.0, t - sc.wm_lag), t + 0.05))
            t += 1.0

    # End-of-stream drain: a final watermark past every event time lets both
    # designs finish their pending decisions instead of leaving tail rows hot.
    drain_ts = sc.duration + sc.interval + 10.0
    drain_at = max((getattr(e, "at", getattr(e, "arrival", 0.0)) for e in events),
                   default=0.0) + 1.0
    for side in (SIDE_LEFT, SIDE_RIGHT):
        events.append(WatermarkEvent(side, drain_ts, drain_at))

    events.sort(key=_sort_key)
    return Episode(events=events, rows=rows,
                   restart_at=sc.restart_at, reseed=sc.restart_reseed,
                   horizon=sc.duration)


def _sort_key(ev):
    at = getattr(ev, "at", getattr(ev, "arrival", 0.0))
    rank = 1 if isinstance(ev, Record) else 0
    return (at, rank, getattr(ev, "side", ""), getattr(ev, "ts", 0.0))
