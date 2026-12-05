"""The two cleanup clocks, kept deliberately separate.

``event_cut(side)``
    The point below which rows of a side are *final*: no future partner row can
    still match them.  Derived from the **partner's certified watermark**:
    ``wm[partner] - interval - grace``.  While the partner is disconnected or
    replaying, its watermark is certified by nothing and the cut collapses to
    ``-inf`` -- this is the exact place where a disconnect pins the other side.

``physical_cut()``
    A point below which rows are old *in wall-clock age*: ``arrival -
    release_after``.  This clock says nothing about event-time completeness. It
    licenses (a) release of hot memory and (b) a *provisional* decision, which
    compensation can later retract.  It never licenses a final decision.

A side is "quiet" for the physical clock when the partner has gone this long
without any physical sign of life (a record, watermark, connect event), or is
itself in an outage that has lasted that long.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from .model import SIDES


@dataclass
class Clocks:
    interval: float
    grace: float
    release_after: float | None
    arrival: float = float("-inf")
    wm: dict[str, float] = field(default_factory=lambda: {s: float("-inf") for s in SIDES})
    in_outage: dict[str, bool] = field(default_factory=lambda: {s: False for s in SIDES})
    heard: dict[str, bool] = field(default_factory=lambda: {s: False for s in SIDES})
    last_live_at: dict[str, float] = field(default_factory=lambda: {s: float("-inf") for s in SIDES})

    @staticmethod
    def partner(side: str) -> str:
        return "R" if side == "L" else "L"

    # -------------------------------------------------------------- event time
    def certified(self, side: str) -> bool:
        return self.heard[side] and not self.in_outage[side]

    def event_cut(self, side: str) -> float:
        p = self.partner(side)
        if not self.certified(p):
            return float("-inf")
        return self.wm[p] - self.interval - self.grace

    def final(self, side: str, ts: float) -> bool:
        """A row of ``side`` at ``ts`` is final if even the latest possible
        partner row could not reach it."""
        return ts < self.event_cut(side)

    # ----------------------------------------------------------- physical time
    def physical_cut(self) -> float:
        if self.release_after is None:
            return float("-inf")
        return self.arrival - self.release_after

    def quiet(self, side: str) -> bool:
        """The *physical* clock considers ``side`` quiet.

        A never-heard side is quiet by definition, but releasing points there
        is pointless (nothing waits on it); callers still guard on ``heard``.
        """
        if self.release_after is None:
            return False
        if not self.heard[side]:
            return False
        return self.arrival - self.last_live_at[side] >= self.release_after

    def partner_quiet(self, side: str) -> bool:
        return self.quiet(self.partner(side))

    # ---------------------------------------------------------------- receipts
    def record_live(self, side: str, at: float) -> None:
        if at < self.last_live_at[side]:
            return
        self.heard[side] = True
        self.last_live_at[side] = at
        if at > self.arrival:
            self.arrival = at

    def advance_wm(self, side: str, ts: float) -> None:
        if ts > self.wm[side]:
            self.wm[side] = ts
