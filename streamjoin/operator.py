"""The stateful operator.

Semantics
=========
Full outer interval join over key.  A row participates in one relation row per
in-range partner: the relation is the set of pairs ``(l, r)`` with equal key and
``|l.ts - r.ts| <= interval``, plus one ``U`` row per row that has no partner.
Pairs are monotone under append-only input, so only ``U`` rows ever retract.

Row lifecycle
=============
``hot``     payload + flags, in ``hot[side]``.
``cold``    a ghost: key/ts/seq/flags and optionally the payload, in ``cold``
            keyed by ``side:seq`` (both sides share one dict).

* On arrival, the new row pairs with **all** in-range partners found in hot
  *and cold* state.  Each pair emits ``+M``.  A cold partner carrying a
  provisional ``U`` is retracted first (compensation).
* A row with >=1 partner is ``matched``; it stays in state for *future* partners.
* A row with no partner can be declared unmatched only by a clock:

  - **event clock** (partner watermark past ``ts+interval+grace``): final
    declaration, and the row can then be dropped entirely -- no future partner
    is possible under correct watermarks.
  - **physical clock** (partner silent ``release_after`` and row older than
    ``arrival - release_after``): provisional declaration.  The row moves to
    cold state so a backfill can retract the ``U`` and publish the match.

* A cold row is dropped when the event clock says no future partner is possible
  (its provisional ``U``, if any, becomes final).  ``history_for`` may seal it
  earlier, trading correctness for memory (counted ``sealed``).
* ``max_state_bytes`` overrun: retain refuses (``StateLimitExceeded``);
  compensate evicts in increasing order of correctness loss -- cold payload,
  then provisional ledger entry, then ghost -- and sheds the record only if
  that still does not fit.

Restart
=======
``snapshot(reseed=True)`` carries cursors, watermarks, hot rows, ghosts and the
retraction ledger.  A cursors-only restore keeps dedupe but loses outstanding
provisional decisions, so a later backfill cannot retract them (``orphaned``).
"""

from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass

from .clocks import Clocks
from .model import (
    KIND_DIAG,
    KIND_MATCH,
    KIND_UNMATCHED,
    OP_DIAG,
    OP_INSERT,
    OP_RETRACT,
    DisconnectEvent,
    InputEvent,
    JoinConfig,
    OutputEvent,
    Record,
    ReconnectEvent,
    ReplayDoneEvent,
    SIDE_LEFT,
    SIDE_RIGHT,
    SIDES,
    WatermarkEvent,
    make_config,
    match_rel_id,
    unmatched_rel_id,
)


_KNOWN = object()


class StateLimitExceeded(Exception):
    """Retain mode: the budget cannot take more state, so the operator stalls."""


@dataclass
class Row:
    rec: Record
    matched: bool = False


@dataclass
class Ghost:
    """A released row's remembered form."""

    seq: int
    side: str
    key: str
    ts: float
    payload: bytes | None
    matched: bool
    has_unmatched: bool        # a U row for this row is live in the ledger
    provisional: bool          # that U was declared by the physical clock
    created_at: float

    def as_record(self) -> Record:
        return Record(self.seq, self.side, self.key, self.ts,
                      self.payload if self.payload is not None else b"", 0.0)


@dataclass
class Pending:
    rel_id: str
    key: str
    ts: float
    side: str
    seq: int
    provisional: bool
    decided_at: float


class IntervalJoin:
    NAME = "interval-join"

    def __init__(self, config: JoinConfig | None = None, strategy: str | None = None,
                 **overrides) -> None:
        if config is None:
            config = make_config(strategy or "compensate", **overrides)
        self.cfg = config
        self.clocks = Clocks(config.interval, config.grace, config.release_after)
        self.hot: dict[str, dict[int, Row]] = {s: {} for s in SIDES}
        self.cold: dict[str, Ghost] = {}
        self.ledger: "OrderedDict[str, Pending]" = OrderedDict()
        self.cursor: dict[str, int] = {s: -1 for s in SIDES}
        self.pending_wm: dict[str, float] = {s: float("-inf") for s in SIDES}
        self.admitted: dict[tuple[str, int], Record] = {}
        self.restarts = 0
        self.stats = {
            "in": 0, "out": 0, "match": 0, "unmatched": 0, "compensated": 0,
            "lost": 0, "replay": 0, "sealed": 0, "shed": 0, "orphaned": 0,
            "stalled": 0, "hot_peak": 0, "cold_peak": 0,
            "hot_peak_pinned": 0,
        }
        self.max_bytes = 0

    # ================================================================= helpers
    def partner(self, side: str) -> str:
        return SIDE_RIGHT if side == SIDE_LEFT else SIDE_LEFT

    def _emit(self, op, kind, rel_id, key, ts, value=None, left_seq=None,
              right_seq=None, side=None, seq=None, reason="") -> OutputEvent:
        ev = OutputEvent(
            seq=self.stats["out"], op=op, kind=kind, rel_id=rel_id, key=key,
            ts=ts, at=self.clocks.arrival, value=value, left_seq=left_seq,
            right_seq=right_seq, reason=reason,
        )
        self.stats["out"] += 1
        if op == OP_INSERT and kind == KIND_MATCH:
            self.stats["match"] += 1
        elif op == OP_INSERT and kind == KIND_UNMATCHED:
            self.stats["unmatched"] += 1
        elif op == OP_RETRACT:
            self.stats["compensated"] += 1
        return ev

    def _diag(self, reason, key="", ts=0.0) -> OutputEvent:
        return self._emit(OP_DIAG, KIND_DIAG, f"!|{reason}", key, ts, reason=reason)

    def _row_bytes(self, rec: Record) -> int:
        return len(rec.payload) + self.cfg.row_bytes

    def _ghost_bytes(self, g: Ghost) -> int:
        return self.cfg.ghost_bytes + (len(g.payload) if g.payload is not None else 0)

    def state_bytes(self) -> int:
        n = self.cfg.ledger_bytes * len(self.ledger)
        for s in SIDES:
            n += sum(self._row_bytes(r.rec) for r in self.hot[s].values())
        n += sum(self._ghost_bytes(g) for g in self.cold.values())
        return n

    def _note_state(self) -> None:
        n = self.state_bytes()
        self.max_bytes = max(self.max_bytes, n)
        hot = sum(self._row_bytes(r.rec) for s in SIDES for r in self.hot[s].values())
        self.stats["hot_peak"] = max(self.stats["hot_peak"], hot)
        self.stats["cold_peak"] = max(
            self.stats["cold_peak"], sum(self._ghost_bytes(g) for g in self.cold.values()))
        # Hot state held by the side whose partner is disconnected/replaying:
        # the quantity a physical release clock bounds and a watermark-only
        # clock does not.  Measured on that side alone so the idle side (which
        # is legitimately growing in the generator) does not dilute it.
        for side in SIDES:
            if not self.clocks.in_outage[self.partner(side)]:
                continue
            self.stats["hot_peak_pinned"] = max(
                self.stats["hot_peak_pinned"],
                sum(self._row_bytes(r.rec) for r in self.hot[side].values()))

    # ============================================================== ingestion
    def process(self, events: InputEvent | list[InputEvent]) -> list[OutputEvent]:
        if not isinstance(events, list):
            events = [events]
        out: list[OutputEvent] = []
        for ev in events:
            out.extend(self._ingest(ev))
            out.extend(self._sweep())
            out.extend(self._enforce_budget())
        self._note_state()
        return out

    def _enforce_budget(self) -> list[OutputEvent]:
        """Keep the recorded peak inside the budget.

        Admission checks the budget, but a sweep can *add* bytes after it (a
        provisional U declaration costs a ghost + ledger entry).  In
        compensate mode that addition is paid for by evicting the cheapest
        revisable history in the same step.  In refuse mode nothing is evicted
        (the design is not allowed to forget), so the budget is enforced by
        refusing the next admission instead.
        """
        if self.cfg.overrun == "refuse" or self.state_bytes() <= self.cfg.max_state_bytes:
            return []
        return self._seal_for_space()

    def _ingest(self, ev: InputEvent) -> list[OutputEvent]:
        if isinstance(ev, Record):
            return self._on_record(ev)
        if isinstance(ev, WatermarkEvent):
            self.clocks.record_live(ev.side, ev.at)
            if self.clocks.in_outage[ev.side]:
                # A watermark from a side that is still replaying cannot certify
                # anything: the backfill may yet deliver older rows.  Hold the
                # highest one and apply it only once replay is declared done.
                self.pending_wm[ev.side] = max(self.pending_wm[ev.side], ev.ts)
            else:
                self.clocks.advance_wm(ev.side, ev.ts)
            return []
        if isinstance(ev, DisconnectEvent):
            self.clocks.record_live(ev.side, ev.at)
            self.clocks.in_outage[ev.side] = True
            return [self._diag(f"disconnect:{ev.side}")] if self.cfg.diagnostics else []
        if isinstance(ev, ReconnectEvent):
            self.clocks.record_live(ev.side, ev.at)
            self.clocks.in_outage[ev.side] = True       # replay in flight
            return [self._diag(f"reconnect:{ev.side}")] if self.cfg.diagnostics else []
        if isinstance(ev, ReplayDoneEvent):
            self.clocks.record_live(ev.side, ev.at)
            self.clocks.in_outage[ev.side] = False
            self.clocks.advance_wm(ev.side, self.pending_wm[ev.side])
            return [self._diag(f"replay-done:{ev.side}")] if self.cfg.diagnostics else []
        raise TypeError(f"unexpected input event {ev!r}")

    # ----------------------------------------------------------------- the row
    def _on_record(self, rec: Record) -> list[OutputEvent]:
        self.stats["in"] += 1
        self.clocks.record_live(rec.side, rec.arrival)
        if rec.seq <= self.cursor[rec.side]:
            self.stats["replay"] += 1
            return [self._diag(f"replay-dropped:{rec.side}:{rec.seq}", rec.key, rec.ts)]
        self.cursor[rec.side] = max(self.cursor[rec.side], rec.seq)

        if self.clocks.certified(rec.side) and rec.ts < self.clocks.wm[rec.side]:
            self.stats["lost"] += 1
            return [self._diag(f"lost:{rec.side}:{rec.seq}", rec.key, rec.ts)]

        other = self.partner(rec.side)
        hot_partners = [seq for seq, row in self.hot[other].items()
                        if row.rec.key == rec.key
                        and abs(row.rec.ts - rec.ts) <= self.cfg.interval]
        cold_partners = [g for g in self.cold.values()
                         if g.side == other and g.key == rec.key
                         and abs(g.ts - rec.ts) <= self.cfg.interval]

        # Admission is decided *before* any pair is published: a row the budget
        # refuses was never delivered, so it must not appear in a match.
        freed = self._admit(rec, matched=bool(hot_partners or cold_partners))
        if freed is None:
            return [self._diag(f"shed:{rec.side}:{rec.seq}", rec.key, rec.ts)]

        out: list[OutputEvent] = list(freed)
        for seq in hot_partners:
            row = self.hot[other][seq]
            row.matched = True
            out.append(self._match(rec, row.rec, late=False))
        for g in cold_partners:
            if g.has_unmatched:
                out.extend(self._retract_unmatched(g))
            g.matched = True
            out.append(self._match(rec, g.as_record(), late=True,
                                   other_payload=g.payload))
        return out

    def _match(self, rec: Record, other: Record, late: bool,
               other_payload: bytes | None = _KNOWN) -> OutputEvent:
        """Publish a pair.

        ``other_payload`` is explicit for cold partners because a ghost's
        payload may be *unknown* (sealed).  ``None`` means unknown; the sentinel
        default means "use ``other.payload``".
        """
        pay = other.payload if other_payload is _KNOWN else other_payload
        if rec.side == SIDE_LEFT:
            lseq, rseq = rec.seq, other.seq
            lpay, rpay = rec.payload, pay
        else:
            lseq, rseq = other.seq, rec.seq
            lpay, rpay = pay, rec.payload
        rel = match_rel_id(rec.key, lseq, rseq)
        # Both payloads or neither: a half-value would look complete downstream.
        # Missing payloads can only happen after a sealed history / cold_payload=off.
        value = None
        if lpay is not None and rpay is not None:
            value = b"L:" + lpay + b"/R:" + rpay
        return self._emit(OP_INSERT, KIND_MATCH, rel, rec.key, max(rec.ts, other.ts),
                          value=value, left_seq=lseq, right_seq=rseq,
                          reason="late" if late else "hot")

    def _retract_unmatched(self, g: Ghost) -> list[OutputEvent]:
        rel = unmatched_rel_id(g.key, g.side, g.seq)
        p = self.ledger.pop(rel, None)
        g.has_unmatched = False
        if p is None:
            self.stats["sealed"] += 1
            return [self._diag(f"sealed-instead-of-retract:{rel}", g.key, g.ts)]
        return [self._emit(OP_RETRACT, KIND_UNMATCHED, rel, g.key, g.ts,
                           side=g.side, seq=g.seq, reason="compensate")]

    def _admit(self, rec: Record, matched: bool) -> list[OutputEvent] | None:
        """Store the row, or return ``None`` if the budget had to shed it.

        Raises :class:`StateLimitExceeded` in refuse mode.
        """
        need = self._row_bytes(rec)
        if self.state_bytes() + need <= self.cfg.max_state_bytes:
            self._store(rec, matched)
            return []

        if self.cfg.overrun == "refuse":
            self.stats["stalled"] += 1
            raise StateLimitExceeded(
                f"retain: {self.state_bytes()}+{need} > {self.cfg.max_state_bytes} "
                f"admitting {rec.side}:{rec.seq}")

        freed = self._seal_for_space(need=need)
        if self.state_bytes() + need <= self.cfg.max_state_bytes:
            self._store(rec, matched)
            return freed
        self.stats["shed"] += 1
        return None

    def _store(self, rec: Record, matched: bool) -> None:
        self.hot[rec.side][rec.seq] = Row(rec, matched)
        self.admitted[(rec.side, rec.seq)] = rec

    def _seal_for_space(self, need: int = 0) -> list[OutputEvent]:
        """Free at least ``need`` bytes, cheapest correctness loss first.

        Order of sacrifice:

        1. **cold payloads** of decided rows -- keeps key/ts/seq, so a late
           partner still forms the pair, only its value becomes unavailable;
        2. **provisional decisions** -- revokes the licence to retract a ``U``
           row (a later backfill can no longer revise it);
        3. **the ghosts themselves** -- the row can no longer be joined at all.

        Evicting in this order means a tight budget degrades the *value* of
        late pairs last, not their existence.
        """
        target = self.cfg.max_state_bytes - need
        out = []

        def payload_holders():
            return [k for k, g in self.cold.items() if g.payload is not None]

        while self.state_bytes() > target and payload_holders():
            k = min(payload_holders(), key=lambda key: self.cold[key].created_at)
            g = self.cold[k]
            g.payload = None
            self.stats["sealed"] += 1
            out.append(self._diag(f"seal:payload:{g.seq}", g.key, g.ts))

        prov = sorted((p for p in self.ledger.values() if p.provisional),
                      key=lambda p: p.decided_at)
        for p in prov:
            if self.state_bytes() <= target:
                break
            self.ledger.pop(p.rel_id, None)
            g = self.cold.get(self.cold_key(p.side, p.seq))
            if g is not None:
                g.has_unmatched = False
                g.provisional = False
            self.stats["sealed"] += 1
            out.append(self._diag(f"seal:{p.rel_id}", p.key, p.ts))

        while self.state_bytes() > target and self.cold:
            k = min(self.cold, key=lambda key: self.cold[key].created_at)
            g = self.cold.pop(k)
            if g.has_unmatched:
                self.ledger.pop(unmatched_rel_id(g.key, g.side, g.seq), None)
            self.stats["sealed"] += 1
            out.append(self._diag(f"seal:history:{g.seq}", g.key, g.ts))
        return out

    @staticmethod
    def cold_key(side: str, seq: int) -> str:
        return f"{side}:{seq}"

    # ================================================================== sweep
    def _sweep(self) -> list[OutputEvent]:
        out = []
        for side in SIDES:
            out.extend(self._sweep_event(side))
            out.extend(self._sweep_physical(side))
        out.extend(self._seal_expired())
        return out

    def _sweep_event(self, side: str) -> list[OutputEvent]:
        """Event-time finality: no future partner is possible."""
        cut = self.clocks.event_cut(side)
        if cut == float("-inf"):
            return []
        out = []
        for seq, row in list(self.hot[side].items()):
            if row.rec.ts < cut:
                del self.hot[side][seq]
                if not row.matched:
                    out.append(self._declare_unmatched(row.rec, provisional=False))
        for key, g in list(self.cold.items()):
            if g.side != side or g.ts >= cut:
                continue
            if g.has_unmatched:
                self.ledger.pop(unmatched_rel_id(g.key, g.side, g.seq), None)
            del self.cold[key]
        return out

    def _sweep_physical(self, side: str) -> list[OutputEvent]:
        """Physical clock: release and declare provisionally."""
        if not self.clocks.partner_quiet(side):
            return []
        cut = self.clocks.physical_cut()
        out = []
        for seq, row in list(self.hot[side].items()):
            if row.rec.ts >= cut:
                continue
            del self.hot[side][seq]
            g = Ghost(row.rec.seq, side, row.rec.key, row.rec.ts,
                      row.rec.payload if self.cfg.cold_payload else None,
                      row.matched, False, False, self.clocks.arrival)
            if not row.matched:
                out.append(self._declare_unmatched(row.rec, provisional=True))
                g.has_unmatched = True
                g.provisional = True
            self.cold[self.cold_key(side, row.rec.seq)] = g
        return out

    def _declare_unmatched(self, rec: Record, provisional: bool) -> OutputEvent:
        rel = unmatched_rel_id(rec.key, rec.side, rec.seq)
        if provisional:
            self.ledger[rel] = Pending(rel, rec.key, rec.ts, rec.side, rec.seq,
                                       True, self.clocks.arrival)
        value = rec.val() if rec.payload is not None else None
        return self._emit(OP_INSERT, KIND_UNMATCHED, rel, rec.key, rec.ts,
                          value=value, side=rec.side, seq=rec.seq,
                          reason="provisional" if provisional else "final")

    def _seal_expired(self) -> list[OutputEvent]:
        """``history_for``: drop provisional decisions older than its deadline."""
        limit = self.cfg.history_for
        if limit is None:
            return []
        horizon = self.clocks.arrival - limit
        out = []
        for rel, p in list(self.ledger.items()):
            if not p.provisional or p.decided_at > horizon:
                continue
            self.ledger.pop(rel, None)
            g = self.cold.pop(self.cold_key(p.side, p.seq), None)
            if g is not None:
                g.has_unmatched = False
            self.stats["sealed"] += 1
            out.append(self._diag(f"seal:{rel}", p.key, p.ts))
        return out

    # ================================================================= restart
    def snapshot(self, reseed: bool = False) -> dict:
        snap = {
            "cursor": dict(self.cursor),
            "wm": dict(self.clocks.wm),
            "in_outage": dict(self.clocks.in_outage),
            "heard": dict(self.clocks.heard),
            "last_live_at": dict(self.clocks.last_live_at),
            "arrival": self.clocks.arrival,
            "reseeds": reseed,
            "provisional_outstanding": len(self.ledger),
        }
        if reseed:
            snap["hot"] = {s: [Row(row.rec, row.matched) for row in self.hot[s].values()]
                           for s in SIDES}
            snap["cold"] = {k: Ghost(g.seq, g.side, g.key, g.ts, g.payload, g.matched,
                                     g.has_unmatched, g.provisional, g.created_at)
                            for k, g in self.cold.items()}
            snap["ledger"] = [Pending(p.rel_id, p.key, p.ts, p.side, p.seq,
                                      p.provisional, p.decided_at)
                              for p in self.ledger.values()]
        return snap

    def restore(self, snap: dict) -> None:
        self.cursor = dict(snap["cursor"])
        self.clocks.wm = dict(snap["wm"])
        self.clocks.in_outage = dict(snap["in_outage"])
        self.clocks.heard = dict(snap["heard"])
        self.clocks.last_live_at = dict(snap["last_live_at"])
        self.clocks.arrival = snap["arrival"]
        self.restarts += 1
        if not snap.get("reseeds"):
            self.stats["orphaned"] += snap.get("provisional_outstanding", 0)
            return
        self.hot = {s: {row.rec.seq: row for row in snap["hot"][s]} for s in SIDES}
        self.cold = dict(snap["cold"])
        self.ledger = OrderedDict((p.rel_id, p) for p in snap["ledger"])

    @property
    def provisional_outstanding(self) -> int:
        return sum(1 for p in self.ledger.values() if p.provisional)
