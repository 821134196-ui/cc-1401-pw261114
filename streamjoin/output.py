"""Changelog output stream.

Applies ``+``/``-`` semantics per ``rel_id`` so tests can ask both "what is the
current relation" and "was anything ever double-emitted".  The event type lives
in :mod:`streamjoin.model`; this module only tracks the balance.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from .model import OP_DIAG, OP_INSERT, OP_RETRACT, OutputEvent


def signed(ev: OutputEvent) -> int:
    if ev.op == OP_INSERT:
        return 1
    if ev.op == OP_RETRACT:
        return -1
    return 0


@dataclass
class OutputStream:
    """Changelog semantics: a relation row is live while its net count is 1.

    Tracks net insert/retract balance per ``rel_id`` so tests can ask both
    "what is the current relation" and "was anything ever double-emitted".
    """

    events: list[OutputEvent] = field(default_factory=list)
    live: dict[str, OutputEvent] = field(default_factory=dict)
    history: dict[str, int] = field(default_factory=dict)
    errors: list[str] = field(default_factory=list)

    def apply(self, ev: OutputEvent) -> None:
        self.events.append(ev)
        if ev.op == OP_DIAG:
            return
        n = self.history.get(ev.rel_id, 0) + signed(ev)
        self.history[ev.rel_id] = n
        if n == 1:
            if ev.rel_id in self.live:
                self.errors.append(f"double-insert {ev.rel_id}")
            self.live[ev.rel_id] = ev
        elif n == 0:
            if ev.rel_id not in self.live:
                self.errors.append(f"retract-without-insert {ev.rel_id}")
            self.live.pop(ev.rel_id, None)
        else:
            self.errors.append(f"balance {n} for {ev.rel_id}")

    def extend(self, evs) -> None:
        for ev in evs:
            self.apply(ev)

    def keys(self) -> set[str]:
        return set(self.live)

    def by_kind(self, kind: str) -> set[str]:
        return {rid for rid, ev in self.live.items() if ev.kind == kind}

    def diags(self, prefix: str = "") -> list[str]:
        return [ev.reason or ev.rel_id for ev in self.events
                if ev.op == "!" and (ev.reason or ev.rel_id).startswith(prefix)]

    def retractions(self) -> list[OutputEvent]:
        return [ev for ev in self.events if ev.op == "-"]

    def wire_bytes(self) -> int:
        """Rough size of the changelog written downstream."""
        return sum(len(ev.rel_id) + (len(ev.value) if ev.value else 0) + 8
                   for ev in self.events if ev.op != "!")
