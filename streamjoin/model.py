"""Data model for the dual-stream outer interval join.

Two independent clocks are represented:

* event/business time (``ts``), advanced by per-side watermarks and certifiable
  only while the side is healthy;
* physical/processing time (``arrival``), the operator's own arrival clock.

Semantics: full outer interval join on ``key``.  A left row and a right row of
the same key join when ``|l.ts - r.ts| <= interval``.  A row with no partner is
represented by an unmatched (``U``) changelog row; if a partner turns up later,
the ``U`` row is retracted and the match (``M``) is inserted.  Matches are
monotone: once two delivered rows pair, the pair stays a pair.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Union

SIDE_LEFT = "L"
SIDE_RIGHT = "R"
SIDES = (SIDE_LEFT, SIDE_RIGHT)

STRATEGY_RETAIN = "retain"
STRATEGY_COMPENSATE = "compensate"
STRATEGIES = (STRATEGY_RETAIN, STRATEGY_COMPENSATE)

OP_INSERT = "+"
OP_RETRACT = "-"
OP_DIAG = "!"

KIND_MATCH = "match"
KIND_UNMATCHED = "unmatched"
KIND_DIAG = "diag"


@dataclass(frozen=True)
class Record:
    """One input row.

    ``seq`` is the source offset within its side.  A backfill after a
    disconnect carries a *new, larger* ``seq`` but may carry an older ``ts``.
    A restart replay reuses the old ``seq``, so ``seq <= cursor`` is dedupe.
    """

    seq: int
    side: str
    key: str
    ts: float
    payload: bytes
    arrival: float

    def __post_init__(self) -> None:
        if self.side not in SIDES:
            raise ValueError(f"side must be one of {SIDES}, got {self.side!r}")
        if self.seq < 0:
            raise ValueError("seq must be non-negative")

    def val(self) -> bytes:
        return f"{self.side}:{self.key}@{self.ts}:".encode() + self.payload


@dataclass(frozen=True)
class WatermarkEvent:
    """A watermark observation for one side at physical time ``at``."""

    side: str
    ts: float
    at: float

    def __post_init__(self) -> None:
        if self.side not in SIDES:
            raise ValueError(f"side must be one of {SIDES}, got {self.side!r}")


@dataclass(frozen=True)
class DisconnectEvent:
    """The side stopped delivering; its event-time frontier stops certifying."""

    side: str
    at: float


@dataclass(frozen=True)
class ReconnectEvent:
    """The side is live again; a replay/backfill may follow."""

    side: str
    at: float


@dataclass(frozen=True)
class ReplayDoneEvent:
    """The source declares its post-reconnect backfill complete.

    Only from here on can this side's watermarks be trusted again; without it,
    a conservative operator must assume more old rows may still arrive.
    """

    side: str
    at: float


InputEvent = Union[Record, WatermarkEvent, DisconnectEvent, ReconnectEvent, ReplayDoneEvent]


@dataclass(frozen=True)
class JoinConfig:
    interval: float = 4.0
    strategy: str = STRATEGY_COMPENSATE

    # ---- event-time boundary ----
    # Below ``wm[partner] - interval - grace`` a row can never match again.
    grace: float = 0.0

    # ---- physical boundary ----
    # Release hot rows whose arrival is older than this and decide them
    # provisionally.  ``None`` disables the physical clock (retention design).
    release_after: float | None = None
    # How long a decided row's history stays revision-able, in physical time
    # from the moment it was decided.  ``None`` = forever (retention design);
    # 0 = forget immediately.
    history_for: float | None = None
    # Keep the payload of decided rows so a later backfill can still materialize
    # the match value.  With ``cold_payload=False`` a late match can only carry
    # its relational identity, not its value.
    cold_payload: bool = True

    # ---- capacity ----
    max_state_bytes: int = 256 * 1024
    overrun: str = "shed"          # "shed" (compensate) or "refuse" (retain)
    row_bytes: int = 64            # overhead of a hot row
    ghost_bytes: int = 48          # overhead of a decided, payload-less row
    ledger_bytes: int = 96         # per pending (retractable) unmatched row

    diagnostics: bool = True

    def __post_init__(self) -> None:
        if self.strategy not in STRATEGIES:
            raise ValueError(f"strategy must be one of {STRATEGIES}, got {self.strategy!r}")
        if self.interval < 0:
            raise ValueError("interval must be non-negative")
        if self.grace < 0:
            raise ValueError("grace must be non-negative")
        for name in ("release_after", "history_for"):
            value = getattr(self, name)
            if value is not None and value < 0:
                raise ValueError(f"{name} must be non-negative or None")
        if self.max_state_bytes < 0:
            raise ValueError("max_state_bytes must be non-negative")
        if self.overrun not in ("shed", "refuse"):
            raise ValueError("overrun must be 'shed' or 'refuse'")


def make_config(strategy: str = STRATEGY_COMPENSATE, **overrides) -> JoinConfig:
    """Presets for the two designs under comparison.

    ``retain``: watermark clock only.  Every delivered row and every emitted
    unmatched relation is kept so the relation can always be revised; state is
    never abbreviated.  At the capacity limit it refuses input (backpressure)
    rather than publish a relation it cannot finish.

    ``compensate``: both clocks.  Hot rows are released at the physical
    boundary and decided provisionally; decided rows keep a compact ghost and
    a pending-retraction ledger for ``history_for``, then are sealed.  At the
    capacity limit it seals remembered history (and, if necessary, sheds the
    incoming row), so it keeps making progress at the cost of completeness.
    """
    if strategy == STRATEGY_RETAIN:
        base = dict(
            release_after=None,
            history_for=None,
            overrun="refuse",
            cold_payload=True,
            grace=0.0,
        )
    elif strategy == STRATEGY_COMPENSATE:
        base = dict(
            release_after=3.0,
            history_for=None,
            overrun="shed",
            cold_payload=True,
            grace=0.0,
        )
    else:
        raise ValueError(f"unknown strategy {strategy!r}")
    base.update(overrides)
    return JoinConfig(strategy=strategy, **base)


@dataclass(frozen=True)
class OutputEvent:
    """A changelog record.

    ``op``: ``+`` insert, ``-`` retract, ``!`` diagnostic (not in the relation).
    ``rel_id`` is stable across retries and restarts:

    * match:     ``M|key|left_seq|right_seq``
    * unmatched: ``U|key|side|seq``

    ``value`` is the materialized row value; it is ``None`` for retractions and
    for a late match whose cold counterpart payload has been released.
    """

    seq: int
    op: str
    kind: str
    rel_id: str
    key: str
    ts: float
    at: float
    value: bytes | None = None
    left_seq: int | None = None
    right_seq: int | None = None
    reason: str = ""

    @property
    def is_relation(self) -> bool:
        return self.op != OP_DIAG


def match_rel_id(key: str, left_seq: int, right_seq: int) -> str:
    return f"M|{key}|{left_seq}|{right_seq}"


def unmatched_rel_id(key: str, side: str, seq: int) -> str:
    return f"U|{key}|{side}|{seq}"
