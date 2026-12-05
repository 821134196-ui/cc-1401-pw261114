"""Run an episode against the operator, including a mid-stream restart."""

from __future__ import annotations

from dataclasses import dataclass, field

from .generator import Episode, Scenario, generate
from .model import Record, JoinConfig, make_config
from .operator import IntervalJoin, StateLimitExceeded
from .oracle import Comparison, compare
from .output import OutputStream


@dataclass
class RunResult:
    strategy: str
    stream: OutputStream
    corpus: list                      # every row presented to the operator
    admitted: list                    # rows the operator actually kept (not shed)
    stalled: bool = False
    stall_reason: str = ""
    stall_at_seq: int | None = None
    peak_bytes: int = 0
    final_bytes: int = 0
    final_hot: int = 0
    final_cold: int = 0
    hot_peak_pinned: int = 0
    hot_peak: int = 0
    cold_peak: int = 0
    total_admitted_rows: int = 0
    total_retractions: int = 0
    event_count: int = 0
    wire_bytes: int = 0
    stats: dict = field(default_factory=dict)
    comparison: Comparison | None = None

    @property
    def presented(self) -> int:
        return len(self.corpus)

    @property
    def data_loss(self) -> int:
        return len(self.corpus) - len(self.admitted)

    @property
    def retractions(self) -> int:
        return len(self.stream.retractions())

    def summary(self) -> str:
        c = self.comparison
        stalled = " STALLED" if self.stalled else ""
        return (
            f"{self.strategy:>10}: "
            f"peak={self.peak_bytes:>6}B (hot={self.hot_peak:>5} cold={self.cold_peak:>5} "
            f"pinned={self.hot_peak_pinned:>5}) "
            f"lost_rows={self.data_loss:>3}/{self.presented:<4} "
            f"retract={self.retractions:>4} wire={self.wire_bytes:>6}B "
            f"sealed={self.stats.get('sealed', 0):>3} "
            f"err={len(self.stream.errors)} "
            f"-> {c.report() if c else 'n/a'}{stalled}"
        )


def run_episode(ep: Episode, config: JoinConfig) -> RunResult:
    op = IntervalJoin(config)
    stream = OutputStream()
    corpus: list[Record] = []
    admitted: list[Record] = []
    stalled = False
    reason = ""
    stall_at_seq = None

    restart_at = ep.restart_at
    restarted = False

    for ev in ep.events:
        if restart_at is not None and not restarted \
                and getattr(ev, "at", getattr(ev, "arrival", 0.0)) >= restart_at:
            snap = op.snapshot(reseed=ep.reseed)
            prior_admitted = dict(op.admitted)
            prior_stats = dict(op.stats)
            op = IntervalJoin(config)
            op.restore(snap)
            op.admitted.update(prior_admitted)
            op.stats = prior_stats
            op.stats["in"] = prior_stats["in"]
            restarted = True

        if isinstance(ev, Record):
            corpus.append(ev)

        if stalled and isinstance(ev, Record):
            # Backpressure: data intake is blocked, but clocks still advance so
            # already-held state can be finalized.  The refused row is not part
            # of the operator's input.
            continue
        try:
            out = op.process(ev)
        except StateLimitExceeded as exc:
            stalled = True
            reason = str(exc)
            stall_at_seq = len(corpus) - 1
            continue
        stream.extend(out)

    # Drain whatever the clocks can already decide, even after a stall.
    stream.extend(op.process([]))
    if stalled:
        op._note_state()

    # The relation is judged over rows the operator actually admitted; a shed row
    # was never part of its input, but an admitted row must still be explained.
    admitted = list(op.admitted.values())
    result = RunResult(
        strategy=config.strategy,
        stream=stream,
        corpus=corpus,
        admitted=admitted,
        stalled=stalled,
        stall_reason=reason,
        stall_at_seq=stall_at_seq,
        peak_bytes=op.max_bytes,
        hot_peak=op.stats.get("hot_peak", 0),
        cold_peak=op.stats.get("cold_peak", 0),
        total_admitted_rows=len(op.admitted),
        total_retractions=len(stream.retractions()),
        event_count=len(stream.events),
        final_bytes=op.state_bytes(),
        final_hot=sum(len(op.hot[s]) for s in ("L", "R")),
        final_cold=len(op.cold),
        wire_bytes=stream.wire_bytes(),
        hot_peak_pinned=op.stats.get("hot_peak_pinned", 0),
        stats=dict(op.stats),
    )
    result.comparison = compare(stream, admitted, config.interval,
                                horizon=(stall_at_seq + 1) if stalled and stall_at_seq is not None else None)
    return result


def run_scenario(sc: Scenario, strategy: str = "compensate", **overrides) -> RunResult:
    ep = generate(sc)
    cfg = make_config(strategy, interval=sc.interval, **overrides)
    return run_episode(ep, cfg)


def compare_strategies(sc: Scenario, **overrides) -> tuple[RunResult, RunResult]:
    ep = generate(sc)
    retain_cfg = make_config("retain", interval=sc.interval, **overrides)
    comp_cfg = make_config("compensate", interval=sc.interval, **overrides)
    return run_episode(ep, retain_cfg), run_episode(ep, comp_cfg)
