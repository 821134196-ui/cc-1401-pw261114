"""Reference semantics and relation comparison.

``correct_matches`` is the batch answer over the rows the operator *admitted*:
all pairs with equal key and ``|l.ts - r.ts| <= interval``.  A row dropped by the
capacity policy never entered the operator, so it is excluded from the truth
set; every pair the operator publishes must involve admitted rows and match one
of these pairs.
"""

from __future__ import annotations

from dataclasses import dataclass

from .model import KIND_MATCH, KIND_UNMATCHED, SIDE_LEFT, SIDE_RIGHT, match_rel_id, unmatched_rel_id
from .output import OutputStream


@dataclass(frozen=True)
class Pair:
    key: str
    left_seq: int
    right_seq: int

    @property
    def rel_id(self) -> str:
        return match_rel_id(self.key, self.left_seq, self.right_seq)


@dataclass
class Comparison:
    missing: list          # true matches never published
    spurious: list         # published matches that are not true matches
    wrong_unmatched: list  # live U rows whose row actually has a partner
    missing_unmatched: list  # rows with no partner that never got a U row
    value_mismatch: list   # matches whose value is not derivable/expected
    value_unavailable: list  # live matches whose value was sealed away

    @property
    def ok(self) -> bool:
        return not (self.missing or self.spurious or self.wrong_unmatched
                    or self.missing_unmatched or self.value_mismatch
                    or self.value_unavailable)

    @property
    def total(self) -> int:
        return sum(len(x) for x in (self.missing, self.spurious,
                                    self.wrong_unmatched, self.missing_unmatched,
                                    self.value_mismatch, self.value_unavailable))

    def report(self) -> str:
        parts = []
        if self.missing:
            parts.append(f"missing {len(self.missing)} match(es)")
        if self.spurious:
            parts.append(f"spurious {len(self.spurious)} match(es)")
        if self.wrong_unmatched:
            parts.append(f"{len(self.wrong_unmatched)} unmatched row(s) should be matches")
        if self.missing_unmatched:
            parts.append(f"missing {len(self.missing_unmatched)} unmatched row(s)")
        if self.value_mismatch:
            parts.append(f"{len(self.value_mismatch)} value mismatch(es)")
        if self.value_unavailable:
            parts.append(f"{len(self.value_unavailable)} value(s) sealed")
        return ", ".join(parts) if parts else "ok"


def correct_matches(rows: list, interval: float) -> list[Pair]:
    left = [r for r in rows if r.side == SIDE_LEFT]
    right = [r for r in rows if r.side != SIDE_LEFT]
    out = []
    for l in left:
        for r in right:
            if l.key == r.key and abs(l.ts - r.ts) <= interval:
                out.append(Pair(l.key, l.seq, r.seq))
    return out


def correct_unmatched(rows: list, interval: float) -> set[str]:
    paired_l = {p.left_seq for p in correct_matches(rows, interval)}
    paired_r = {p.right_seq for p in correct_matches(rows, interval)}
    out = set()
    for r in rows:
        if r.side == SIDE_LEFT and r.seq not in paired_l:
            out.add(unmatched_rel_id(r.key, r.side, r.seq))
        elif r.side != SIDE_LEFT and r.seq not in paired_r:
            out.add(unmatched_rel_id(r.key, r.side, r.seq))
    return out


def produced_pairs(stream: OutputStream) -> list[Pair]:
    return sorted((Pair(ev.key, ev.left_seq, ev.right_seq)
                   for ev in stream.live.values() if ev.kind == KIND_MATCH),
                  key=lambda p: p.rel_id)


def produced_unmatched(stream: OutputStream) -> set[str]:
    return {rid for rid, ev in stream.live.items() if ev.kind == KIND_UNMATCHED}


def compare(stream: OutputStream, admitted_rows: list, interval: float,
            horizon: int | None = None) -> Comparison:
    """Compare the net relation against the batch answer over admitted rows.

    ``horizon`` limits the truth set to rows at or before that *input index*
    (i.e. the rows presented before a stall); rows presented later never
    reached the operator and must not be expected of it.
    """
    if horizon is not None:
        admitted_rows = admitted_rows[:horizon]
    truth = {p.rel_id: p for p in correct_matches(admitted_rows, interval)}
    got = {p.rel_id: p for p in produced_pairs(stream)}

    missing = sorted(rid for rid in truth if rid not in got)
    spurious = sorted(rid for rid in got if rid not in truth)

    truth_unmatched = correct_unmatched(admitted_rows, interval)
    got_unmatched = produced_unmatched(stream)
    paired = {p.left_seq for p in truth.values()} | {p.right_seq for p in truth.values()}
    wrong = sorted(rid for rid in got_unmatched - truth_unmatched
                   if _seq_of(rid) in paired)
    missing_unmatched = sorted(truth_unmatched - got_unmatched)

    # A value is only checkable when both operands' payloads are known; a late
    # match against a sealed (payload-less) ghost legitimately carries None.
    by_seq = {(r.side, r.seq): r for r in admitted_rows}
    value_mismatch = []
    value_unavailable = []
    for rid, p in got.items():
        ev = stream.live[rid]
        if ev.value is None:
            value_unavailable.append(rid)
            continue
        l = by_seq.get((SIDE_LEFT, p.left_seq))
        r = by_seq.get((SIDE_RIGHT, p.right_seq))
        if l is None or r is None:
            continue
        if ev.value != b"L:" + l.payload + b"/R:" + r.payload:
            value_mismatch.append(rid)

    return Comparison(missing, spurious, wrong, missing_unmatched,
                      value_mismatch, value_unavailable)


def _seq_of(rel_id: str) -> int:
    try:
        return int(rel_id.rsplit("|", 1)[1])
    except (IndexError, ValueError):
        return -1
