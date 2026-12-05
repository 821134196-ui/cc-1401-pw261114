# Stateful dual-stream interval join: retention vs. compensation

A full-outer interval join over two streams, with the failure mode this problem
is about built in:

* one side arrives faster than the other;
* that side disconnects and later replays a backlog whose **event times are old**;
* meanwhile the other side is already trying to release state it believes is
  no longer needed.

Two cleanup clocks are advanced independently:

| clock | rule | what it licenses |
|---|---|---|
| event time | `wm[partner] - interval - grace` | a **final** decision (no future partner can exist) |
| physical time | `arrival - release_after`, while the partner is physically silent | a **provisional** decision, releasable hot memory |

Output is a changelog.  Matches are monotone (`+M` only); an unmatched row is
`+U`, and compensation is a `-U` followed by `+M`.  `rel_id`
(`M|<key>|<lseq>|<rseq>` / `U|<key>|<side>|<seq>`) is stable across retries and
restarts.

## Two designs under comparison

**`retain`** (`release_after=None`) — watermark clock only.  Every row is kept
until the partner's *certified* watermark passes `ts + interval + grace`.  A disconnect
freezes the partner watermark, so the live side's rows stay hot for the whole
outage regardless of wall-clock time.  At the capacity limit it refuses input
(`StateLimitExceeded`) rather than publish a relation it cannot finish.

**`compensate`** (`release_after=…`) — both clocks.  Rows older than the physical
cut are released, decided provisionally, and remembered as a compact ghost plus
a `+U` ledger entry.  A backfill can retract the `U` and publish the match.
This is the design that keeps making progress across a long outage.

## Correctness and space

```
case                  design  result
forward              retain: peak=  2112B (hot= 2112 cold=    0 pinned=    0) lost_rows=  0/120  retract=   0 wire=  6778B sealed=  0 err=0 -> ok
forward          compensate: peak=  2112B (hot= 2112 cold=    0 pinned=    0) lost_rows=  0/120  retract=   0 wire=  6778B sealed=  0 err=0 -> ok
late                 retain: peak=  5280B (hot= 5280 cold=    0 pinned= 2200) lost_rows=  0/120  retract=   0 wire=  7449B sealed=  0 err=0 -> ok
late             compensate: peak=  5240B (hot= 3960 cold= 1080 pinned=  968) lost_rows=  0/120  retract=   6 wire=  7939B sealed=  0 err=0 -> ok
restart              retain: peak=  5280B (hot= 5280 cold=    0 pinned= 2200) lost_rows=  0/120  retract=   0 wire=  7449B sealed=  0 err=0 -> ok
restart          compensate: peak=  5240B (hot= 3960 cold= 1080 pinned=  968) lost_rows=  0/120  retract=   6 wire=  7939B sealed=  0 err=0 -> ok
restart-nr           retain: peak=  4224B (hot= 4224 cold=    0 pinned= 1144) lost_rows=  0/120  retract=   0 wire=  7087B sealed=  0 err=0 -> missing 6 match(es), 4 unmatched row(s) should be matches, missing 3 unmatched row(s)
restart-nr       compensate: peak=  4184B (hot= 3960 cold=  648 pinned=  968) lost_rows=  0/120  retract=   3 wire=  7524B sealed=  0 err=0 -> missing 6 match(es), 5 unmatched row(s) should be matches, missing 1 unmatched row(s)
long-outage          retain: peak=342936B (hot=342936 cold=    0 pinned=149160) lost_rows=  0/2801 retract=   0 wire=3356278B sealed=  0 err=0 -> ok
long-outage      compensate: peak=334776B (hot=208296 cold=126480 pinned=16896) lost_rows=  0/2801 retract= 448 wire=3472351B sealed=  0 err=0 -> ok
budget               retain: peak= 19656B (hot=19656 cold=    0 pinned=    0) lost_rows=1387/1441 retract=   0 wire= 46160B sealed=  0 err=0 -> ok STALLED
budget           compensate: peak= 20000B (hot=19872 cold=10932 pinned=19872) lost_rows=899/1441 retract=   0 wire=297900B sealed=625 err=0 -> ok
bounded-hist         retain: peak=  5280B (hot= 5280 cold=    0 pinned= 2200) lost_rows=  0/120  retract=   0 wire=  7449B sealed=  0 err=0 -> ok
bounded-hist     compensate: peak=  4464B (hot= 3960 cold=  864 pinned=  968) lost_rows=  0/120  retract=   0 wire=  7353B sealed=  8 err=0 -> missing 15 match(es), 15 unmatched row(s) should be matches
```

`pinned` is the hot state of the side whose partner is disconnected or replaying
— the state a physical release clock bounds and a watermark-only clock does not.
Every `ok` is judged by `streamjoin.oracle` against the batch answer over the
rows the operator actually admitted.

**Late / backfilled data.**  Both designs are exact with no capacity pressure
(`ok`).  `compensate` incurs 6 retractions plus cold history (1080 B) in the
small case; on a long outage it replaces unbounded hot growth with a bounded
footprint: `retain` pins 149 KB of the live side, `compensate` pins 17 KB,
loses no rows, and pays 448 retractions.  The `pinned` column is where the
physical clock earns its keep — that state exists only because a disconnected
partner cannot certify its frontier.

**Cross-window restart.**  With `restart_reseed=True`, hot rows, ghosts and the
retraction ledger are serialized, so compensation survives and both designs agree
with the batch answer.  With a cursors-only restore (`restart-nr`) the
outstanding `U` rows are orphaned in both designs — a provisional decision can
no longer be revised — and the relation diverges.  A restart cannot restore a
decision it never persisted; reseeding the ledger is what makes compensation
correct across the window.

**State overrun.**  `retain` refuses input and backpressures, so it keeps a
consistent relation but loses 1387/1441 rows (the test suite still finds it
`ok` over what it admitted).  `compensate` holds the peak exactly at the
20 000 B budget and sheds 899 rows; every admitted row is still explained, so
its comparison is `ok` (with the sealed payloads reported separately).  This is
the honest trade: refusal keeps correctness and loses throughput, shedding
keeps throughput and loses input.

`bounded-hist` shows the *one* place `compensate` trades relation correctness
for space: a 4-unit revision window seals 8 provisional decisions before their
backfill arrives, producing 15 missing matches and 15 wrong `U` rows.  That is
the intended trade and is counted (`sealed`), not silent.

## Eviction order (cheapest correctness loss first)

1. cold payload of a decided row — key/ts/seq survive, so a late partner still
   forms the pair; only its *value* becomes unavailable (`value=None`);
2. provisional decision — revokes the licence to retract a `U`;
3. the ghost itself — the row can no longer be joined.

## Running

```
python3 -m unittest discover -s tests -v   # 19 tests
python3 -m streamjoin.report               # the table above
```

## Layout

| file | role |
|---|---|
| `streamjoin/model.py` | input events, config presets (`retain`/`compensate`), output records |
| `streamjoin/clocks.py` | event-time and physical-time cuts |
| `streamjoin/operator.py` | admission, pairing, decisions, release, compensation, restart |
| `streamjoin/output.py` | changelog balance tracking |
| `streamjoin/generator.py` | deterministic scenarios (rates, outage, backfill, restart, burst) |
| `streamjoin/oracle.py` | batch truth and relation comparison |
| `streamjoin/harness.py` | replay an episode through the operator |
| `streamjoin/report.py` | comparison table |
