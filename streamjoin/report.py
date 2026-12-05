"""Run the comparison table: both designs over the same episodes.

    python3 -m streamjoin.report
"""

from __future__ import annotations

from .generator import Scenario
from .harness import run_scenario

CASES = [
    ("forward", "steady, both sides healthy", Scenario(duration=40), {}),
    ("late", "fast side goes down, backlog arrives late",
     Scenario(duration=40, reverse=True), {}),
    ("restart", "restart mid-outage, state reseeded",
     Scenario(duration=40, reverse=True, restart_at=18.0, restart_reseed=True), {}),
    ("restart-nr", "restart mid-outage, only cursors restored",
     Scenario(duration=40, reverse=True, restart_at=18.0, restart_reseed=False), {}),
    ("long-outage", "80-unit outage, 200-unit stream, roomy budget",
     Scenario(duration=200, down_for=80, down_at=30, left_rate=8,
              right_rate=6, payload_bytes=200, reverse=True, seed=11),
     {"max_state_bytes": 4 * 1024 * 1024}),
    ("budget", "burst payload against a 20 KB budget",
     Scenario(duration=80, down_for=30, down_at=20, left_rate=10,
              right_rate=8, payload_bytes=300, burst=500, reverse=True, seed=3),
     {"max_state_bytes": 20000}),
    ("bounded-hist", "compensate with a 4-unit revision window",
     Scenario(duration=40, reverse=True), {"history_for": 4.0}),
]


def main() -> None:
    print(f"{'case':<16} {'design':>11}  {'result'}")
    print("-" * 104)
    for name, _desc, sc, over in CASES:
        for strategy in ("retain", "compensate"):
            cfg_over = dict(over)
            if name != "bounded-hist" and "history_for" in cfg_over:
                cfg_over.pop("history_for")
            r = run_scenario(sc, strategy, **cfg_over)
            print(f"{name:<16} {r.summary()}")


if __name__ == "__main__":
    main()
