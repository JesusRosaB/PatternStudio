"""How long ``SharedKeys.join`` takes with 200 000 keys: 12 partitions of a worker join in turn,
then the first read orders the keys (``order_s``; 0 where each join ordered them itself).

    python scripts/lab/board/shared_keys.py   # in the runtime image, the repository on PYTHONPATH

Prints ``KEY=VALUE`` lines.
"""

import time

from patternstudio.runtime.event_dedup import EventDedup, SharedKeys

KEYS, STATES = 200_000, 12


def main() -> None:
    states = []
    for s in range(STATES):
        state = EventDedup(window_ms=600_000, max_keys=KEYS)
        for k in range(KEYS // STATES):
            state.seen((f"{s:02d}-{k:06d}-0123456789abcdef", 0), 1_700_000_000_000 + k)
        states.append(state)
    shared = SharedKeys(KEYS)
    took = []
    for state in states:
        start = time.perf_counter()
        shared.join(state)
        took.append(time.perf_counter() - start)
    start = time.perf_counter()
    keys = len(shared)  # the first use of the bound after the joins
    order_s = time.perf_counter() - start
    print(f"keys={keys}")
    print(f"joins={STATES}")
    print(f"join_total_s={sum(took):.3f}")
    print(f"join_max_s={max(took):.3f}")
    print(f"order_s={order_s:.3f}")
    print(f"blocked_s={sum(took) + order_s:.3f}")


if __name__ == "__main__":
    main()
