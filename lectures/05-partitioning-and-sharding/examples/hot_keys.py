"""Lecture 5, example 2: hot spots, and two ways partitioning goes wrong under real traffic.

1. Range partitioning on a timestamp. Partitions hold one month of events each. All new events
   carry today's date, so every write lands on the newest partition while the others sit idle.
2. A celebrity key. Keys are spread evenly by consistent hashing, but one key receives 30% of all
   requests, so the node owning it is overloaded. **Key salting** splits the hot key into several
   sub-keys on different nodes (writes pick one at random; reads must ask all of them).

Run:  python lectures/05-partitioning-and-sharding/examples/hot_keys.py
"""

from __future__ import annotations

import random
from collections import Counter

from raftlab.hashring import HashRing

NODES = ["A", "B", "C", "D"]
REQUESTS = 100_000


def range_partitioning() -> Counter[str]:
    # partition boundaries by month; today is in October
    partitions = {"2026-07": "A", "2026-08": "B", "2026-09": "C", "2026-10": "D"}
    rng = random.Random(1)
    writes: Counter[str] = Counter()
    for _ in range(REQUESTS):
        timestamp = f"2026-10-25T{rng.randrange(24):02d}:{rng.randrange(60):02d}"  # new events: now
        writes[partitions[timestamp[:7]]] += 1
    return writes


def celebrity_traffic(salt_buckets: int) -> Counter[str]:
    ring = HashRing(NODES, vnodes=200)
    rng = random.Random(2)
    load: Counter[str] = Counter()
    for _ in range(REQUESTS):
        if rng.random() < 0.30:  # 30% of traffic goes to one key
            key = "user:celebrity"
            if salt_buckets > 1:
                key = f"{key}#{rng.randrange(salt_buckets)}"  # salted: spread over sub-keys
        else:
            key = f"user:{rng.randrange(10_000)}"
        load[ring.lookup(key)] += 1
    return load


def show(title: str, load: Counter[str]) -> float:
    peak = max(load.values()) / (REQUESTS / len(NODES))
    shares = "  ".join(f"{node}={load.get(node, 0) / REQUESTS:5.1%}" for node in NODES)
    print(f"  {title:<32}{shares}   busiest/average = {peak:.2f}x")
    return peak


def main() -> None:
    print(f"{REQUESTS:,} requests over {len(NODES)} nodes\n")
    print("1. Range partitioning by month, new events written today")
    range_peak = show("partition per month", range_partitioning())

    print("\n2. One celebrity key with 30% of the traffic")
    plain_peak = show("consistent hashing", celebrity_traffic(salt_buckets=1))
    salted_peak = show("hot key salted into 16 sub-keys", celebrity_traffic(salt_buckets=16))

    # The claims of the lecture, checked:
    assert range_peak == len(NODES), "every write hits the newest range partition"
    assert plain_peak > 1.3, "an evenly hashed key space still has a hot node"
    assert salted_peak < plain_peak and salted_peak < 1.3, "salting spreads the hot key over all nodes"
    # (16 sub-keys hashed onto 4 nodes do not land perfectly evenly; more sub-keys smooth it further,
    # at the price of reads that have to ask every sub-key.)
    print("\nEven distribution of KEYS is not even distribution of LOAD.")
    print("Salting fixes the write hot spot; the price is that a read of the hot key asks 16 sub-keys.")


if __name__ == "__main__":
    main()
