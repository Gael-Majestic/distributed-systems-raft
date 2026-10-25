"""Lecture 5, example 1: how many keys move when a node is added?

10,000 keys are spread over 4 nodes, then a 5th node joins. Ideally only the keys the new node
should own move: one fifth of them.

* ``hash(key) % N``: changing N from 4 to 5 changes the owner of about 80% of the keys, so
  adding capacity triggers a near-total reshuffle of the data.
* Consistent hashing (this repository's HashRing): only the keys between the new node's ring
  positions and their predecessors move, about 1/5.

Second experiment: with one ring position per node the shares are very uneven; many *virtual
nodes* per physical node even them out.

Run:  python lectures/05-partitioning-and-sharding/examples/rebalancing.py
"""

from __future__ import annotations

from raftlab.hashring import HashRing, ring_position

KEYS = [f"user:{n}" for n in range(10_000)]


def modulo_owner(key: str, nodes: list[str]) -> str:
    return nodes[ring_position(key) % len(nodes)]  # a stable hash, then modulo


def moved_fraction(before: dict[str, str], after: dict[str, str]) -> float:
    return sum(before[k] != after[k] for k in KEYS) / len(KEYS)


def imbalance(ring: HashRing) -> float:
    """Load of the busiest node divided by the average load (1.0 = perfectly even)."""
    counts = ring.distribution(KEYS)
    return max(counts.values()) / (len(KEYS) / len(ring.nodes))


def main() -> None:
    four = ["A", "B", "C", "D"]
    five = [*four, "E"]

    modulo = moved_fraction({k: modulo_owner(k, four) for k in KEYS}, {k: modulo_owner(k, five) for k in KEYS})
    ring = HashRing(four, vnodes=100)
    before = {k: ring.lookup(k) for k in KEYS}
    ring.add("E")
    after = {k: ring.lookup(k) for k in KEYS}
    consistent = moved_fraction(before, after)
    moved_to_new = all(after[k] == "E" for k in KEYS if before[k] != after[k])

    print("Adding a 5th node to 4, 10,000 keys:")
    print(f"  hash % N           moves {modulo:6.1%} of the keys")
    print(f"  consistent hashing moves {consistent:6.1%} of the keys (ideal: 20.0%), all of them to the new node")

    print("\nBalance across 5 nodes (busiest node / average):")
    balance = {}
    for vnodes in (1, 10, 100, 500):
        balance[vnodes] = imbalance(HashRing(five, vnodes=vnodes))
        print(f"  {vnodes:>4} virtual node(s) per node: {balance[vnodes]:.2f}x")

    # The claims of the lecture, checked:
    assert modulo > 0.7, "modulo hashing reshuffles most keys when N changes"
    assert consistent < 0.3, "consistent hashing moves about 1/N of the keys"
    assert moved_to_new, "with consistent hashing, keys only move TO the new node, never between old ones"
    assert balance[1] > balance[500] and balance[500] < 1.15, "virtual nodes even out the load"


if __name__ == "__main__":
    main()
