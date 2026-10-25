"""Lecture 4, example 1: why consensus protocols use majorities.

A decision (electing a leader, committing a log entry) is valid once a *quorum* of nodes agree.
Two decisions must never be made by quorums that do not overlap: otherwise each group could
decide something different without hearing about the other ("split brain").

* Any two majorities of the same cluster share at least one node, and that node remembers the
  first decision, so a second, conflicting one cannot gather a majority.
* With quorums smaller than a majority, two disjoint groups can both reach "quorum".

The table at the end shows how many failures a cluster of n nodes tolerates: f = (n - 1) // 2,
which is why clusters have an odd number of nodes.

Run:  python lectures/04-consensus-with-raft/examples/why_majority.py
"""

from __future__ import annotations

from itertools import combinations

NODES = ["n1", "n2", "n3", "n4", "n5"]


def disjoint_pairs(quorum_size: int) -> list[tuple[set[str], set[str]]]:
    quorums = [set(q) for q in combinations(NODES, quorum_size)]
    return [(a, b) for a, b in combinations(quorums, 2) if not a & b]


def main() -> None:
    majority = len(NODES) // 2 + 1
    print(f"Cluster of {len(NODES)} nodes, majority = {majority}\n")
    for size in (majority, 2):
        pairs = disjoint_pairs(size)
        quorum_count = len(list(combinations(NODES, size)))
        print(f"quorums of {size}: {quorum_count} possible, {len(pairs)} pairs with no node in common")
        if pairs:
            a, b = pairs[0]
            print(f"  e.g. {sorted(a)} and {sorted(b)} could elect two different leaders at once")

    print(f"\n{'nodes n':>8}{'majority':>10}{'failures tolerated':>20}")
    tolerated = {}
    for n in range(1, 8):
        tolerated[n] = n - (n // 2 + 1)
        print(f"{n:>8}{n // 2 + 1:>10}{tolerated[n]:>20}")

    # The claims of the lecture, checked:
    assert not disjoint_pairs(majority), "any two majorities intersect"
    assert disjoint_pairs(2), "two minorities can be disjoint: split brain"
    assert tolerated[4] == tolerated[3] == 1, "a 4th node adds cost but no extra fault tolerance"
    assert all(tolerated[n] == (n - 1) // 2 for n in tolerated), "n = 2f + 1 tolerates f failures"
    print("\nTo survive f failures you need 2f + 1 nodes; even sizes buy nothing extra.")


if __name__ == "__main__":
    main()
