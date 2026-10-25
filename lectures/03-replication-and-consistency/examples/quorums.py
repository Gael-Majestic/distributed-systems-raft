"""Lecture 3, example 1: quorum reads and writes (N, W, R) in leaderless replication.

A value is stored on N = 3 replicas. A write is acknowledged once W replicas have stored it (the
others are lagging and miss it for now); a read asks R replicas and returns the value with the
highest version number. We run 4,000 random reads and writes and count **stale reads**: reads that
return an older version than the latest acknowledged write.

If W + R > N, every read quorum overlaps every write quorum in at least one replica, so a read
always sees the latest acknowledged write. If W + R <= N they can miss each other.

**Read repair**: when a read notices that some of the replicas it asked are behind, it writes the
newest version back to them, so lagging replicas catch up as a side effect of reads.

Run:  python lectures/03-replication-and-consistency/examples/quorums.py
"""

from __future__ import annotations

import random

N = 3
OPERATIONS = 4000


def simulate(w: int, r: int, read_repair: bool = False, seed: int = 11) -> tuple[int, int]:
    rng = random.Random(seed)
    versions = [0] * N  # the version each replica currently stores
    latest = 0  # the newest acknowledged version
    reads = stale = 0
    for _ in range(OPERATIONS):
        if rng.random() < 0.5:
            latest += 1
            for replica in rng.sample(range(N), w):  # only W replicas got the write in time
                versions[replica] = latest
        else:
            reads += 1
            asked = rng.sample(range(N), r)
            newest = max(versions[replica] for replica in asked)
            if newest < latest:
                stale += 1
            if read_repair:
                for replica in asked:
                    versions[replica] = max(versions[replica], newest)
    return stale, reads


def main() -> None:
    configs = [(1, 1, False), (1, 2, False), (1, 2, True), (2, 2, False), (3, 1, False), (1, 3, False)]
    print(f"N = {N} replicas, {OPERATIONS} random operations\n")
    print(f"{'W':>2} {'R':>2}  {'read repair':<12}{'W+R>N':<8}{'stale reads':>12}   tolerates down: writes / reads")
    results = {}
    for w, r, repair in configs:
        stale, reads = simulate(w, r, repair)
        results[(w, r, repair)] = stale
        overlap = "yes" if w + r > N else "no"
        print(
            f"{w:>2} {r:>2}  {('yes' if repair else 'no'):<12}{overlap:<8}"
            f"{stale:>6} ({stale / reads:5.1%})   {N - w} / {N - r}"
        )

    # The claims of the lecture, checked:
    for (w, r, _), stale in results.items():
        if w + r > N:
            assert stale == 0, f"W={w}, R={r}: overlapping quorums never return stale data"
    assert results[(1, 1, False)] > 0, "W=1, R=1: quorums can miss each other"
    assert results[(1, 2, True)] < results[(1, 2, False)], "read repair makes lagging replicas catch up"
    print("\nW + R > N gives up-to-date reads; smaller quorums are faster and tolerate more failures,")
    print("but may return stale data. W=3 cannot accept writes if even one replica is down.")


if __name__ == "__main__":
    main()
