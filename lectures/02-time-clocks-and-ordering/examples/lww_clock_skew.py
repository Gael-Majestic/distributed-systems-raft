"""Lecture 2, example 1: "last write wins" by wall-clock time silently loses data.

Two replicas of a shopping cart, A and B, accept writes and later exchange them. Conflicts are
resolved by keeping the write with the highest timestamp. Replica B's clock is 100 ms slow,
a modest error for an unsynchronised machine.

Scenario 1 (causal): Alice writes through A; the write replicates to B; Bob reads it there and,
40 ms later, writes an update through B. Bob's write *happened after* Alice's (he saw it), yet B's
slow clock stamps it earlier, so "last write wins" keeps Alice's write and Bob's update vanishes.
A Lamport clock fixes this: Bob's write carries a counter larger than anything B has seen.

Scenario 2 (concurrent): Alice and Carol write at the same moment on different replicas, neither
seeing the other. No order is "right". Wall-clock LWW silently drops one; vector clocks detect
that the writes are concurrent, so the system can keep both (Dynamo's shopping-cart "siblings")
and merge them.

Run:  python lectures/02-time-clocks-and-ordering/examples/lww_clock_skew.py
"""

from __future__ import annotations

from raftlab.clocks import LamportClock, Order, VectorClock, compare

CLOCK_OFFSET_MS = {"A": 0, "B": -100}  # B's clock is 100 ms behind real time


def wall_clock(replica: str, real_time_ms: int) -> int:
    return real_time_ms + CLOCK_OFFSET_MS[replica]


def lww(writes: list[tuple[int, str, str]]) -> str:
    """Keep the write with the highest (timestamp, replica id); the replica id breaks ties."""
    return max(writes)[2]


def scenario_causal() -> tuple[str, str]:
    # --- with wall-clock timestamps
    alice = (wall_clock("A", 1000), "A", "cart = [book]")
    bob = (wall_clock("B", 1040), "B", "cart = [book, pen]")  # written after reading Alice's cart
    wall_winner = lww([alice, bob])

    # --- with Lamport clocks
    clock_a, clock_b = LamportClock(), LamportClock()
    alice_l = (clock_a.tick(), "A", alice[2])
    clock_b.receive(alice_l[0])  # Alice's write replicates to B; Bob reads it there
    bob_l = (clock_b.tick(), "B", bob[2])
    lamport_winner = lww([alice_l, bob_l])

    print("Scenario 1: Bob updates the cart after seeing Alice's write")
    print(f"  wall clock: Alice ts={alice[0]}, Bob ts={bob[0]}  ->  kept: {wall_winner}")
    print(f"  Lamport:    Alice ts={alice_l[0]},    Bob ts={bob_l[0]}     ->  kept: {lamport_winner}")
    return wall_winner, lamport_winner


def scenario_concurrent() -> tuple[str, Order]:
    alice = (wall_clock("A", 2000), "A", "cart += [phone]")
    carol = (wall_clock("B", 2000), "B", "cart += [charger]")  # same moment, other replica
    wall_winner = lww([alice, carol])

    vc_a, vc_b = VectorClock("A"), VectorClock("B")
    stamp_alice = vc_a.tick()
    stamp_carol = vc_b.tick()
    relation = compare(stamp_alice, stamp_carol)

    print("\nScenario 2: Alice and Carol write at the same time on different replicas")
    print(f"  wall clock: kept only '{wall_winner}', the other write is silently discarded")
    print(f"  vector clocks: Alice {stamp_alice} vs Carol {stamp_carol} -> {relation.value}")
    print("  so both versions are kept as siblings and merged: cart += [phone, charger]")
    return wall_winner, relation


def main() -> None:
    wall_winner, lamport_winner = scenario_causal()
    concurrent_winner, relation = scenario_concurrent()

    # The claims of the lecture, checked:
    assert wall_winner == "cart = [book]", "clock skew made LWW keep the OLDER write: Bob's update is lost"
    assert lamport_winner == "cart = [book, pen]", "a Lamport clock respects causality"
    assert relation is Order.CONCURRENT, "vector clocks detect that neither write saw the other"
    assert concurrent_winner == "cart += [phone]", "wall-clock LWW picked one arbitrarily"
    print("\nWall clocks are not a safe way to order events across machines.")


if __name__ == "__main__":
    main()
