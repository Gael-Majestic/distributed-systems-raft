"""Lecture 2, example 2: Lamport clocks versus vector clocks on the same history.

Three processes P, Q and R exchange two messages:

    P:  a ──── b(send m1) ───────────────────── h
                   ╲
    Q:  c ─────────── d(recv m1) ── e(send m2)
                                      ╲
    R:  f ──────────────────────────── g(recv m2)

The program stamps every event with both clocks, then compares pairs of events. Both clocks agree
with causality (if x happened before y, both give x a smaller stamp), but only vector clocks can
tell that two events are *concurrent*: Lamport numbers impose an order even where none exists.

Run:  python lectures/02-time-clocks-and-ordering/examples/happens_before.py
"""

from __future__ import annotations

from raftlab.clocks import LamportClock, Order, VectorClock, compare


def main() -> None:
    lamport = {p: LamportClock() for p in "PQR"}
    vector = {p: VectorClock(p) for p in "PQR"}
    stamps: dict[str, tuple[str, int, dict[str, int]]] = {}

    def local(event: str, process: str) -> None:
        stamps[event] = (process, lamport[process].tick(), vector[process].tick())

    def send(event: str, process: str) -> tuple[int, dict[str, int]]:
        message = (lamport[process].send(), vector[process].send())
        stamps[event] = (process, message[0], dict(message[1]))
        return message

    def receive(event: str, process: str, message: tuple[int, dict[str, int]]) -> None:
        stamps[event] = (process, lamport[process].receive(message[0]), vector[process].receive(message[1]))

    # The history, in an order consistent with the diagram.
    local("a", "P")
    local("c", "Q")
    local("f", "R")
    m1 = send("b", "P")
    receive("d", "Q", m1)
    m2 = send("e", "Q")
    receive("g", "R", m2)
    local("h", "P")

    print(f"{'event':<7}{'process':<9}{'Lamport':>8}   vector clock")
    for event in sorted(stamps):
        process, l_time, v_time = stamps[event]
        print(f"{event:<7}{process:<9}{l_time:>8}   {dict(sorted(v_time.items()))}")

    print("\npair     Lamport says          vector clocks say")
    pairs = [("a", "g"), ("b", "e"), ("f", "b"), ("h", "e"), ("c", "h")]
    results = {}
    for x, y in pairs:
        lx, ly = stamps[x][1], stamps[y][1]
        relation = compare(stamps[x][2], stamps[y][2])
        results[(x, y)] = relation
        l_text = f"{x}={lx} < {y}={ly}" if lx < ly else f"{x}={lx} >= {y}={ly}"
        print(f"{x},{y}     {l_text:<20}  {x} {relation.value} {y}")

    # The claims of the lecture, checked:
    assert results[("a", "g")] is Order.BEFORE, "a -> b -> d -> e -> g: a chain of causality"
    assert results[("b", "e")] is Order.BEFORE, "the send of m1 happened before Q's next send"
    assert results[("f", "b")] is Order.CONCURRENT, "f and b never communicated..."
    assert stamps["f"][1] < stamps["b"][1], "...yet Lamport numbers order them"
    assert results[("h", "e")] is Order.CONCURRENT, "h happened after b, but e never heard of h"
    for x, y in pairs:  # Lamport clocks are always consistent with happened-before
        if results[(x, y)] is Order.BEFORE:
            assert stamps[x][1] < stamps[y][1]
    print("\nIf x -> y then L(x) < L(y), but L(x) < L(y) does not mean x -> y.")
    print("Vector clocks: x -> y  if and only if  V(x) < V(y); incomparable vectors mean concurrent.")


if __name__ == "__main__":
    main()
