"""Logical clocks: ordering events without synchronised physical clocks.

* A **Lamport clock** (Lamport, 1978) gives every event a number such that if event *a* happened
  before *b*, then ``C(a) < C(b)``. The converse does not hold: a smaller number does not prove
  causality.
* A **vector clock** keeps one counter per process and captures causality exactly: *a* happened
  before *b* if and only if ``V(a) < V(b)`` component-wise, and two events whose vectors are
  incomparable are concurrent.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum


class LamportClock:
    def __init__(self) -> None:
        self.time = 0

    def tick(self) -> int:
        """A local event."""
        self.time += 1
        return self.time

    def send(self) -> int:
        """Timestamp to attach to an outgoing message."""
        return self.tick()

    def receive(self, timestamp: int) -> int:
        """Merge the sender's timestamp, then count the receive event."""
        self.time = max(self.time, timestamp) + 1
        return self.time


class Order(Enum):
    BEFORE = "happened before"
    AFTER = "happened after"
    EQUAL = "equal"
    CONCURRENT = "concurrent"


@dataclass
class VectorClock:
    node: str
    clock: dict[str, int] = field(default_factory=dict)

    def tick(self) -> dict[str, int]:
        self.clock[self.node] = self.clock.get(self.node, 0) + 1
        return dict(self.clock)

    def send(self) -> dict[str, int]:
        return self.tick()

    def receive(self, other: dict[str, int]) -> dict[str, int]:
        for node, count in other.items():
            self.clock[node] = max(self.clock.get(node, 0), count)
        return self.tick()


def compare(a: dict[str, int], b: dict[str, int]) -> Order:
    """How the event stamped ``a`` relates to the event stamped ``b``."""
    nodes = set(a) | set(b)
    a_le_b = all(a.get(n, 0) <= b.get(n, 0) for n in nodes)
    b_le_a = all(b.get(n, 0) <= a.get(n, 0) for n in nodes)
    if a_le_b and b_le_a:
        return Order.EQUAL
    if a_le_b:
        return Order.BEFORE
    if b_le_a:
        return Order.AFTER
    return Order.CONCURRENT
