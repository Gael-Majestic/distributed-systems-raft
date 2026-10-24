"""A deterministic discrete-event simulator and an unreliable network.

Distributed-systems bugs depend on timing: which message arrives first, which timer fires during
a partition. Running real processes makes those orders random and failures unrepeatable. Here
time is simulated: events sit in a priority queue ordered by timestamp, and all randomness
(latency, message loss, election timeouts) comes from one seeded generator. The same seed always
replays the same history, so a failing scenario can be rerun and debugged step by step.
"""

from __future__ import annotations

import heapq
import random
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from typing import Any, Protocol


class Simulator:
    """Simulated clock in milliseconds and a queue of scheduled callbacks."""

    def __init__(self, seed: int = 0) -> None:
        self.now = 0.0
        self.rng = random.Random(seed)
        self._queue: list[tuple[float, int, Callable[[], None]]] = []
        self._seq = 0  # tie-breaker: events at the same time run in scheduling order

    def schedule(self, delay: float, callback: Callable[[], None]) -> None:
        heapq.heappush(self._queue, (self.now + delay, self._seq, callback))
        self._seq += 1

    def run_until(self, time: float) -> None:
        while self._queue and self._queue[0][0] <= time:
            self.now, _, callback = heapq.heappop(self._queue)
            callback()
        self.now = max(self.now, time)

    def run_for(self, duration: float) -> None:
        self.run_until(self.now + duration)

    def run_until_true(self, condition: Callable[[], bool], timeout: float, step: float = 5.0) -> bool:
        """Advance time in small steps until ``condition()`` holds or ``timeout`` ms pass."""
        deadline = self.now + timeout
        while self.now < deadline:
            if condition():
                return True
            self.run_for(step)
        return condition()


class Endpoint(Protocol):
    node_id: str
    alive: bool

    def receive(self, message: Any) -> None: ...


@dataclass
class Network:
    """Delivers messages after a random latency. Messages can be lost, reordered (latencies
    differ) and blocked by partitions; nothing is delivered to a crashed node."""

    sim: Simulator
    latency: tuple[float, float] = (1.0, 10.0)
    drop_rate: float = 0.0
    nodes: dict[str, Endpoint] = field(default_factory=dict)
    sent: int = 0
    delivered: int = 0
    _blocked: set[frozenset[str]] = field(default_factory=set)

    def register(self, node: Endpoint) -> None:
        self.nodes[node.node_id] = node

    def send(self, src: str, dst: str, message: Any) -> None:
        self.sent += 1
        if self.sim.rng.random() < self.drop_rate:
            return
        delay = self.sim.rng.uniform(*self.latency)
        self.sim.schedule(delay, lambda: self._deliver(src, dst, message))

    def _deliver(self, src: str, dst: str, message: Any) -> None:
        node = self.nodes.get(dst)
        if node is None or not node.alive or not self.connected(src, dst):
            return
        self.delivered += 1
        node.receive(message)

    def connected(self, a: str, b: str) -> bool:
        return frozenset((a, b)) not in self._blocked

    def partition(self, *groups: Iterable[str]) -> None:
        """Split the network: nodes can talk only to nodes in their own group."""
        sets = [set(g) for g in groups]
        self._blocked = {frozenset((a, b)) for i, g in enumerate(sets) for h in sets[i + 1 :] for a in g for b in h}

    def heal(self) -> None:
        self._blocked.clear()
