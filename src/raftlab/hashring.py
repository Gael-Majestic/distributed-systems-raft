"""Consistent hashing with virtual nodes (Karger et al., 1997; as used in Amazon's Dynamo, 2007).

Keys and nodes are hashed onto the same ring of 2**64 positions. A key belongs to the first node
clockwise from it. When a node joins or leaves, only the keys between it and its predecessor
move, about ``1/N`` of them, instead of almost all keys as with ``hash(key) % N``.

Each physical node is placed at many points ("virtual nodes"), which evens out the share of
keys each node receives.
"""

from __future__ import annotations

import bisect
import hashlib
from collections import Counter
from collections.abc import Iterable


def ring_position(text: str) -> int:
    """A stable 64-bit position. Python's built-in ``hash`` changes between runs, so use SHA-256."""
    return int.from_bytes(hashlib.sha256(text.encode("utf-8")).digest()[:8], "big")


class HashRing:
    def __init__(self, nodes: Iterable[str] = (), vnodes: int = 100) -> None:
        if vnodes < 1:
            raise ValueError("vnodes must be at least 1")
        self.vnodes = vnodes
        self._points: list[int] = []
        self._owner: dict[int, str] = {}
        self.nodes: set[str] = set()
        for node in nodes:
            self.add(node)

    def add(self, node: str) -> None:
        if node in self.nodes:
            return
        self.nodes.add(node)
        for i in range(self.vnodes):
            point = ring_position(f"{node}#{i}")
            self._owner[point] = node
            bisect.insort(self._points, point)

    def remove(self, node: str) -> None:
        if node not in self.nodes:
            raise KeyError(node)
        self.nodes.remove(node)
        for i in range(self.vnodes):
            point = ring_position(f"{node}#{i}")
            del self._owner[point]
            self._points.pop(bisect.bisect_left(self._points, point))

    def lookup(self, key: str) -> str:
        if not self._points:
            raise LookupError("the ring has no nodes")
        index = bisect.bisect_right(self._points, ring_position(key)) % len(self._points)
        return self._owner[self._points[index]]

    def preference_list(self, key: str, replicas: int) -> list[str]:
        """The first ``replicas`` distinct nodes clockwise from the key (Dynamo-style replication)."""
        if replicas > len(self.nodes):
            raise ValueError("more replicas than nodes")
        start = bisect.bisect_right(self._points, ring_position(key))
        result: list[str] = []
        for step in range(len(self._points)):
            node = self._owner[self._points[(start + step) % len(self._points)]]
            if node not in result:
                result.append(node)
                if len(result) == replicas:
                    break
        return result

    def distribution(self, keys: Iterable[str]) -> Counter[str]:
        return Counter(self.lookup(k) for k in keys)
