import pytest

from raftlab.clocks import LamportClock, Order, VectorClock, compare
from raftlab.hashring import HashRing


def test_lamport_clock_respects_causality():
    a, b = LamportClock(), LamportClock()
    a.tick()
    stamp = a.send()
    b.tick()
    received = b.receive(stamp)
    assert received > stamp  # receive happens after send
    assert b.receive(1) == received + 1  # an old timestamp still advances the clock


def test_vector_clocks_detect_concurrency():
    p, q, r = VectorClock("p"), VectorClock("q"), VectorClock("r")
    m1 = p.send()  # p: {p:1}
    q.receive(m1)  # q: {p:1, q:1}
    m2 = q.send()  # q: {p:1, q:2}
    r_local = r.tick()  # r: {r:1}, independent of everything else
    assert compare(m1, m2) is Order.BEFORE
    assert compare(m2, m1) is Order.AFTER
    assert compare(m2, r_local) is Order.CONCURRENT
    assert compare(m1, dict(m1)) is Order.EQUAL


def test_ring_lookup_is_stable_and_complete():
    ring = HashRing(["a", "b", "c"], vnodes=50)
    keys = [f"user:{i}" for i in range(2000)]
    first = [ring.lookup(k) for k in keys]
    assert first == [HashRing(["c", "b", "a"], vnodes=50).lookup(k) for k in keys]  # order-independent
    assert set(first) == {"a", "b", "c"}


def test_virtual_nodes_balance_the_load():
    keys = [f"key-{i}" for i in range(20_000)]
    few = HashRing([f"n{i}" for i in range(5)], vnodes=1).distribution(keys)
    many = HashRing([f"n{i}" for i in range(5)], vnodes=200).distribution(keys)
    spread = lambda counts: max(counts.values()) / min(counts.values())  # noqa: E731
    assert spread(many) < 1.35
    assert spread(many) < spread(few)


def test_adding_a_node_moves_only_its_share_of_keys():
    keys = [f"key-{i}" for i in range(20_000)]
    ring = HashRing([f"n{i}" for i in range(5)], vnodes=200)
    before = {k: ring.lookup(k) for k in keys}
    ring.add("n5")
    after = {k: ring.lookup(k) for k in keys}
    moved = [k for k in keys if before[k] != after[k]]
    assert all(after[k] == "n5" for k in moved)  # keys only move to the new node
    assert 0.10 < len(moved) / len(keys) < 0.25  # about 1/6, versus ~5/6 for hash(key) % N


def test_remove_and_replicas():
    ring = HashRing(["a", "b", "c", "d"], vnodes=20)
    replicas = ring.preference_list("order:42", 3)
    assert len(set(replicas)) == 3 and replicas[0] == ring.lookup("order:42")
    ring.remove("a")
    assert "a" not in {ring.lookup(f"k{i}") for i in range(500)}
    with pytest.raises(ValueError):
        ring.preference_list("x", 4)
