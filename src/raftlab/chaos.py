"""Randomised fault injection, in the spirit of Jepsen-style testing.

Each run picks a seed, then alternates client writes with random faults: crashes, restarts,
partitions that isolate a minority or split the cluster, and heals. Safety is checked
continuously by ``Cluster.run``. At the end the network is healed, every node restarted, and the
run must show *liveness* (a leader is elected and a new write commits) and *durability* (every
write the client was told succeeded is in every node's state machine).
"""

from __future__ import annotations

import random
from dataclasses import dataclass

from .cluster import Cluster


@dataclass
class ChaosReport:
    seed: int
    faults: int
    writes_acknowledged: int
    writes_unknown: int
    elections: int
    messages_sent: int


def run_chaos(seed: int, size: int = 5, steps: int = 40, drop_rate: float = 0.05) -> ChaosReport:
    rng = random.Random(seed)
    cluster = Cluster(size=size, seed=seed, drop_rate=drop_rate)
    ids = list(cluster.nodes)
    acknowledged: dict[str, int] = {}
    unknown = faults = 0

    for step in range(steps):
        action = rng.random()
        down = [i for i in ids if not cluster.nodes[i].alive]
        if action < 0.15 and len(down) < (size - 1) // 2:
            cluster.crash(rng.choice([i for i in ids if cluster.nodes[i].alive]))
            faults += 1
        elif action < 0.30 and down:
            cluster.restart(rng.choice(down))
            faults += 1
        elif action < 0.40:
            shuffled = ids[:]
            rng.shuffle(shuffled)
            cut = rng.randint(1, size - 1)
            cluster.partition(shuffled[:cut], shuffled[cut:])
            faults += 1
        elif action < 0.50:
            cluster.heal()
        else:
            key = f"k{rng.randint(1, 5)}"
            if cluster.submit("set", key, step, timeout=600):
                acknowledged[key] = step
            else:
                unknown += 1
        cluster.run(rng.uniform(20, 200))

    # Recovery: every fault is repaired, and the system must make progress again.
    cluster.heal()
    for node_id in ids:
        if not cluster.nodes[node_id].alive:
            cluster.restart(node_id)
    if cluster.wait_for_leader(5000) is None:
        raise AssertionError(f"seed {seed}: no leader after recovery")
    if not cluster.submit("set", "final", seed, timeout=5000):
        raise AssertionError(f"seed {seed}: final write did not commit")
    caught_up = cluster.sim.run_until_true(
        lambda: all(n.state_machine.data.get("final") == seed for n in cluster.nodes.values()), timeout=5000
    )
    if not caught_up:
        raise AssertionError(f"seed {seed}: some nodes did not apply the final write within 5 s")
    cluster.check_safety()
    cluster.check_log_matching()

    # Durability: each write stores the step number, so values only grow over time. A key's
    # final value must therefore be at least its last acknowledged value; it may be larger if a
    # later write whose outcome the client never learned was committed after all.
    for node in cluster.nodes.values():
        for key, value in acknowledged.items():
            stored = node.state_machine.data.get(key)
            if stored is None or stored < value:
                raise AssertionError(f"seed {seed}: {node.node_id} lost acknowledged write {key}={value}")
        if node.state_machine.data.get("final") != seed:
            raise AssertionError(f"seed {seed}: {node.node_id} did not apply the final write")

    states = {tuple(sorted(n.state_machine.data.items())) for n in cluster.nodes.values()}
    if len(states) != 1:
        raise AssertionError(f"seed {seed}: state machines diverged")
    return ChaosReport(
        seed=seed,
        faults=faults,
        writes_acknowledged=len(acknowledged),
        writes_unknown=unknown,
        elections=len(cluster.leaders_by_term),
        messages_sent=cluster.network.sent,
    )
