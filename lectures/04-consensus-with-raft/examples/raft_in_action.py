"""Lecture 4, example 2: a Raft cluster under crashes and a partition.

Uses this repository's Raft implementation (src/raftlab) on the deterministic simulator. The
cluster checks Raft's safety properties every 5 ms of simulated time, so if any step below broke
election safety, log matching, leader completeness or state machine safety, the script would
stop with a SafetyViolation.

1. Election and replication: five nodes elect a leader; writes are applied everywhere.
2. Crash tolerance: with two of five nodes down, the majority (3) still commits writes.
3. Loss of quorum: with three down, nothing can be committed. Raft stays *safe* (no wrong
   answer) by giving up *availability* until a majority is back.
4. Partition: the old leader is cut off with one follower. It still believes it leads and
   accepts a write, but cannot commit it. The majority side elects a new leader in a higher term
   and keeps working. When the partition heals, the old leader steps down and its uncommitted
   write is discarded.

Run:  python lectures/04-consensus-with-raft/examples/raft_in_action.py
"""

from __future__ import annotations

from raftlab.cluster import Cluster
from raftlab.kv import Command


def require_leader(cluster: Cluster) -> str:
    leader = cluster.wait_for_leader()
    assert leader is not None, "a leader is elected"
    return leader


def states(cluster: Cluster) -> dict[str, dict[str, object]]:
    return {node_id: dict(node.state_machine.data) for node_id, node in cluster.nodes.items() if node.alive}


def main() -> None:
    cluster = Cluster(size=5, seed=4)

    print("1. Election and replication")
    leader = require_leader(cluster)
    term = cluster.nodes[leader].current_term
    print(f"   {leader} won the election for term {term}")
    assert cluster.submit("set", "x", 1)
    cluster.run(200)
    print(f"   after writing x=1: {states(cluster)}")
    assert all(data == {"x": 1} for data in states(cluster).values())

    print("2. Two of five nodes crash")
    followers = [n for n in cluster.nodes if n != leader]
    for node_id in followers[:2]:
        cluster.crash(node_id)
    committed_with_three = cluster.submit("set", "y", 2)
    print(f"   crashed {followers[:2]}; write y=2 committed: {committed_with_three}")
    assert committed_with_three, "3 of 5 is still a majority"

    print("3. A third node crashes: no majority left")
    cluster.crash(followers[2])
    committed_with_two = cluster.submit("set", "z", 3, timeout=1000)
    print(f"   alive: {sorted(states(cluster))}; write z=3 committed within 1 s: {committed_with_two}")
    assert not committed_with_two, "2 of 5 cannot commit: unavailable, but never wrong"
    for node_id in followers[:3]:
        cluster.restart(node_id)
    cluster.run(1500)
    recovered = require_leader(cluster)
    print(f"   all nodes restarted: leader {recovered}, state {states(cluster)[recovered]}")
    print("   note z=3: the client gave up after 1 s, yet the write committed once a majority was back.")
    print("   A timeout does not mean failure (lecture 1): the outcome was unknown, not 'no'.")
    assert states(cluster)[recovered].get("z") == 3, "the timed-out write was kept in the log and committed later"

    print("4. Partition: the leader is cut off with one follower")
    old = require_leader(cluster)
    old_term = cluster.nodes[old].current_term
    buddy = next(n for n in cluster.nodes if n != old)
    majority_side = [n for n in cluster.nodes if n not in (old, buddy)]
    cluster.partition([old, buddy], majority_side)
    stale_index = cluster.nodes[old].submit(Command("set", "lost", 0))
    cluster.run(1000)
    new_leaders = [n for n in majority_side if cluster.nodes[n].role.name == "LEADER"]
    assert new_leaders, "the majority side elects a new leader"
    new = new_leaders[0]
    assert cluster.submit("set", "after_partition", 5)
    print(
        f"   {old} (term {old_term}) accepted 'lost' at index {stale_index} but its commit index stays at "
        f"{cluster.nodes[old].commit_index}"
    )
    print(f"   majority side elected {new} in term {cluster.nodes[new].current_term} and committed after_partition=5")
    assert stale_index is not None and cluster.nodes[old].commit_index < stale_index, "a minority cannot commit"

    cluster.heal()
    cluster.run(1500)
    final = states(cluster)
    print(f"   healed: {old} is now a {cluster.nodes[old].role.name.lower()}; every node holds {final[old]}")
    assert cluster.nodes[old].role.name != "LEADER" or cluster.nodes[old].current_term > old_term
    assert all("lost" not in data for data in final.values()), "the uncommitted write never reached any state machine"
    assert len({tuple(sorted(d.items())) for d in final.values()}) == 1, "all replicas agree"
    print("\nSafety was checked every 5 ms of simulated time: no violation.")


if __name__ == "__main__":
    main()
