"""Deterministic scenarios: each test drives a 5-node cluster through one situation from the paper."""

from raftlab.cluster import Cluster
from raftlab.kv import Command
from raftlab.raft import Role


def test_a_single_leader_is_elected():
    cluster = Cluster(size=5, seed=1)
    leader = cluster.wait_for_leader()
    assert leader is not None
    cluster.run(500)  # stable: heartbeats keep followers from starting elections
    assert cluster.leader() == leader
    assert sum(n.role == Role.LEADER for n in cluster.nodes.values()) == 1


def test_single_node_cluster_commits_alone():
    cluster = Cluster(size=1, seed=0)
    assert cluster.wait_for_leader() == "n1"
    assert cluster.submit("set", "x", 1)


def test_writes_replicate_to_every_node():
    cluster = Cluster(size=5, seed=2)
    for i in range(10):
        assert cluster.submit("set", f"k{i}", i)
    cluster.run(300)
    for node in cluster.nodes.values():
        assert node.state_machine.data == {f"k{i}": i for i in range(10)}
    cluster.check_log_matching()


def test_leader_crash_triggers_a_new_election_and_no_write_is_lost():
    cluster = Cluster(size=5, seed=3)
    assert cluster.submit("set", "x", 1)
    old = cluster.leader()
    cluster.crash(old)
    new = cluster.wait_for_leader()
    assert new not in (None, old)
    assert cluster.nodes[new].current_term > cluster.nodes[old].current_term
    assert cluster.submit("set", "y", 2)
    cluster.restart(old)
    cluster.run(500)
    assert cluster.nodes[old].state_machine.data == {"x": 1, "y": 2}  # caught up from the new leader


def test_minority_partition_cannot_commit_and_its_entries_are_discarded():
    cluster = Cluster(size=5, seed=4)
    assert cluster.submit("set", "x", 1)
    old = cluster.leader()
    others = [n for n in cluster.nodes if n != old]
    cluster.partition([old, others[0]], others[1:])

    # The old leader still believes it leads, but cannot reach a majority.
    stale = cluster.nodes[old]
    lost = Command("set", "lost", 99)
    index = stale.submit(lost)
    assert index is not None
    cluster.run(1000)
    assert stale.commit_index < index

    # The majority side elects its own leader and keeps working.
    majority_leader = cluster.leader()
    assert majority_leader in others[1:]
    assert cluster.submit("set", "y", 2)

    cluster.heal()
    cluster.run(1000)
    assert stale.role == Role.FOLLOWER
    for node in cluster.nodes.values():
        assert node.state_machine.data == {"x": 1, "y": 2}
        assert all(entry.command != lost for entry in node.log)
    cluster.check_log_matching()


def test_restart_keeps_term_vote_and_log():
    cluster = Cluster(size=3, seed=5)
    assert cluster.submit("set", "x", 1)
    follower = next(n for n in cluster.nodes.values() if n.role != Role.LEADER)
    term, log = follower.current_term, list(follower.log)
    follower.crash()
    follower.restart()
    assert follower.current_term == term and follower.log == log  # persistent state survived
    assert follower.commit_index == 0 and follower.state_machine.data == {}  # volatile state did not
    cluster.run(300)
    assert follower.state_machine.data == {"x": 1}


def test_retried_command_is_applied_once():
    cluster = Cluster(size=3, seed=6)
    cluster.wait_for_leader()
    leader = cluster.nodes[cluster.leader()]
    command = Command("set", "counter", 1, client="c", seq=1)
    leader.submit(command)
    leader.submit(command)  # the client retried
    cluster.run(300)
    for node in cluster.nodes.values():
        assert node.state_machine.duplicates_ignored == 1
        assert node.state_machine.data == {"counter": 1}


def test_same_seed_same_history():
    def history(seed):
        cluster = Cluster(size=5, seed=seed)
        cluster.submit("set", "x", 1)
        cluster.crash(cluster.leader())
        cluster.submit("set", "y", 2)
        return cluster.events

    assert history(7) == history(7)
    assert history(7) != history(8)
