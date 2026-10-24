"""Figure 8 of the Raft paper, replayed step by step.

A leader may only commit an entry by counting replicas if the entry is from its own term
(section 5.4.2). This test plays the paper's scenario with message delivery controlled by hand.
With a commit rule that also counts older-term entries, an entry is committed and then
overwritten by a later leader: the safety checker reports it. With the correct rule nothing is
committed too early and no violation occurs.

The leader's no-op entry (section 8) would hide the problem, so it is switched off here.
"""

from dataclasses import dataclass, field

import pytest

from raftlab.cluster import Cluster, SafetyViolation
from raftlab.kv import Command
from raftlab.raft import RaftNode, Role
from raftlab.sim import Network


@dataclass
class ManualNetwork(Network):
    """Queues messages instead of delivering them; the test decides who can talk."""

    queue: list = field(default_factory=list)

    def send(self, src, dst, message):
        self.queue.append((src, dst, message))

    def flush(self, *group: str) -> None:
        allowed = set(group)
        while True:
            ready = [m for m in self.queue if m[0] in allowed and m[1] in allowed]
            if not ready:
                return
            for item in ready:
                self.queue.remove(item)
                src, dst, message = item
                if self.nodes[dst].alive:
                    self.nodes[dst].receive(message)

    def drop_all(self) -> None:
        self.queue.clear()


def buggy_advance_commit(self: RaftNode) -> None:
    """The tempting but wrong rule: commit whatever a majority stores, whatever its term."""
    for index in range(self.last_index, self.commit_index, -1):
        if 1 + sum(1 for p in self.peers if self.match_index[p] >= index) >= self.majority:
            self.commit_index = index
            self._apply_committed()
            return


def play_figure_8() -> Cluster:
    cluster = Cluster(size=5, seed=0)
    net = ManualNetwork(cluster.sim)
    net.nodes = cluster.network.nodes
    cluster.network = net
    s1, s2, s3, s4, s5 = (cluster.nodes[f"n{i}"] for i in range(1, 6))
    for node in cluster.nodes.values():
        node.network = net
        node.leader_noop = False

    def elect(node, *voters):
        # A voter that already voted in a term refuses a second candidate, so a node may need a
        # second attempt (in a higher term) to win, as after an election timeout in real life.
        for _attempt in range(3):
            node._start_election()
            net.flush(node.node_id, *voters)
            if node.role == Role.LEADER:
                break
        assert node.role == Role.LEADER
        cluster.check_safety()

    # Term 1: S1 leads and replicates A everywhere.
    elect(s1, "n2", "n3", "n4", "n5")
    s1.submit(Command("set", "x", "A"))
    net.flush("n1", "n2", "n3", "n4", "n5")
    s1._broadcast_append()
    net.flush("n1", "n2", "n3", "n4", "n5")
    cluster.check_safety()

    # (a) Term 2: S1 leads again and replicates B (index 2) to S2 only, then crashes.
    s1.crash()
    s1.restart()
    elect(s1, "n2", "n3")
    s1.submit(Command("set", "x", "B"))
    net.flush("n1", "n2")
    net.drop_all()
    s1.crash()

    # (b) Term 3: S5 is elected by S3 and S4 (its term-2 attempt fails: S3 already voted for S1),
    #     writes C at index 2 locally, and crashes.
    elect(s5, "n3", "n4")
    s5.submit(Command("set", "x", "C"))
    net.drop_all()
    s5.crash()

    # (c) Term 4: S1 restarts, is elected, and copies its term-2 entry B to S3.
    #     B is now stored on a majority (S1, S2, S3).
    s1.restart()
    elect(s1, "n2", "n3")
    net.flush("n1", "n2", "n3")
    cluster.check_safety()
    s1.crash()

    # (d) Term 5: S5 restarts. Its last entry has term 3, newer than B's term 2, so S2, S3 and S4
    #     vote for it, and it overwrites index 2 with C on the majority.
    s5.restart()
    elect(s5, "n2", "n3", "n4")
    s5.submit(Command("set", "y", "D"))
    net.flush("n2", "n3", "n4", "n5")
    s5._broadcast_append()
    net.flush("n2", "n3", "n4", "n5")
    cluster.check_safety()
    return cluster


def test_correct_commit_rule_survives_figure_8():
    cluster = play_figure_8()
    s5 = cluster.nodes["n5"]
    assert s5.current_term == 5 and s5.commit_index == 3
    assert s5.log[1].command.value == "C"  # B was never committed, so replacing it is safe
    assert cluster.nodes["n1"].commit_index < 2


def test_wrong_commit_rule_loses_a_committed_entry(monkeypatch):
    monkeypatch.setattr(RaftNode, "_advance_commit", buggy_advance_commit)
    # S1 committed B at index 2 in term 4; S5 then commits C at the same index.
    with pytest.raises(SafetyViolation, match="n5 committed a different entry at index 2"):
        play_figure_8()
