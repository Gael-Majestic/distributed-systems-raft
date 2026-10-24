"""Randomised fault injection: many seeds, safety checked continuously, liveness at the end."""

import pytest

from raftlab import raft
from raftlab.chaos import run_chaos
from raftlab.cluster import SafetyViolation


@pytest.mark.parametrize("seed", range(25))
def test_chaos_five_nodes(seed):
    report = run_chaos(seed, size=5, drop_rate=0.05)
    assert report.faults > 0


@pytest.mark.parametrize("seed", range(10))
def test_chaos_lossy_network(seed):
    run_chaos(seed, size=5, drop_rate=0.25)


@pytest.mark.parametrize("size", [3, 7])
def test_chaos_other_cluster_sizes(size):
    for seed in range(5):
        run_chaos(seed, size=size, drop_rate=0.1)


def test_checker_catches_a_planted_voting_bug(monkeypatch):
    """Sanity check of the test harness itself: if nodes vote for candidates whose logs are out
    of date (breaking section 5.4.1), the chaos runs must report a safety violation."""
    monkeypatch.setattr(raft.RaftNode, "_candidate_log_is_current", lambda self, msg: True)
    caught = 0
    for seed in range(10):
        try:
            run_chaos(seed, drop_rate=0.1)
        except (SafetyViolation, AssertionError):
            caught += 1
    assert caught >= 3
