# Testing a consensus algorithm

Consensus bugs hide in rare interleavings: a message delayed past a timeout, a partition that
heals at the wrong moment. Unit tests that run one happy path miss them. This repository uses
four layers.

## 1. A deterministic simulator

[`sim.py`](../src/raftlab/sim.py) replaces real time with a priority queue of events and draws all
randomness (latencies, losses, election timeouts) from one seeded generator. Consequences:

- every run with the same seed produces exactly the same history
  (`test_same_seed_same_history`);
- a failing random run is reported with its seed and can be replayed and inspected;
- seconds of simulated time run in milliseconds, so hundreds of histories fit in a CI job.

## 2. Invariants checked all the time

`Cluster.run` checks the four safety properties of Figure 3 of the Raft paper every 5 ms of
simulated time: election safety, log matching, leader completeness and state machine safety.
A violation raises `SafetyViolation` with the node and log index involved.

## 3. Randomised fault injection

[`chaos.py`](../src/raftlab/chaos.py) alternates client writes with random crashes, restarts,
partitions and heals, on a network that loses up to 25% of messages. After the faults stop it
checks two more things:

- **liveness**: a leader is elected and a new write commits within 5 s of simulated time;
- **durability**: every write the client was told had succeeded is on every node.

Writes whose outcome the client never learned (it timed out) are allowed to be either present or
absent: a real client cannot know either, which is why idempotent retries matter.

## 4. Testing the tests

A checker that never fails proves nothing. Two checks keep the harness honest:

- `test_checker_catches_a_planted_voting_bug` makes nodes vote for candidates with out-of-date
  logs (breaking section 5.4.1). The fault injector must report a violation, and it does on the
  first seeds.
- `test_figure8.py` replays Figure 8 with message delivery controlled by hand, once with the
  paper's commit rule (no violation) and once with the tempting wrong rule (the checker reports
  that a committed entry was later replaced).

Random testing alone did not find the Figure 8 bug: the leader's no-op entry (section 8)
protects against it, which is exactly why the paper recommends it. The scripted replay switches
the no-op off to expose the bug.

## A bug the fault injector found

During development, two of 750 random runs failed the liveness check: after recovery, a node
had still not applied the final write one second later. The event log showed a run of elections
by nodes whose logs were too old to win, each with a higher term than the last.

The cause was one line. When a node saw a higher term in any message, it **restarted its
election timer**. Figure 2 of the paper restarts the timer only when a node hears from the
current leader or grants a vote. With the extra reset, every hopeless candidate pushed back the
timer of the up-to-date node that could have won, so elections dragged on. Removing the reset
(only a deposed leader, which has no election timer running, starts one) fixed both runs, and the
750 histories then passed. Safety had never been at risk; only progress was.

The lesson: liveness bugs are as real as safety bugs, and only an end-to-end liveness check
after the faults stop will catch them.

## References

- Ongaro & Ousterhout (2014), Figures 2, 3 and 8: <https://raft.github.io/raft.pdf>
- Jepsen, an independent project that tests distributed databases with fault injection:
  <https://jepsen.io/>
