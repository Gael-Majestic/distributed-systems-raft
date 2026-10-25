# Distributed Systems: Raft on a Deterministic Simulator

[![CI](https://github.com/Gael-Majestic/distributed-systems-raft/actions/workflows/ci.yml/badge.svg)](https://github.com/Gael-Majestic/distributed-systems-raft/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13%20%7C%203.14-blue)
![Dependencies](https://img.shields.io/badge/runtime%20dependencies-none-brightgreen)

An implementation of the **Raft consensus algorithm** (Ongaro & Ousterhout, 2014), tested the way
distributed systems should be: on a **deterministic network simulator** that can lose, delay and
reorder messages, crash and restart nodes, and partition the network, with Raft's **safety
properties checked continuously**. The repository also contains **Lamport and vector clocks** and
**consistent hashing** with virtual nodes.

- Leader election with randomised timeouts, log replication, the commit rule of section 5.4.2,
  the leader's no-op entry, persistence across crashes, fast log backtracking, and exactly-once
  client commands.
- A Jepsen-style fault injector: hundreds of random histories of crashes, partitions and lossy
  links, each one replayable from its seed.
- A step-by-step replay of **Figure 8** of the Raft paper, showing that the "obvious" commit rule
  loses a committed entry and the paper's rule does not.

## Course: six lectures on distributed systems

[`lectures/`](lectures/README.md) is a short course on the ideas every engineer working with
databases, Kafka, Kubernetes or microservices needs. Each lecture explains the concepts and proves
them with runnable examples on this repository's simulator; every example asserts its claims and
runs in CI.

| # | Lecture | Examples |
|---|---|---|
| 1 | [Why distributed systems are hard](lectures/01-why-distributed-systems-are-hard/README.md) | retries and idempotency keys; failure-detector timeouts |
| 2 | [Time, clocks and ordering](lectures/02-time-clocks-and-ordering/README.md) | last-write-wins under clock skew; Lamport vs vector clocks |
| 3 | [Replication and consistency](lectures/03-replication-and-consistency/README.md) | N/W/R quorums and stale reads; replication lag and session guarantees |
| 4 | [Consensus with Raft](lectures/04-consensus-with-raft/README.md) | why majorities; Raft under crashes and a partition |
| 5 | [Partitioning (sharding)](lectures/05-partitioning-and-sharding/README.md) | modulo vs consistent hashing; hot keys and salting |
| 6 | [Distributed transactions](lectures/06-distributed-transactions/README.md) | two-phase commit and blocking; a saga with compensations |

## Quick start

```bash
git clone https://github.com/Gael-Majestic/distributed-systems-raft.git
cd distributed-systems-raft
python -m pip install -e ".[dev]"
python -m pytest          # 67 tests, including every lecture example
mypy                      # strict type check of src/
raftlab demo              # narrated scenario with an event timeline
raftlab chaos --seeds 100 # randomised fault injection
raftlab ring              # consistent hashing experiment
```

## What the demo shows

```text
== The leader n1 crashes; the others notice missing heartbeats and elect a new leader
t=  440.0ms  n1  crashed
t=  588.9ms  n2  starts an election for term 2
t=  601.9ms  n2  becomes LEADER for term 2 with votes ['n2', 'n3', 'n5']

== Partition: n2 is cut off with one follower; the three others elect a leader and keep writing
t=  925.0ms  --  network partitioned into [['n1', 'n2'], ['n3', 'n4', 'n5']]
t= 1062.7ms  n4  starts an election for term 3
t= 1075.5ms  n4  becomes LEADER for term 3 with votes ['n3', 'n4', 'n5']
n2 still thinks it leads, but its write at index 7 is not committed (commit index 6)

== The partition heals: the old leader sees a higher term, steps down, and its uncommitted write is replaced
t= 1761.5ms  n2  sees term 3: steps down to follower
n1: term  3  follower  {'a': 1, 'b': 2, 'c': 3, 'd': 4, 'e': 5}
n2: term  3  follower  {'a': 1, 'b': 2, 'c': 3, 'd': 4, 'e': 5}
...
safety properties held throughout; 500 messages sent
```

```text
$ raftlab chaos --seeds 100
100 randomised runs of a 5-node cluster with 5% message loss in 8.4 s
  faults injected:       1613
  leader elections:      501
  writes acknowledged:   481 (all present on every node at the end)
  writes with unknown outcome (client timed out): 344
  safety violations:     0
```

## How it is tested

| Level | What | Where |
|---|---|---|
| Invariants | Election safety, log matching, leader completeness and state machine safety (Raft paper, Figure 3), checked every 5 ms of simulated time | [`cluster.py`](src/raftlab/cluster.py) |
| Scenarios | election, replication, leader crash, minority partition, restart with persistent state, duplicate commands, determinism | [`test_raft_scenarios.py`](tests/test_raft_scenarios.py) |
| Paper replay | Figure 8, with delivery controlled message by message | [`test_figure8.py`](tests/test_figure8.py) |
| Fault injection | 45 seeded random histories in CI (3, 5 and 7 nodes, up to 25% loss); liveness and durability checked after recovery | [`test_chaos.py`](tests/test_chaos.py) |
| Testing the tests | a planted voting bug must be caught by the checker | [`test_chaos.py`](tests/test_chaos.py) |
| Types | `mypy --strict` over the whole package, in CI | [`pyproject.toml`](pyproject.toml) |

Before release the fault injector ran 750 histories (3 to 7 nodes, up to 25% message loss,
latencies of 1 to 120 ms that reorder messages heavily) with no violation. It also found a real
bug during development; the story is in [docs/testing.md](docs/testing.md).

## Design notes

- **Time is simulated.** Events wait in a priority queue and all randomness comes from one seeded
  generator, so every run is reproducible and a failing seed can be debugged step by step
  ([`sim.py`](src/raftlab/sim.py)).
- **The code follows Figure 2 of the paper**, rule by rule, with section references in comments
  ([`raft.py`](src/raftlab/raft.py)). A walkthrough is in [docs/raft.md](docs/raft.md).
- **Crash model.** Only the paper's persistent state (`currentTerm`, `votedFor`, the log)
  survives a crash; the commit index and the state machine are rebuilt from the log.
- **Clients get exactly-once semantics.** Commands carry a client id and sequence number, and
  the state machine ignores duplicates of retried commands (paper, section 8).
- **Not implemented** (and listed as exercises): log compaction and snapshots, membership
  changes, PreVote, and leader leases for fast reads.

## Layout

```text
src/raftlab/
  sim.py        discrete-event simulator and lossy, partitionable network
  raft.py       the Raft node (Figure 2)
  kv.py         replicated key-value state machine with duplicate detection
  cluster.py    cluster harness, fault injection API and safety checker
  chaos.py      randomised fault injection with liveness and durability checks
  clocks.py     Lamport clocks and vector clocks
  hashring.py   consistent hashing with virtual nodes and replica lists
  cli.py        the `raftlab` command
docs/           walkthroughs and exercises
lectures/       the six-lecture course, with runnable examples
tests/          67 tests (including every lecture example)
```

## References

Primary sources used for this implementation:

- Ongaro, D. & Ousterhout, J. 2014. In search of an understandable consensus algorithm (extended
  version). <https://raft.github.io/raft.pdf>. Conference version: *USENIX ATC 2014*,
  <https://www.usenix.org/conference/atc14/technical-sessions/presentation/ongaro>
- The Raft website, with the paper, the dissertation and visualisations: <https://raft.github.io/>
- Lamport, L. 1978. Time, clocks, and the ordering of events in a distributed system.
  *Communications of the ACM*, 21(7): 558–565. <https://doi.org/10.1145/359545.359563>
- Karger, D. et al. 1997. Consistent hashing and random trees. *STOC '97*: 654–663.
  <https://doi.org/10.1145/258533.258660>
- DeCandia, G. et al. 2007. Dynamo: Amazon's highly available key-value store. *SOSP '07*:
  205–220. <https://doi.org/10.1145/1294261.1294281>
- Python documentation: [`heapq`](https://docs.python.org/3/library/heapq.html),
  [`random`](https://docs.python.org/3/library/random.html),
  [`bisect`](https://docs.python.org/3/library/bisect.html),
  [`hashlib`](https://docs.python.org/3/library/hashlib.html)

## How this was built

Written with the help of Claude Code (Anthropic's AI coding assistant). I reviewed the code, ran
the tests and the demos, and can explain each design choice.

## Licence

[MIT](LICENSE) © 2026 Kalala Gaël Kapia
