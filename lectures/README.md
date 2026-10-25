# Distributed systems: six lectures you need to know

A short course on the ideas behind every distributed system you will build or operate: databases
with replicas, Kafka, Kubernetes, microservices. Each lecture explains the concepts, then proves
them with **runnable examples** on this repository's deterministic simulator. Every example
asserts what the lecture claims, and CI runs all of them, so the outputs shown in the lectures
are real.

| # | Lecture | You will learn | Examples |
|---|---|---|---|
| 1 | [Why distributed systems are hard](01-why-distributed-systems-are-hard/README.md) | partial failure, unreliable networks, failure models, retries and idempotency, timeouts, the Two Generals | retries with and without idempotency keys; choosing a failure-detector timeout |
| 2 | [Time, clocks and ordering](02-time-clocks-and-ordering/README.md) | clock drift and NTP, monotonic vs wall clocks, happened-before, Lamport and vector clocks, concurrent writes | last-write-wins losing data under clock skew; Lamport vs vector clocks |
| 3 | [Replication and consistency](03-replication-and-consistency/README.md) | leader, multi-leader, leaderless; sync vs async; replication lag; quorums; consistency models; CAP and PACELC | stale reads with N/W/R quorums and read repair; read-your-writes and monotonic reads |
| 4 | [Consensus with Raft](04-consensus-with-raft/README.md) | what consensus solves, FLP, majorities, Raft's terms, elections, log replication and commit | why majorities intersect; a Raft cluster under crashes and a partition |
| 5 | [Partitioning (sharding)](05-partitioning-and-sharding/README.md) | key-range vs hash partitioning, consistent hashing, virtual nodes, hot spots, routing, rebalancing | keys moved when a node joins; hot keys and salting |
| 6 | [Distributed transactions](06-distributed-transactions/README.md) | atomic commit, two-phase commit and blocking, commit over consensus, sagas, the transactional outbox | 2PC with a coordinator crash; an order saga with compensations |

The lectures build on each other: lecture 1's "a timeout does not mean failure" reappears in Raft
(lecture 4) and in sagas (lecture 6); lecture 2's logical clocks become Raft's terms; lecture 3's
CAP trade-off is what Raft chooses when it loses its majority.

## How to follow the course

```bash
git clone https://github.com/Gael-Majestic/distributed-systems-raft.git
cd distributed-systems-raft
python -m pip install -e ".[dev]"

# run any example
python lectures/01-why-distributed-systems-are-hard/examples/retries_and_idempotency.py

# run them all (each one checks its own claims)
python -m pytest tests/test_lectures.py -v
```

For each lecture: read the text, run the examples, then change a parameter as the exercises
suggest and predict the result before you run it again. Everything is deterministic: the same
seed gives the same history, so you can rerun any scenario exactly.

Prerequisites: Python, and basic networking (what a message, a request and a timeout are). No
prior distributed-systems knowledge is assumed.

## Where to go next

- The Raft implementation itself: [`docs/raft.md`](../docs/raft.md) walks through the code, and
  [`docs/testing.md`](../docs/testing.md) explains how a consensus algorithm is tested.
- Martin Kleppmann, *Designing Data-Intensive Applications* (O'Reilly, 2017), the best single book
  on these topics, and his [Distributed Systems lecture series](https://www.cl.cam.ac.uk/teaching/2122/ConcDisSys/)
  at the University of Cambridge.
- MIT 6.5840 (formerly 6.824) [Distributed Systems](https://pdos.csail.mit.edu/6.824/), with labs
  that build Raft in Go.
- The primary papers cited at the end of each lecture.
