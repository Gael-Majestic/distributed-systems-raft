# Lecture 6 · Distributed transactions

## Learning goals

By the end of this lecture you can:

1. explain **atomic commit** and why it is hard when data lives on several nodes;
2. walk through **two-phase commit**, and explain why it **blocks** when the coordinator fails;
3. explain how modern databases make commit fault-tolerant by combining 2PC with **consensus**;
4. design a **saga** with compensating actions, and name what it gives up (isolation);
5. use the **transactional outbox** to update a database and publish an event reliably.

## 1. The problem: all or nothing, across machines

A money transfer debits an account in one database and credits one in another. **Atomicity**
requires that either both happen or neither does, even if a node crashes or the network fails
halfway. On one machine the database's write-ahead log provides this. Across machines, each node
can only commit *its own* part, and each must learn the others' fate over an unreliable network:
this is the **atomic commit** problem, a form of consensus (lecture 4) in which *every* participant
has a veto.

## 2. Two-phase commit (2PC)

```mermaid
sequenceDiagram
    participant C as Coordinator
    participant A as Bank A
    participant B as Bank B
    C->>A: PREPARE
    C->>B: PREPARE
    A-->>C: YES (change on disk, rows locked)
    B-->>C: YES
    Note over C: write COMMIT to the log (point of no return)
    C->>A: COMMIT
    C->>B: COMMIT
    Note over A,B: apply, release locks
```

1. **Prepare.** The coordinator asks every participant to prepare. A participant that votes YES
   first makes its changes durable (but not visible) and keeps the rows locked; its YES is a
   **promise**: it will commit if told to, even after a crash and restart.
2. **Decide.** If all vote YES, the coordinator writes COMMIT to its log, otherwise ABORT. Writing
   the decision is the **commit point**.
3. **Complete.** It sends the decision; participants apply it and release their locks. Messages are
   retried until acknowledged.

Real implementations: XA transactions in Java EE and many databases, PostgreSQL's
`PREPARE TRANSACTION` / `COMMIT PREPARED`, and the internal commit of distributed databases.

### The blocking problem

A participant that voted YES has given up its right to decide alone. If the coordinator crashes
after collecting the votes, the participant **cannot commit** (another participant may have voted
NO) and **cannot abort** (the coordinator may already have logged COMMIT and told someone else). It
is **in doubt**, and it must keep its locks until the coordinator recovers. Other transactions that
need those rows wait too.

### Example 1: 2PC with a coordinator crash

[`examples/two_phase_commit.py`](examples/two_phase_commit.py)

```console
1. Every participant votes YES
   bank-a: committed, bank-b: committed, ledger: committed
2. bank-b votes NO (say, insufficient funds)
   bank-a: aborted, bank-b: aborted, ledger: aborted
3. The coordinator logs COMMIT, then crashes before sending it
   at t=400 ms (coordinator down): bank-a: prepared, bank-b: prepared, ledger: prepared
   after it recovers and reads its log: bank-a: committed, bank-b: committed, ledger: committed
   rows stayed locked for up to 497 ms (vs 13 ms normally)
```

**Three-phase commit** (Skeen, 1981) adds a phase to avoid blocking, but only under a synchronous
network model: with real network delays and partitions it can reach inconsistent decisions, so it
is rarely used.

## 3. Making the coordinator fault-tolerant

The real fix is to stop depending on a **single** coordinator: replicate its decision log with
**consensus** (lecture 4). Google Spanner runs 2PC between partitions where each participant and
the coordinator is itself a Paxos group; CockroachDB stores the transaction record in a Raft group
(and optimises the common case with "parallel commits"). If the coordinator's leader fails, another
replica already has the log and finishes the protocol. Gray and Lamport's **Paxos Commit** (2006)
analyses this combination.

Even then, distributed transactions cost extra round trips and hold locks across the network, so
architectures that span many independent services usually avoid them.

## 4. Sagas

A **saga** (Garcia-Molina & Salem, 1987) is a sequence of **local** transactions T1, T2, …, Tn, each
committed immediately in its own service. For every step there is a **compensating transaction**
C1, …, Cn that semantically undoes it (refund a payment, release a reservation, send a
cancellation email). If step Tk fails, the saga runs Ck−1, …, C1.

- **Orchestration**: a central orchestrator calls each step and decides what to do next (easier to
  follow; tools such as Temporal, AWS Step Functions).
- **Choreography**: each service reacts to the previous service's event (looser coupling, harder to
  trace).

### Example 2: an order saga

[`examples/saga.py`](examples/saga.py): reserve stock → charge card → book courier.

```console
order-4: reserve stock ok
order-4: charge card ok
order-4: book courier FAILED (no courier for Windhoek)
order-4:   compensated 'charge card'
order-4:   compensated 'reserve stock'
order-2: reserve stock ok
order-3: reserve stock FAILED (camera out of stock)
order-2: charge card FAILED (card declined)
order-2:   compensated 'reserve stock'
```

**What sagas give up: isolation (the I in ACID).** Intermediate states are visible: order 3 was
refused because order 2 was holding the last camera, a reservation that was later undone. Designs
cope with *semantic locks* (mark the item "pending"), by ordering steps so the step most likely to
fail comes first, or by accepting and correcting such anomalies.

**Rules for compensations:** they must be **idempotent** (they will be retried, lecture 1), they
must eventually succeed (a refund cannot be "declined"), and some actions cannot be undone at all
(an email already sent can only be followed by an apology).

## 5. The dual-write problem and the transactional outbox

A service often must update its database **and** publish an event (to Kafka, a queue) so other
services react: this is how choreographed sagas move forward. Doing both separately is a **dual
write**: if the process crashes between the two, the database and the event stream disagree, and
no ordering of the two calls fixes it.

The **transactional outbox**: in the *same local transaction* as the business change, insert the
event into an `outbox` table. A separate relay (a poller, or change data capture such as Debezium
reading the database log) publishes outbox rows and marks them sent. Publishing may repeat after a
crash, so consumers must **deduplicate** (idempotency keys again). This gives **effectively-once**
processing: at-least-once delivery plus idempotent consumers. Kafka's "exactly-once semantics" is
the same idea implemented inside Kafka (idempotent producers and transactions), and it holds only
within Kafka.

## 6. Choosing

| Approach | Atomic | Isolated | Blocks on failure | Typical use |
|---|---|---|---|---|
| Local ACID transaction | yes | yes | no | everything inside one database: prefer this when you can |
| 2PC (XA) with one coordinator | yes | yes | **yes** | a few databases under one operator |
| 2PC over consensus groups | yes | yes | only if a majority is lost | distributed SQL (Spanner, CockroachDB) |
| Saga + outbox | eventually, by compensation | **no** | no | business processes across microservices |

The best distributed transaction is often the one you avoid: draw service boundaries so that data
which must change atomically lives in one service and one database.

## Key takeaways

- Atomic commit across nodes is consensus where everyone can veto.
- **2PC** is correct and widely used, but a YES vote is a promise that leaves participants **in
  doubt**, holding locks, while the coordinator is down.
- Replicating the coordinator with **consensus** removes the single point of blocking.
- **Sagas** trade isolation for availability and independence; compensations must be idempotent.
- Never dual-write: use a **transactional outbox** and idempotent consumers for effectively-once
  processing.

## Exercises

1. In `two_phase_commit.py`, make the coordinator crash *before* writing its decision. After it
   recovers, what is the only safe decision, and why?
2. Bank A voted YES and has been in doubt for an hour. An operator proposes to "just commit it". What
   could go wrong? What information would make it safe?
3. In `saga.py`, reorder the steps so that payment happens before reserving stock. Which anomaly
   disappears and which new one appears?
4. Design the compensations for a travel-booking saga: flight, hotel, car. Which step should run
   first, and why? Which compensation might fail, and what then?
5. A service writes an order to PostgreSQL and then publishes `OrderPlaced` to Kafka. List every
   crash point and what goes wrong at each. Then design the outbox table and the relay.

## References

- Gray, J. 1978. Notes on data base operating systems. In *Operating Systems: An Advanced Course*,
  LNCS 60: 393–481. Springer. <https://doi.org/10.1007/3-540-08755-9_9> (two-phase commit)
- Skeen, D. 1981. Nonblocking commit protocols. *SIGMOD '81*: 133–142.
  <https://doi.org/10.1145/582318.582339>
- Garcia-Molina, H. & Salem, K. 1987. Sagas. *SIGMOD '87*: 249–259.
  <https://doi.org/10.1145/38713.38742>
- Gray, J. & Lamport, L. 2006. Consensus on transaction commit. *ACM TODS*, 31(1): 133–160.
  <https://doi.org/10.1145/1132863.1132867>
- Corbett, J.C. et al. 2012. Spanner: Google's globally-distributed database. *OSDI '12*.
  <https://www.usenix.org/conference/osdi12/technical-sessions/presentation/corbett>
- PostgreSQL documentation: [PREPARE TRANSACTION](https://www.postgresql.org/docs/current/sql-prepare-transaction.html).
- Microsoft Azure Architecture Center: [Saga distributed transactions pattern](https://learn.microsoft.com/en-us/azure/architecture/patterns/saga).
- Richardson, C. [Pattern: Transactional outbox](https://microservices.io/patterns/data/transactional-outbox.html).
- Apache Kafka documentation: [Message delivery semantics](https://kafka.apache.org/documentation/#semantics).
- Kleppmann, M. 2017. *Designing Data-Intensive Applications*, chapters 7, 9 and 11.

[Course index](../README.md) · Previous: [Lecture 5](../05-partitioning-and-sharding/README.md)
