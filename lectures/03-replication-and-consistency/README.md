# Lecture 3 · Replication and consistency

## Learning goals

By the end of this lecture you can:

1. compare **single-leader**, **multi-leader** and **leaderless** replication;
2. explain the trade-off between **synchronous** and **asynchronous** replication;
3. recognise the anomalies caused by **replication lag** and the session guarantees that fix them;
4. choose quorum sizes **N, W, R** and say what they guarantee;
5. place **linearizability**, **causal** and **eventual** consistency on a spectrum, and state the
   **CAP** and **PACELC** trade-offs precisely.

## 1. Why replicate

Keeping copies of the same data on several machines gives **fault tolerance** (survive a dead
node or data centre), **read scalability** (spread reads over copies) and **lower latency** (a
copy near each user). The whole difficulty is keeping the copies consistent **while data
changes**, over the unreliable network of lecture 1.

## 2. Three replication architectures

```mermaid
flowchart LR
    subgraph single [Single leader]
        C1([client]) -->|writes| L1[leader]
        L1 --> F1[follower]
        L1 --> F2[follower]
    end
    subgraph multi [Multi-leader]
        La[leader DC A] <-->|async| Lb[leader DC B]
    end
    subgraph leaderless [Leaderless]
        C2([client]) --> R1[replica]
        C2 --> R2[replica]
        C2 --> R3[replica]
    end
```

| Architecture | How writes work | Used by | Main difficulty |
|---|---|---|---|
| **Single leader** | all writes go to one leader, which streams them to followers | PostgreSQL, MySQL, MongoDB, Kafka partitions, etcd | failover: choosing a new leader safely (lecture 4) |
| **Multi-leader** | each data centre has a leader; leaders exchange writes | multi-region databases, offline-first apps, collaborative editors | **write conflicts** between leaders |
| **Leaderless** | the client writes to several replicas and reads from several | Dynamo, Cassandra, Riak | quorums, repair, concurrent writes |

## 3. Synchronous or asynchronous

- **Synchronous**: the leader waits until followers confirm before acknowledging the write. A
  confirmed write survives the leader's failure, but one slow follower slows every write, and an
  unreachable one blocks them.
- **Asynchronous**: the leader acknowledges immediately and replicates in the background. Fast and
  available, but a leader crash can **lose acknowledged writes**, and followers **lag**.
- **Semi-synchronous**: wait for *one* follower (or a majority). Raft's majority commit (lecture 4)
  is this idea made safe.

## 4. Replication lag and session guarantees

With asynchronous followers, a read can return old data. If the system stops accepting writes,
followers eventually catch up: **eventual consistency**. But "eventually" has no bound, and users
notice anomalies long before. Terry et al. (1994) named the guarantees a *session* needs:

| Guarantee | Anomaly it prevents |
|---|---|
| **Read your writes** | you save your profile, reload, and your change is gone |
| **Monotonic reads** | you see a comment, refresh, and it disappears (second read hit a staler replica) |
| **Consistent prefix** | you see an answer before the question it replies to |
| **Writes follow reads** | your reply is applied before the post you replied to |

### Example 2 (run it first): replication lag

[`examples/replication_lag.py`](examples/replication_lag.py): a leader with two asynchronous
followers that lag 20 ms and 120 ms.

```console
t=10 ms    read from F1 without a token: 'Thandi'   <- the user's own write is missing
           read from F1 with token v1:   'Thandi Nkosi' (served by leader)
t=30 ms    read from F1: 'Thandi Nkosi' (v1), then from F2: 'Thandi' (v0)
           <- monotonic reads violated: the second read is older than the first
```

The fix shown is a **session token**: the client remembers the highest version it has written or
read, and a replica that is behind that version does not answer (the read goes to the leader or
waits). MongoDB's causally consistent sessions and Azure Cosmos DB's *session* consistency level
work this way.

## 5. Quorums: N, W, R

In leaderless replication each value lives on **N** replicas. A write is sent to all of them and
succeeds when **W** acknowledge; a read asks **R** replicas and keeps the newest version.

If **W + R > N**, every read quorum overlaps every write quorum in at least one replica, so a
read sees the latest acknowledged write. Common choice: N = 3, W = 2, R = 2. Smaller W or R
are faster and tolerate more unreachable replicas (a write needs only W of N), but reads may be
stale. Replicas that missed writes are brought up to date by **read repair** (a read writes the
newest version back to stale replicas it contacted) and **anti-entropy** (background comparison,
for example with Merkle trees).

### Example 1: counting stale reads

[`examples/quorums.py`](examples/quorums.py) runs 4,000 random operations on N = 3 replicas, where
each write reaches only W replicas in time:

```console
 W  R  read repair W+R>N    stale reads   tolerates down: writes / reads
 1  1  no          no        1366 (67.7%)   2 / 2
 1  2  no          no         725 (36.8%)   2 / 1
 1  2  yes         no         449 (22.8%)   2 / 1
 2  2  no          yes          0 ( 0.0%)   1 / 1
 3  1  no          yes          0 ( 0.0%)   0 / 2
```

Caveat: W + R > N is necessary but not sufficient for linearizability. With concurrent writes,
sloppy quorums, or a write that failed on some replicas but succeeded on others, quorum systems
can still return surprising results. Truly linearizable replication needs consensus (lecture 4).

## 6. Consistency models

A consistency model is a contract: which results a read may return, given the writes so far.
From strongest to weakest:

| Model | Promise | Cost |
|---|---|---|
| **Linearizability** (Herlihy & Wing, 1990) | the system behaves as if there were a single copy and every operation took effect at one instant between its start and its end | coordination on every write (and on reads, or leases); unavailable on the minority side of a partition |
| **Sequential** | all nodes see operations in the same order, consistent with each client's own order | still needs a global order |
| **Causal** | operations that are causally related (lecture 2) are seen by everyone in that order; concurrent ones may be seen in any order | needs dependency tracking, but stays available during partitions |
| **Eventual** | if writes stop, replicas converge | cheap and always available; no promise about *what* you read meanwhile |

Linearizability is what you want for a lock, a leader lease, a unique username or a bank
balance check; eventual consistency is fine for a like counter or a product view count.

## 7. CAP and PACELC, stated precisely

**CAP** (Brewer's conjecture, proven by Gilbert & Lynch, 2002): when a **network partition**
happens, a replicated system must choose between **consistency** (here meaning linearizability)
and **availability** (every non-failed node answers every request). It is *not* "pick two of
three": partitions are not optional, so the real choice is what to do *during* one:

- **CP**: refuse requests on the side that cannot reach a majority (etcd, ZooKeeper, Raft-based
  systems, Spanner);
- **AP**: keep answering everywhere and reconcile later (Dynamo-style stores, DNS, caches).

**PACELC** (Abadi, 2012) adds the more common case: if there is a **P**artition, choose **A** or
**C**; **E**lse, in normal operation, choose between **L**atency and **C**onsistency, because
waiting for replicas costs time even when nothing is broken. DynamoDB and Cassandra are PA/EL by
default; Spanner and etcd are PC/EC.

## Key takeaways

- Replication is about **keeping copies in step while data changes**, over an unreliable network.
- Asynchronous replication is fast but lags; name the anomaly you are seeing and apply the matching
  **session guarantee**.
- **W + R > N** makes read and write quorums overlap; it is a tunable trade-off between latency,
  availability and staleness.
- Consistency is a spectrum; pick the weakest model that keeps your application correct.
- CAP is about behaviour **during a partition**; PACELC reminds you that consistency costs latency
  all the time.

## Exercises

1. In `quorums.py`, try N = 5 with (W, R) = (3, 3) and (2, 3). Before running, predict which one
   returns stale reads.
2. A system uses N = 3, W = 2, R = 2. One replica is down and another is slow. Can it still accept
   writes? Serve reads? What changes if two replicas are down?
3. In `replication_lag.py`, implement "read your writes" differently: always read from the leader
   for one minute after the user's last write. What does this cost, and when does it fail?
4. For each feature, choose a consistency model and justify it: user registration with unique
   usernames; a social-media like counter; a shopping cart; a seat booking for a concert.
5. Explain why a system that "chooses CA" in the CAP sense does not exist for a replicated database
   spanning two data centres.

## References

- Terry, D.B. et al. 1994. Session guarantees for weakly consistent replicated data. *PDIS 1994*:
  140–149. <https://doi.org/10.1109/PDIS.1994.331722>
- Herlihy, M.P. & Wing, J.M. 1990. Linearizability: a correctness condition for concurrent objects.
  *ACM TOPLAS*, 12(3): 463–492. <https://doi.org/10.1145/78969.78972>
- Gilbert, S. & Lynch, N. 2002. Brewer's conjecture and the feasibility of consistent, available,
  partition-tolerant web services. *ACM SIGACT News*, 33(2): 51–59.
  <https://doi.org/10.1145/564585.564601>
- Abadi, D. 2012. Consistency tradeoffs in modern distributed database system design.
  *IEEE Computer*, 45(2): 37–42. <https://doi.org/10.1109/MC.2012.33>
- Vogels, W. 2009. Eventually consistent. *Communications of the ACM*, 52(1): 40–44.
  <https://doi.org/10.1145/1435417.1435432>
- DeCandia, G. et al. 2007. Dynamo: Amazon's highly available key-value store. *SOSP '07*.
  <https://doi.org/10.1145/1294261.1294281>
- MongoDB manual: [Causal consistency and read and write concerns](https://www.mongodb.com/docs/manual/core/causal-consistency-read-write-concerns/).
- Apache Cassandra documentation: [Dynamo (replication, quorums, repair)](https://cassandra.apache.org/doc/latest/cassandra/architecture/dynamo.html).
- Kleppmann, M. 2017. *Designing Data-Intensive Applications*, chapters 5 and 9.

[Course index](../README.md) · Previous: [Lecture 2](../02-time-clocks-and-ordering/README.md) ·
Next: [Lecture 4 · Consensus with Raft](../04-consensus-with-raft/README.md)
