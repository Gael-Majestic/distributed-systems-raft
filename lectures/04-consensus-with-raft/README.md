# Lecture 4 · Consensus with Raft

## Learning goals

By the end of this lecture you can:

1. say what **consensus** is and which everyday problems reduce to it;
2. explain the **FLP impossibility** result and how practical algorithms live with it;
3. explain why consensus uses **majority quorums**, and size a cluster for *f* failures;
4. describe Raft's **terms, leader election, log replication and commit rule**;
5. predict how a Raft cluster behaves when nodes crash or the network partitions.

## 1. The problem

**Consensus**: several nodes must agree on a value, such that

- **agreement**: no two nodes decide different values;
- **validity**: the decided value was proposed by some node;
- **termination**: every non-faulty node eventually decides.

It sounds narrow, but many problems are consensus in disguise:

| Problem | Agree on… |
|---|---|
| Leader election | who the single leader is (no split brain) |
| Replicated log / state machine | the command at each log position (lecture 3's linearizable replication) |
| Distributed lock, lease | who holds the lock now |
| Unique constraint (usernames, seat booking) | who got it first |
| Atomic commit (lecture 6) | commit or abort |
| Configuration / service discovery | the current membership and settings (etcd, ZooKeeper, Consul) |

This is why Kubernetes stores its whole state in **etcd** (Raft), why Kafka replaced ZooKeeper with
its own Raft (**KRaft**), and why CockroachDB, TiDB and YugabyteDB run one Raft group per range of
data.

## 2. FLP: why it is hard

Fischer, Lynch and Paterson (1985) proved that in a fully **asynchronous** system (no bound on
message delay), **no deterministic algorithm can guarantee consensus terminates if even one node
may crash**. Intuitively: a node that is silent may be dead or just slow (lecture 1); waiting for it
forever blocks progress, and deciding without it may conflict with what it decided.

Practical algorithms (Paxos, Raft, Zab, Viewstamped Replication) escape by splitting the
guarantee:

- **safety always**: agreement and validity hold no matter how messages are delayed or lost;
- **liveness when the network behaves**: they make progress once delays are bounded for long enough
  (partial synchrony), using timeouts and randomisation.

## 3. Majorities

A decision needs votes from a **majority** of the *n* nodes. Any two majorities share at least one
node, and that node has seen the earlier decision, so two conflicting decisions are impossible.
Smaller quorums could be disjoint: two groups could each elect a leader.

### Example 1: why majorities

[`examples/why_majority.py`](examples/why_majority.py)

```console
quorums of 3: 10 possible, 0 pairs with no node in common
quorums of 2: 10 possible, 15 pairs with no node in common
  e.g. ['n1', 'n2'] and ['n3', 'n4'] could elect two different leaders at once

 nodes n  majority  failures tolerated
       3         2                   1
       4         3                   1
       5         3                   2
```

To tolerate *f* crashed nodes you need **n = 2f + 1**: 3 nodes survive 1 failure, 5 survive 2.
A 4th node adds cost and latency without adding fault tolerance, so clusters have odd sizes.

## 4. Raft in one page

Raft (Ongaro & Ousterhout, 2014) was designed to be **understandable**: it splits consensus into
leader election, log replication and safety. This repository implements it in
[`src/raftlab/raft.py`](../../src/raftlab/raft.py); the walkthrough
[docs/raft.md](../../docs/raft.md) maps each part to the code and the paper.

```mermaid
stateDiagram-v2
    [*] --> Follower
    Follower --> Candidate: election timeout, no heartbeat
    Candidate --> Leader: votes from a majority
    Candidate --> Follower: sees a leader or a higher term
    Candidate --> Candidate: split vote, timeout, new term
    Leader --> Follower: sees a higher term
```

**Terms.** Time is divided into numbered *terms*; each has at most one leader. Every message carries
the sender's term; a node that sees a higher term updates its own and steps down to follower. A
term is a logical clock (lecture 2) and a **fencing token**: a deposed leader's messages carry an
old term and are rejected.

**Leader election.** A follower that hears no heartbeat within a *randomised* timeout (e.g.
150–300 ms) becomes a candidate, increments the term, votes for itself and asks the others. Each
node votes for at most one candidate per term, and only for a candidate whose log is **at least as
up to date** as its own. Randomised timeouts make split votes rare.

**Log replication.** Clients send commands to the leader, which appends them to its log and sends
`AppendEntries` to the followers. Each entry has an index and the term in which it was created. A
follower accepts entries only if its log matches the leader's at the preceding index; otherwise
the leader backs up and resends, so follower logs converge to the leader's.

**Commit.** An entry is **committed** once it is stored on a majority, and only then is it applied
to the state machine and acknowledged to the client. A leader only counts replicas for entries of
its **own term** (section 5.4.2 of the paper); earlier entries become committed indirectly. The
step-by-step replay of the paper's Figure 8 in
[`tests/test_figure8.py`](../../tests/test_figure8.py) shows the bug this rule prevents.

**Safety guarantees** (Figure 3 of the paper), checked continuously by this repository's simulator:
election safety, leader append-only, log matching, leader completeness, state machine safety.

## 5. Raft under failures

### Example 2: crashes, loss of quorum, and a partition

[`examples/raft_in_action.py`](examples/raft_in_action.py) drives a 5-node cluster with safety
checks every 5 ms of simulated time.

```console
2. Two of five nodes crash
   crashed ['n1', 'n2']; write y=2 committed: True
3. A third node crashes: no majority left
   alive: ['n4', 'n5']; write z=3 committed within 1 s: False
   all nodes restarted: leader n5, state {'x': 1, 'y': 2, 'z': 3}
   note z=3: the client gave up after 1 s, yet the write committed once a majority was back.
4. Partition: the leader is cut off with one follower
   n5 (term 1) accepted 'lost' at index 5 but its commit index stays at 4
   majority side elected n2 in term 2 and committed after_partition=5
   healed: n5 is now a follower; every node holds {'x': 1, 'y': 2, 'z': 3, 'after_partition': 5}
```

Read the output as the CAP trade-off of lecture 3 in action: Raft is **CP**. Without a majority it
stops accepting writes rather than risk two histories, and the minority side of a partition can
accept a write but never commit it. Step 3 also shows lecture 1's lesson: the client timed out, but
the outcome was *unknown*, not *failed*; the write committed later. Raft's clients therefore retry
with the same request id, and the state machine discards duplicates.

## 6. Practical concerns

- **Reads.** Reading from the leader's state is not automatically linearizable: a deposed leader
  might not know it yet. Real systems confirm leadership with a heartbeat round (etcd's
  `ReadIndex`) or use time-based **leases**.
- **Membership changes.** Adding or removing nodes safely needs joint consensus or single-server
  changes (section 6 of the paper, and Ongaro's dissertation).
- **Log compaction.** Logs grow forever unless the state machine is snapshotted (section 7).
- **Performance.** Every write costs a round trip to a majority. Place replicas so that a majority
  is close together (e.g. three zones in one region), batch entries, and shard the data into many
  Raft groups (lecture 5) to scale.
- **Paxos.** Lamport's Paxos (1998) solves the same problem and underlies Google's Chubby and
  Spanner; Raft is equivalent in fault tolerance and performance but easier to implement correctly.

## Key takeaways

- Consensus = agreement + validity + termination; leader election, locks, replicated logs and
  atomic commit all reduce to it.
- FLP: no algorithm can guarantee termination in a fully asynchronous system; practical ones are
  **always safe** and **live under partial synchrony**.
- **Majority quorums** intersect; n = 2f + 1 tolerates f crashes.
- Raft: terms, randomised elections, log replication, commit on majority with the current-term rule.
- Raft is **CP**: without a majority it stops, but it never gives a wrong answer.

## Exercises

1. Run `raftlab demo` and `raftlab chaos --seeds 50` (see the repository README) and explain one
   event in the timeline using the rules above.
2. A 5-node cluster is split 2 / 2 / 1. Which part can elect a leader? What happens to writes?
3. Why must a node refuse to vote for a candidate whose log is less up to date than its own? Build a
   failure scenario where accepting such a vote loses a committed entry.
4. Why are election timeouts randomised? What would happen with a fixed timeout of 150 ms on every
   node?
5. In `raft_in_action.py`, change `size=5` to `size=3` and adapt step 2. How many crashes can the
   cluster survive now?
6. Read section 5.4.2 of the Raft paper and [`tests/test_figure8.py`](../../tests/test_figure8.py).
   Explain in your own words why a leader may not commit an entry from an earlier term by counting
   replicas.

## References

- Ongaro, D. & Ousterhout, J. 2014. In search of an understandable consensus algorithm (extended
  version). <https://raft.github.io/raft.pdf>; the Raft website with visualisations:
  <https://raft.github.io/>
- Fischer, M.J., Lynch, N.A. & Paterson, M.S. 1985. Impossibility of distributed consensus with one
  faulty process. *Journal of the ACM*, 32(2): 374–382. <https://doi.org/10.1145/3149.214121>
- Lamport, L. 1998. The part-time parliament. *ACM TOCS*, 16(2): 133–169.
  <https://doi.org/10.1145/279227.279229>; and Lamport, L. 2001. Paxos made simple.
  <https://lamport.azurewebsites.net/pubs/paxos-simple.pdf>
- etcd documentation: [Learning: etcd's design](https://etcd.io/docs/v3.6/learning/) and the
  [Raft library](https://github.com/etcd-io/raft).
- Apache Kafka documentation: [KRaft](https://kafka.apache.org/documentation/#kraft).
- Kleppmann, M. 2017. *Designing Data-Intensive Applications*, chapter 9 "Consistency and consensus".

[Course index](../README.md) · Previous: [Lecture 3](../03-replication-and-consistency/README.md) ·
Next: [Lecture 5 · Partitioning](../05-partitioning-and-sharding/README.md)
