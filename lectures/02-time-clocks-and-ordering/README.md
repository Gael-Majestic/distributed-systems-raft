# Lecture 2 · Time, clocks and ordering

## Learning goals

By the end of this lecture you can:

1. explain why machines cannot agree on the time, and how far apart their clocks can be;
2. say which clock to use for **durations** (monotonic) and which for **dates** (wall clock);
3. show how **last-write-wins** with wall-clock timestamps loses data;
4. define the **happened-before** relation and compute **Lamport** and **vector** clocks by hand;
5. recognise **concurrent** events and what systems do with them.

## 1. Physical clocks lie

Every computer has a quartz oscillator that drifts with temperature and age. Google's planning
figure is a drift of up to 200 parts per million: 6 ms if the clock is corrected every 30 seconds,
17 *seconds* if it is corrected once a day. Machines correct their clocks with **NTP** (Network
Time Protocol, RFC 5905), which asks time servers and estimates the network delay. NTP is good,
but:

- over the internet the error is commonly a few milliseconds, sometimes far more on a congested
  network or a misconfigured host;
- when NTP finds the clock too far off it may **step** it, so time can **jump backwards**;
- a VM that is paused, or a process stuck in a GC pause, does not notice time passing;
- leap seconds have crashed real systems.

Two consequences:

| You need | Use | Why |
|---|---|---|
| How long something took, a timeout | a **monotonic clock** (`time.monotonic()` in Python, `CLOCK_MONOTONIC` on Linux) | never jumps backwards; meaningless across machines |
| A date for humans, a log line | the **wall clock** (`time.time()`, `datetime.now(UTC)`) | comparable across machines only up to the sync error |
| The **order** of events on different machines | a **logical clock** (this lecture) | does not depend on oscillators at all |

## 2. Last-write-wins, and how it loses data

Many replicated databases resolve conflicting writes with **last-write-wins** (LWW): each write
carries a timestamp, and replicas keep the one with the highest. It is simple and always
converges. But with wall-clock timestamps, "last" means "on the machine with the fastest clock".

### Example 1: a 100 ms clock error

[`examples/lww_clock_skew.py`](examples/lww_clock_skew.py): replica B's clock is 100 ms slow.
Alice writes through A; Bob reads her cart on B and updates it 40 ms later.

```console
$ python lectures/02-time-clocks-and-ordering/examples/lww_clock_skew.py
Scenario 1: Bob updates the cart after seeing Alice's write
  wall clock: Alice ts=1000, Bob ts=940  ->  kept: cart = [book]
  Lamport:    Alice ts=1,    Bob ts=3     ->  kept: cart = [book, pen]
```

Bob's update **causally depends on** Alice's write (he saw it), yet LWW kept Alice's write and
silently discarded Bob's. No error was raised anywhere. The second scenario shows the other
problem: when two writes are truly concurrent, LWW keeps one at random and drops the other.

## 3. Happened-before

Leslie Lamport's 1978 paper, one of the most cited in computer science, replaced "time" with
**causality**. Event *a* **happened before** *b* (written *a → b*) if:

1. *a* and *b* are on the same process and *a* comes first; or
2. *a* is the sending of a message and *b* is its receipt; or
3. there is a *c* with *a → c* and *c → b* (transitivity).

If neither *a → b* nor *b → a*, the events are **concurrent** (*a ∥ b*): neither could have
influenced the other. "Concurrent" is about information flow, not about the time on a clock.

## 4. Lamport clocks

Each process keeps a counter *L*:

- before each local event or send: `L = L + 1`; a sent message carries *L*;
- on receiving a message stamped *t*: `L = max(L, t) + 1`.

**Guarantee:** if *a → b* then *L(a) < L(b)*. Breaking ties with the process id gives a **total
order** of all events that respects causality, which is enough for things like Lamport's mutual
exclusion algorithm or ordering writes so that Bob's update wins (example 1).
**Limitation:** the converse is false; *L(a) < L(b)* does **not** mean *a → b*.

## 5. Vector clocks

Each process *i* keeps a vector *V* with one counter per process:

- before each local event or send: `V[i] = V[i] + 1`; a message carries the whole vector;
- on receive: `V[k] = max(V[k], received[k])` for every *k*, then `V[i] = V[i] + 1`.

Compare vectors component-wise: *V(a) ≤ V(b)* if every entry is ≤. Then **a → b if and only if
V(a) < V(b)**, and if neither is ≤ the other, the events are concurrent. Vector clocks capture
causality *exactly*, at the cost of one counter per process.

### Example 2: the same history, both clocks

[`examples/happens_before.py`](examples/happens_before.py) runs this history:

```text
P:  a ──── b(send m1) ───────────────────── h
               ╲
Q:  c ───────── d(recv m1) ── e(send m2)
                                ╲
R:  f ────────────────────────── g(recv m2)
```

```console
event  process   Lamport   vector clock
b      P               2   {'P': 2}
e      Q               4   {'P': 2, 'Q': 3}
f      R               1   {'R': 1}
h      P               3   {'P': 3}

pair     Lamport says          vector clocks say
a,g     a=1 < g=5             a happened before g
f,b     f=1 < b=2             f concurrent b
h,e     h=3 < e=4             h concurrent e
```

Lamport numbers order *f* before *b* and *h* before *e*; the vectors show that these pairs never
exchanged information.

### What systems do with concurrent writes

Amazon's Dynamo stored a vector clock (a *version vector*) with each value. When a read found two
concurrent versions of a shopping cart it returned both ("siblings") and the application merged
them (union of the items), so no item a customer added was ever silently lost. Riak did the
same. **CRDTs** (conflict-free replicated data types) go further: data types whose concurrent
updates always merge deterministically, such as counters and sets used in collaborative editors.

## 6. Clocks in production systems

- **Hybrid logical clocks** (Kulkarni et al., 2014) combine a physical timestamp with a logical
  counter: close to wall-clock time, but still respecting causality. CockroachDB and MongoDB use
  them.
- **Google Spanner's TrueTime** exposes clock *uncertainty* as an interval `[earliest, latest]`
  backed by GPS and atomic clocks, and **waits out** the uncertainty before committing, so
  timestamps order transactions correctly worldwide.
- **Fencing tokens**: a lock service hands out a monotonically increasing number with each lock;
  storage rejects writes carrying an older token. This protects against a client that paused,
  lost its lock, and woke up still believing it held it. Raft's *term* (lecture 4) is the same
  idea.

## Key takeaways

- Physical clocks drift and jump; use monotonic clocks for durations and never rely on wall
  clocks to order events across machines.
- **Happened-before** is the order that matters: it describes what could have influenced what.
- **Lamport clocks** give a causality-respecting total order; **vector clocks** detect
  concurrency exactly.
- Concurrent writes must be resolved deliberately (siblings, merge functions, CRDTs), not by
  whichever clock runs fastest.

## Exercises

1. Compute by hand the Lamport and vector timestamps of all events in example 2, then check your
   answers by running the script.
2. In `lww_clock_skew.py`, how large must B's clock error be before Bob's update survives
   wall-clock LWW? What if B's clock is *fast* instead?
3. Give a history with three processes in which *L(x) < L(y)* for every pair of events on
   different processes, yet all such pairs are concurrent.
4. Vector clocks grow with the number of processes. Why is that acceptable for three database
   replicas but not for a million mobile clients? What did Dynamo do about it?
5. A lock service grants a lease for 10 s. The client checks the time, sees 9 s left, then pauses
   for 15 s in garbage collection and writes to storage. Describe the bug and how a fencing token
   prevents it.

## References

- Lamport, L. 1978. Time, clocks, and the ordering of events in a distributed system.
  *Communications of the ACM*, 21(7): 558–565. <https://doi.org/10.1145/359545.359563>
- Fidge, C.J. 1988. Timestamps in message-passing systems that preserve the partial ordering.
  *Proceedings of the 11th Australian Computer Science Conference*: 56–66. (Vector clocks were
  described independently by Fidge and by Mattern in 1988.)
- Mills, D. et al. 2010. *Network Time Protocol Version 4*. RFC 5905.
  <https://www.rfc-editor.org/rfc/rfc5905>
- DeCandia, G. et al. 2007. Dynamo: Amazon's highly available key-value store. *SOSP '07*:
  205–220. <https://doi.org/10.1145/1294261.1294281>
- Kulkarni, S.S. et al. 2014. Logical physical clocks. *OPODIS 2014*, LNCS 8878: 17–32.
  <https://doi.org/10.1007/978-3-319-14472-6_2>
- Corbett, J.C. et al. 2012. Spanner: Google's globally-distributed database. *OSDI '12*.
  <https://www.usenix.org/conference/osdi12/technical-sessions/presentation/corbett>
- Python documentation: [`time.monotonic`](https://docs.python.org/3/library/time.html#time.monotonic).
- Kleppmann, M. 2017. *Designing Data-Intensive Applications*, chapter 8 "Unreliable clocks".

[Course index](../README.md) · Previous: [Lecture 1](../01-why-distributed-systems-are-hard/README.md) ·
Next: [Lecture 3 · Replication and consistency](../03-replication-and-consistency/README.md)
