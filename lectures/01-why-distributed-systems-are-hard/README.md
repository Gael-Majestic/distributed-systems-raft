# Lecture 1 · Why distributed systems are hard

> A distributed system is one in which the failure of a computer you didn't even know existed can
> render your own computer unusable. (Leslie Lamport, 1987)

## Learning goals

By the end of this lecture you can:

1. say what makes a system *distributed*, and why we build them anyway;
2. explain **partial failure** and why it changes how programs must be written;
3. list what an unreliable network can do to a message, and why a client **cannot tell a lost
   request from a lost reply**;
4. make retries safe with **idempotency keys**;
5. explain why **timeouts** are a trade-off between fast detection and false alarms, and what a
   failure detector can and cannot know.

## 1. What a distributed system is, and why we build them

A distributed system is a set of computers (*nodes*) that cooperate by **sending messages over a
network**, with no shared memory and no shared clock. Your bank's payment service, a Kafka
cluster, a Kubernetes control plane, DNS and a database with replicas are all distributed systems.

We accept the extra difficulty for three reasons:

| Reason | Example |
|---|---|
| **Scalability**: one machine is not big enough | a dataset of 50 TB is split across 20 database nodes |
| **Fault tolerance / availability**: one machine fails too often | three replicas, so the service survives a dead disk or a lost data centre |
| **Latency**: users are far apart | copies of a website in Cape Town, Frankfurt and Virginia |

## 2. Partial failure: the defining problem

On one computer, failures are usually **total**: if the machine crashes, your program and its data
all stop together. A function call either returns or the whole process dies.

In a distributed system, failures are **partial**: some nodes and links work while others do not,
and *you are not told which*. A remote call can:

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Server
    C->>S: request
    Note over C,S: 1. the request is lost: nothing happened
    C->>S: request
    Note over S: 2. the server crashes before or after doing the work
    C->>S: request
    S-->>C: reply
    Note over C,S: 3. the reply is lost: the work WAS done
    C->>S: request
    Note over C,S: 4. everything is just slow: the reply comes later
```

From the client's side **all four cases look identical**: it waited and heard nothing. This is
the root of most distributed-systems bugs.

### What the network can do to a message

Real networks (Ethernet, IP, TCP between data centres) give no guarantee that a message arrives,
or when. A message can be **lost**, **delayed** for an unbounded time, **reordered** with respect to
other messages, or **duplicated** (by a retry at some layer). The network can also be
**partitioned**: two groups of nodes that work fine but cannot reach each other.

TCP hides loss and reordering *within one connection*, but it cannot help when the connection
breaks, the remote process crashes, or the reply is lost after the work was done.

### Failure models

Algorithms are designed against an explicit *failure model*:

| Model | Nodes may… | Typical setting |
|---|---|---|
| Crash-stop | stop and never come back | textbook algorithms |
| Crash-recovery | stop, then restart with what they wrote to disk | real servers; Raft (lecture 4) |
| Byzantine | behave arbitrarily, even maliciously | blockchains, aircraft control |

And about time, the *timing model*: **synchronous** (known bounds on delay; unrealistic),
**asynchronous** (no bounds at all), or **partially synchronous** (usually bounded, sometimes not).
Practical systems assume partial synchrony: they must stay *correct* when the network misbehaves
and only need to make *progress* when it behaves.

### The eight fallacies

Peter Deutsch and colleagues at Sun listed the false assumptions newcomers make: *the network is
reliable; latency is zero; bandwidth is infinite; the network is secure; topology doesn't change;
there is one administrator; transport cost is zero; the network is homogeneous.* Every one of them
has caused outages.

## 3. Retries and idempotency

Since a client cannot distinguish "not done" from "done, reply lost", the only way to make sure
something happens is to **retry**, which gives *at-least-once* delivery. Retrying a non-idempotent
operation ("add 100 to the balance") can then apply it twice.

An operation is **idempotent** if doing it twice has the same effect as doing it once:
`set balance = 500` is idempotent, `add 100` is not. Most useful operations are not naturally
idempotent, so we make them so with an **idempotency key**:

1. the client generates a unique id for each *logical* request (e.g. a UUID);
2. it sends the same id on every retry of that request;
3. the server stores the ids it has applied (with the result) and, on a duplicate, returns the
   stored result instead of doing the work again.

At-least-once delivery + deduplication = **exactly-once effect**. This is how payment APIs work
(Stripe's `Idempotency-Key` header), and it is exactly how the Raft key-value store in this
repository handles client retries ([`kv.py`](../../src/raftlab/kv.py)).

### Example 1: retries with and without idempotency keys

[`examples/retries_and_idempotency.py`](examples/retries_and_idempotency.py) sends 100 deposits
of 1 over a simulated network that loses 30% of messages in each direction; the client retries
after a timeout.

```console
$ python lectures/01-why-distributed-systems-are-hard/examples/retries_and_idempotency.py
server                       attempts sent  final balance
no deduplication                       233            156
idempotency keys                       233            100
```

The client sent the same 233 messages both times. Without deduplication, 56 deposits were applied
twice because their *replies* were lost; with idempotency keys the balance is exactly 100.

**Good practice:** retry with exponential backoff and jitter (see the
[python-resilience-patterns](https://github.com/Gael-Majestic/python-resilience-patterns)
repository), put a limit on retries, and make every retried operation idempotent.

## 4. Timeouts and failure detection

If a node stops answering, others must eventually act: elect a new leader, move its work, stop
sending it traffic. The only tool is a **timeout**: "no heartbeat for *T* ms, so I suspect it is
dead". But silence has many causes: a crash, a long garbage-collection pause, an overloaded
machine, a congested or partitioned network. A timeout-based **failure detector** can therefore be
wrong in two ways:

* **false suspicion**: it declares a live node dead (too short a timeout);
* **slow detection**: it takes long to notice a dead node (too long a timeout).

Chandra and Toueg (1996) formalised this as *completeness* (every crashed node is eventually
suspected) and *accuracy* (live nodes are not suspected). In an asynchronous network you cannot
have perfect accuracy, which is one face of the impossibility result you will meet in lecture 4.

### Example 2: choosing a timeout

[`examples/failure_detector.py`](examples/failure_detector.py): node A sends a heartbeat every
10 ms (5% loss), freezes for 150 ms at t = 400 ms, then really crashes at t = 1000 ms.

```console
$ python lectures/01-why-distributed-systems-are-hard/examples/failure_detector.py
   timeout  false suspicions  crash detected after
      15ms                15                   7ms
      40ms                 1                  32ms
     100ms                 1                  92ms
     200ms                 0                 192ms
```

No timeout is both fast and accurate. Real systems pick a timeout from measured latency (for
example several times the 99th percentile), and design so that a **false suspicion is safe**: in
Raft (lecture 4), a node wrongly declared dead just triggers an extra election, and the term
numbers stop the old leader from doing harm.

## 5. The Two Generals problem

Two armies on opposite hills must attack at the same time, communicating only by messengers who
may be captured. General A sends "attack at dawn"; but A cannot know the message arrived, so B
sends an acknowledgement; but B cannot know the acknowledgement arrived... **No finite number of
messages over an unreliable channel lets both sides be certain of agreement.** This is why
distributed systems settle for agreement *among a majority* (lecture 4) or protocols that can
block and wait (lecture 6), and why "exactly-once delivery" is impossible as a network property
(only exactly-once *effect* is achievable, as above).

## Key takeaways

- Distributed systems trade simplicity for scale, fault tolerance and latency.
- **Partial failure** is the defining problem: you cannot tell a slow node from a dead one, nor a
  lost request from a lost reply.
- Retries are unavoidable, so **operations must be idempotent**; idempotency keys make them so.
- Timeouts are a **trade-off**; design so that being wrong is safe.
- State your **failure model**: crash-recovery and partial synchrony for most real systems.

## Exercises

1. In `retries_and_idempotency.py`, set `DROP_RATE = 0`. What happens to the difference between
   the two servers, and why? Then set `TIMEOUT_MS = 5` (shorter than a round trip) with no loss.
   Explain the result.
2. The deduplicating server keeps every request id forever. Propose a way to bound its memory,
   and say what guarantee you give up. (Hint: how does Raft's KV store use per-client sequence
   numbers instead of a set of ids?)
3. Which of these operations are idempotent: `DELETE /orders/42`, `POST /orders`,
   `PUT /users/7 {"email": ...}`, `UPDATE stock SET qty = qty - 1`, sending an email?
4. In `failure_detector.py`, change the pause to 300 ms. Which timeouts now produce false
   suspicions? What does that say about using a fixed timeout in a system with GC pauses?
5. Explain, using the Two Generals problem, why a client that times out on a payment should not
   simply tell the user "payment failed".

## References

- Lamport, L. 1987. Email message on distributed systems, quoted in the
  [Lamport archive](https://lamport.azurewebsites.net/pubs/distributed-system.txt).
- Rotem-Gal-Oz, A. 2006. *Fallacies of distributed computing explained*.
  <https://web.archive.org/web/20201108163119/http://www.rgoarchitects.com/Files/fallacies.pdf>
  (archived copy; the original site is offline)
- Chandra, T.D. & Toueg, S. 1996. Unreliable failure detectors for reliable distributed systems.
  *Journal of the ACM*, 43(2): 225–267. <https://doi.org/10.1145/226643.226647>
- Gray, J. 1978. Notes on data base operating systems. In *Operating Systems: An Advanced Course*,
  LNCS 60: 393–481. Springer. <https://doi.org/10.1007/3-540-08755-9_9> (the generals paradox)
- Amazon Builders' Library: [Timeouts, retries, and backoff with jitter](https://aws.amazon.com/builders-library/timeouts-retries-and-backoff-with-jitter/)
  and [Making retries safe with idempotent APIs](https://aws.amazon.com/builders-library/making-retries-safe-with-idempotent-APIs/).
- Stripe API reference: [Idempotent requests](https://docs.stripe.com/api/idempotent_requests).
- Kleppmann, M. 2017. *Designing Data-Intensive Applications*, chapter 8 "The trouble with
  distributed systems". O'Reilly.

[Course index](../README.md) · Next: [Lecture 2 · Time, clocks and ordering](../02-time-clocks-and-ordering/README.md)
