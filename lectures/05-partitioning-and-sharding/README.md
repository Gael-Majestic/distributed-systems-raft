# Lecture 5 · Partitioning (sharding)

## Learning goals

By the end of this lecture you can:

1. explain why data is partitioned and how partitioning combines with replication;
2. compare **key-range** and **hash** partitioning and their failure modes;
3. explain why `hash(key) % N` breaks when N changes, and how **consistent hashing** and
   **virtual nodes** fix it;
4. recognise **hot spots** and mitigate them;
5. describe how requests are **routed** to the right partition and how **rebalancing** works.

## 1. Why partition

Replication (lecture 3) copies the *same* data to several nodes; it helps reads and fault
tolerance but not data size or write throughput: every replica still stores and writes
everything. **Partitioning** (also called *sharding*) splits the data into **partitions**, each
owned by a different node, so storage and write load grow with the number of nodes.

The two are combined: each partition is replicated, often with its own leader or Raft group
(lecture 4). A node typically leads some partitions and follows others.

```mermaid
flowchart LR
    subgraph N1 [node 1]
        P1L[P1 leader]
        P2F[P2 follower]
    end
    subgraph N2 [node 2]
        P2L[P2 leader]
        P3F[P3 follower]
    end
    subgraph N3 [node 3]
        P3L[P3 leader]
        P1F[P1 follower]
    end
    P1L --> P1F
    P2L --> P2F
    P3L --> P3F
```

The goal is to spread **data and load evenly**. A partition that receives disproportionate load is
a **hot spot**, and it limits the whole system.

## 2. Key-range partitioning

Assign each partition a **contiguous range of keys**, like volumes of an encyclopedia (A–C, D–F…).
Boundaries can follow the data's distribution, and **range scans are efficient** (all keys from
`2026-10-01` to `2026-10-31` sit together). Used by HBase, Bigtable, CockroachDB, TiKV and MongoDB
range sharding.

**Failure mode:** keys that arrive in order. With a timestamp as the key, every new write goes to
the partition holding "now". Fixes: prefix the key with something well spread (`sensor_id` then
`timestamp`), or split hot ranges automatically.

## 3. Hash partitioning

Hash the key and assign the partition by the **hash**. A good hash function spreads even
sequential keys uniformly, removing range hot spots. The cost: neighbouring keys end up on
different partitions, so **range queries must ask every partition**. Cassandra offers a middle way:
the first part of the primary key is hashed (the partition key) and the rest sorts rows *within*
the partition.

Do not use a language's built-in hash: Python's `hash()` for strings changes between processes
(hash randomisation). Use a stable function (this repository uses SHA-256; Cassandra uses
Murmur3).

### Why not `hash(key) % N`?

It spreads keys evenly, but when **N changes**, almost every key changes owner: going from 4 to 5
nodes moves about 80% of the data, exactly when the cluster is busiest.

## 4. Consistent hashing

Karger et al. (1997) placed **both keys and nodes on a ring** of hash values. A key belongs to the
first node clockwise from its position. When a node joins it takes over only the keys between it
and its predecessor (≈ 1/N of them); when it leaves, only its keys move to its successor.

With one position per node the arcs are very unequal. **Virtual nodes** place each physical node
at many points (here 100), which evens out the shares and lets a more powerful machine take more
points. The ring also gives replica placement: store a key on the next R *distinct* nodes clockwise
(Dynamo's *preference list*, `HashRing.preference_list` in
[`hashring.py`](../../src/raftlab/hashring.py)).

### Example 1: adding a node

[`examples/rebalancing.py`](examples/rebalancing.py)

```console
Adding a 5th node to 4, 10,000 keys:
  hash % N           moves  79.7% of the keys
  consistent hashing moves  21.1% of the keys (ideal: 20.0%), all of them to the new node

Balance across 5 nodes (busiest node / average):
     1 virtual node(s) per node: 1.69x
    10 virtual node(s) per node: 1.18x
   100 virtual node(s) per node: 1.11x
```

An alternative used by Elasticsearch, Couchbase and Redis Cluster is a **fixed number of
partitions** much larger than the number of nodes (Redis Cluster: 16,384 hash slots). The key's
partition never changes; rebalancing moves whole partitions between nodes. Google's **jump
consistent hash** (Lamping & Veach, 2014) gives the same minimal movement with no ring at all.

## 5. Hot spots

Even key distribution is not even **load** distribution. If one key is extremely popular (a
celebrity's profile, a flash-sale product), its partition is hot no matter how keys are hashed.

### Example 2: two kinds of hot spot

[`examples/hot_keys.py`](examples/hot_keys.py)

```console
1. Range partitioning by month, new events written today
  partition per month             A= 0.0%  B= 0.0%  C= 0.0%  D=100.0%   busiest/average = 4.00x

2. One celebrity key with 30% of the traffic
  consistent hashing              A=46.2%  B=20.1%  C=17.1%  D=16.6%   busiest/average = 1.85x
  hot key salted into 16 sub-keys A=24.0%  B=27.3%  C=30.4%  D=18.3%   busiest/average = 1.21x
```

**Key salting** appends a small random number to a hot key (`user:celebrity#7`), spreading its
writes over several partitions; reads must then query all sub-keys and combine them, so salt only
the keys you know are hot. For read-heavy hot keys, **caching** and **read replicas** are usually
simpler.

## 6. Secondary indexes

Partitioning by the primary key makes lookups by another attribute ("all red cars") harder:

- **local (document-partitioned) index**: each partition indexes its own data; writes are simple,
  but a query must **scatter/gather** across all partitions (MongoDB, Elasticsearch);
- **global (term-partitioned) index**: the index is itself partitioned by the indexed value; reads
  hit one partition, but a write may update index partitions on other nodes, usually
  asynchronously (DynamoDB global secondary indexes).

## 7. Rebalancing and request routing

Rebalancing moves partitions when nodes join, leave or become overloaded. It should keep the
system available during the move and move no more data than necessary. Automatic rebalancing
combined with automatic failure detection can be dangerous: an overloaded node, falsely declared
dead (lecture 1), has its load moved onto other nodes, overloading them in turn.

Clients must find the node that owns a key:

1. ask any node, which forwards the request (Cassandra's coordinator, gossip-based);
2. a **routing tier** that knows the partition map (MongoDB's `mongos`, a proxy);
3. **partition-aware clients** that cache the map (Redis Cluster clients, Kafka producers).

The partition map itself must be agreed on by everyone, so it is usually stored in a consensus
system (lecture 4): ZooKeeper, etcd, or the system's own Raft group (Kafka's KRaft controller).

## Key takeaways

- Partitioning scales data size and write load; replication of each partition keeps it available.
- Key ranges keep order (good for scans) but sequential keys create hot spots; hashing spreads keys
  but loses order.
- `hash % N` reshuffles almost everything when N changes; **consistent hashing** moves ≈ 1/N, and
  **virtual nodes** balance the shares.
- Spread **load**, not just keys: watch for hot keys; salt, cache or replicate them.
- The partition map is metadata that must be **agreed on**, which brings consensus back in.

## Exercises

1. In `rebalancing.py`, *remove* node C instead of adding E. Which keys move, and where to? Check
   your prediction in code.
2. Compute the fraction of keys that move with `hash % N` when going from N to N + 1 nodes. Why is
   it N/(N + 1)?
3. You store IoT readings keyed by `(sensor_id, timestamp)` and need "all readings of sensor 42 in
   the last hour". Design the partition key and the sort key. What happens if one sensor sends 100x
   more data than the others?
4. In `hot_keys.py`, try 4, 16 and 64 salt buckets. What is the trade-off as the number grows?
5. Why do Redis Cluster's 16,384 fixed slots avoid the "hash % N" problem even though slots are
   computed with a modulo?

## References

- Karger, D. et al. 1997. Consistent hashing and random trees. *STOC '97*: 654–663.
  <https://doi.org/10.1145/258533.258660>
- DeCandia, G. et al. 2007. Dynamo: Amazon's highly available key-value store. *SOSP '07*.
  <https://doi.org/10.1145/1294261.1294281>
- Lamping, J. & Veach, E. 2014. A fast, minimal memory, consistent hash algorithm.
  <https://arxiv.org/abs/1406.2294>
- Redis documentation: [Redis Cluster specification](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/)
  (hash slots).
- Apache Cassandra documentation: [Dynamo: dataset partitioning with consistent hashing](https://cassandra.apache.org/doc/latest/cassandra/architecture/dynamo.html).
- MongoDB manual: [Sharding](https://www.mongodb.com/docs/manual/sharding/).
- Python documentation: [`object.__hash__` and hash randomisation](https://docs.python.org/3/reference/datamodel.html#object.__hash__).
- Kleppmann, M. 2017. *Designing Data-Intensive Applications*, chapter 6 "Partitioning".

[Course index](../README.md) · Previous: [Lecture 4](../04-consensus-with-raft/README.md) ·
Next: [Lecture 6 · Distributed transactions](../06-distributed-transactions/README.md)
