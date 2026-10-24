# Logical clocks and consistent hashing

## Logical clocks ([`clocks.py`](../src/raftlab/clocks.py))

Servers' physical clocks drift, so "which happened first?" cannot be answered by comparing wall
clock times. Lamport (1978) defined *happened-before*: within one process, earlier events happen
before later ones, and sending a message happens before receiving it.

- **Lamport clock.** Each process keeps a counter, increments it on each event, attaches it to
  messages, and on receipt sets it to `max(own, received) + 1`. If *a* happened before *b*, then
  `C(a) < C(b)`. The converse is false: two unrelated events can have ordered numbers.
- **Vector clock.** Each process keeps one counter per process and merges vectors element-wise
  on receipt. Now the converse holds too: *a* happened before *b* exactly when `V(a) ≤ V(b)`
  element-wise and they differ, and incomparable vectors mean the events were **concurrent**.
  Systems such as Dynamo used vector clocks to detect conflicting concurrent writes.

```python
p, q = VectorClock("p"), VectorClock("q")
m = p.send()  # {p: 1}
q.receive(m)  # {p: 1, q: 1}
compare(m, q.clock)  # Order.BEFORE
```

## Consistent hashing ([`hashring.py`](../src/raftlab/hashring.py))

To spread keys over N servers, `hash(key) % N` is simple, but adding one server changes N and
moves almost every key. Consistent hashing (Karger et al., 1997) places servers and keys on the
same ring; a key belongs to the first server clockwise. Adding a server moves only the keys
between it and its predecessor, about 1/N of them.

With one point per server the arcs have very unequal lengths. **Virtual nodes** place each
server at many points, which evens out the load (Dynamo, 2007):

```text
$ raftlab ring
   1 virtual nodes per node: busiest/quietest = 3.96
  10 virtual nodes per node: busiest/quietest = 2.36
 100 virtual nodes per node: busiest/quietest = 1.20
 500 virtual nodes per node: busiest/quietest = 1.19

adding one node moves 15.6% of keys with consistent hashing,
versus 82.9% with hash(key) % N
```

`preference_list(key, n)` returns the first *n* distinct servers clockwise, which is how Dynamo
chooses the replicas of a key.

## Exercises

1. Add *weights*: a server with twice the capacity gets twice the virtual nodes. Test the shares.
2. Implement *jump consistent hash* (Lamping & Veach, 2014) and compare its balance and speed.
3. Use vector clocks to detect conflicting writes in a two-replica store, and return both
   versions to the client (Dynamo's "siblings").

## References

- Lamport, L. 1978. *Communications of the ACM*, 21(7): 558–565.
  <https://doi.org/10.1145/359545.359563>
- Karger, D. et al. 1997. *STOC '97*: 654–663. <https://doi.org/10.1145/258533.258660>
- DeCandia, G. et al. 2007. Dynamo. *SOSP '07*: 205–220. <https://doi.org/10.1145/1294261.1294281>
- Python `hashlib` and `bisect` documentation: <https://docs.python.org/3/library/hashlib.html>,
  <https://docs.python.org/3/library/bisect.html>
