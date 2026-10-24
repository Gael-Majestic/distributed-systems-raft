# Raft, walked through the code

All section and figure numbers refer to the extended version of the paper,
<https://raft.github.io/raft.pdf>. The code is [`src/raftlab/raft.py`](../src/raftlab/raft.py).

## The problem

Several servers must agree on one sequence of commands, even when some crash and the network
loses, delays or reorders messages. If they agree on the sequence, and each applies it to the
same deterministic state machine, they all hold the same state: a *replicated state machine*
(section 2). Raft solves this with a strong leader: one server accepts commands, appends them to
its log and copies the log to the others.

## 1. Leader election (section 5.2)

Every server starts as a **follower**. A follower that hears nothing from a leader for an
*election timeout* (random, 150–300 ms here) becomes a **candidate**: it increments its term,
votes for itself and sends `RequestVote` to everyone. A majority of votes makes it **leader**.
The randomness makes split votes rare: usually one server times out first and wins before
anyone else starts.

```python
def _start_election(self):
    self.storage.current_term += 1
    self.storage.voted_for = self.node_id
    ...
```

A server votes at most once per term (`voted_for` is persistent, so a crash cannot make it vote
twice), and only for a candidate whose log is **at least as up to date** as its own: a later last
term wins; with equal last terms, the longer log wins (section 5.4.1, `_candidate_log_is_current`).
This rule is what guarantees that a new leader already holds every committed entry.

## 2. Log replication (section 5.3)

The leader sends `AppendEntries` with the entries a follower is missing, together with the index
and term of the entry just before them (`prev_index`, `prev_term`). A follower accepts only if its
log has that entry; this **consistency check** gives the *log matching* property by induction. On a
mismatch the follower replies with a `conflict_index`, the first index of the conflicting term, so
the leader can skip back a whole term per round trip instead of one entry.

A follower deletes entries only when they conflict with the leader's. This matters because the
network reorders messages: an old `AppendEntries` arriving late must not erase newer entries.

## 3. Committing (sections 5.3 and 5.4.2)

An entry is committed once it is stored on a majority, **but a leader only counts replicas for
entries of its own term**:

```python
for index in range(self.last_index, self.commit_index, -1):
    if self.term_at(index) != self.current_term:
        break  # section 5.4.2
```

Earlier entries become committed indirectly, when a later entry of the current term commits.
Figure 8 of the paper shows why the simpler rule is wrong; [`test_figure8.py`](../tests/test_figure8.py)
replays it and the safety checker catches the lost entry.

Because of this rule, a new leader appends a **no-op** entry at the start of its term (section 8),
so that it can commit entries from earlier terms without waiting for a client command.

## 4. Crashes and persistence (Figure 2)

`current_term`, `voted_for` and the log are *persistent*: they survive a crash
(`PersistentState`). The commit index, the role and the state machine are *volatile*: after a
restart a node is a follower with an empty state machine, learns the commit index from the
leader's next `AppendEntries`, and re-applies the log.

## 5. Clients (section 8)

A client sends its command to the leader and retries elsewhere if the leader fails. A retried
command may already have been committed, so commands carry a client id and sequence number and
the state machine ignores duplicates (`kv.py`). This turns at-least-once delivery into
exactly-once execution.

## Exercises

1. **PreVote.** A node cut off from the cluster keeps incrementing its term; when it reconnects,
   its high term forces the healthy leader to step down. Add the PreVote phase from Ongaro's
   dissertation (<https://raft.github.io/>) and write a test that shows the disruption disappears.
2. **Snapshots.** Add log compaction (section 7) and an `InstallSnapshot` message.
3. **Linearizable reads.** Serve reads without writing to the log, using the read-index approach
   (section 8).
4. **Membership changes.** Add and remove servers safely (section 6).
