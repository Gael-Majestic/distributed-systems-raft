"""The Raft consensus algorithm (Ongaro & Ousterhout, 2014).

One ``RaftNode`` follows Figure 2 of the paper: leader election with randomised timeouts, log
replication with the consistency check on ``prev_index``/``prev_term``, and the commit rule that
a leader only counts replicas for entries of its *own* term (section 5.4.2). A newly elected
leader appends a no-op entry, which lets it commit entries left over from earlier terms
(section 8).

The log is 1-indexed as in the paper: ``log[0]`` holds the entry at index 1, and index 0 with
term 0 stands for "before the first entry".

What survives a crash is exactly the paper's persistent state: ``current_term``, ``voted_for``
and the log. Everything else (role, commit index, the state machine) is rebuilt after restart.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from .kv import Command, KVStore
from .sim import Network, Simulator


class Role(Enum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


@dataclass(frozen=True)
class Entry:
    term: int
    command: Command | None  # None is the leader's no-op


@dataclass
class PersistentState:
    """State written to stable storage before answering any RPC (Figure 2)."""

    current_term: int = 0
    voted_for: str | None = None
    log: list[Entry] = field(default_factory=list)


# ---------------------------------------------------------------- messages (Figure 2)


@dataclass(frozen=True)
class RequestVote:
    term: int
    candidate: str
    last_log_index: int
    last_log_term: int


@dataclass(frozen=True)
class RequestVoteReply:
    term: int
    voter: str
    granted: bool


@dataclass(frozen=True)
class AppendEntries:
    term: int
    leader: str
    prev_index: int
    prev_term: int
    entries: tuple[Entry, ...]
    leader_commit: int


@dataclass(frozen=True)
class AppendEntriesReply:
    term: int
    follower: str
    success: bool
    match_index: int = 0  # on success: the last index known to match the leader
    conflict_index: int = 0  # on failure: where the leader should retry from


Event = Callable[[str], None]


class RaftNode:
    def __init__(
        self,
        node_id: str,
        peers: list[str],
        sim: Simulator,
        network: Network,
        storage: PersistentState | None = None,
        election_timeout: tuple[float, float] = (150.0, 300.0),
        heartbeat_interval: float = 50.0,
        max_batch: int = 64,
        leader_noop: bool = True,
        on_event: Event | None = None,
    ) -> None:
        self.node_id = node_id
        self.peers = [p for p in peers if p != node_id]
        self.sim = sim
        self.network = network
        self.storage = storage if storage is not None else PersistentState()
        self.election_timeout = election_timeout
        self.heartbeat_interval = heartbeat_interval
        self.max_batch = max_batch
        self.leader_noop = leader_noop
        self.on_event = on_event or (lambda _text: None)
        self.alive = True
        self.applied: list[tuple[int, Command]] = []  # what this incarnation applied, for checks
        self._timer_generation = 0
        network.register(self)
        self._reset_volatile_state()

    # ------------------------------------------------------------- state helpers

    @property
    def current_term(self) -> int:
        return self.storage.current_term

    @property
    def log(self) -> list[Entry]:
        return self.storage.log

    @property
    def last_index(self) -> int:
        return len(self.log)

    def term_at(self, index: int) -> int:
        return self.log[index - 1].term if index > 0 else 0

    @property
    def majority(self) -> int:
        return (len(self.peers) + 1) // 2 + 1

    def _reset_volatile_state(self) -> None:
        self.role = Role.FOLLOWER
        self.leader_id: str | None = None
        self.commit_index = 0
        self.last_applied = 0
        self.state_machine = KVStore()
        self.applied = []
        self.votes: set[str] = set()
        self.next_index: dict[str, int] = {}
        self.match_index: dict[str, int] = {}
        self._reset_election_timer()

    def _log(self, text: str) -> None:
        self.on_event(f"t={self.sim.now:7.1f}ms  {self.node_id}  {text}")

    # ------------------------------------------------------------- crash and restart

    def crash(self) -> None:
        self.alive = False
        self._timer_generation += 1  # cancels pending timers
        self._log("crashed")

    def restart(self) -> None:
        self.alive = True
        self._reset_volatile_state()
        self._log(f"restarted (term {self.current_term}, {self.last_index} log entries kept)")

    # ------------------------------------------------------------- timers

    def _reset_election_timer(self) -> None:
        self._timer_generation += 1
        generation = self._timer_generation
        delay = self.sim.rng.uniform(*self.election_timeout)
        self.sim.schedule(delay, lambda: self._election_timeout(generation))

    def _election_timeout(self, generation: int) -> None:
        if self.alive and generation == self._timer_generation and self.role != Role.LEADER:
            self._start_election()

    def _heartbeat(self, generation: int) -> None:
        if self.alive and generation == self._timer_generation and self.role == Role.LEADER:
            self._broadcast_append()
            self.sim.schedule(self.heartbeat_interval, lambda: self._heartbeat(generation))

    # ------------------------------------------------------------- elections (section 5.2)

    def _start_election(self) -> None:
        self.storage.current_term += 1
        self.storage.voted_for = self.node_id
        self.role = Role.CANDIDATE
        self.leader_id = None
        self.votes = {self.node_id}
        self._reset_election_timer()
        self._log(f"starts an election for term {self.current_term}")
        request = RequestVote(self.current_term, self.node_id, self.last_index, self.term_at(self.last_index))
        for peer in self.peers:
            self.network.send(self.node_id, peer, request)
        self._maybe_win()

    def _maybe_win(self) -> None:
        if self.role == Role.CANDIDATE and len(self.votes) >= self.majority:
            self._become_leader()

    def _become_leader(self) -> None:
        self.role = Role.LEADER
        self.leader_id = self.node_id
        self.next_index = {p: self.last_index + 1 for p in self.peers}
        self.match_index = {p: 0 for p in self.peers}
        self._log(f"becomes LEADER for term {self.current_term} with votes {sorted(self.votes)}")
        if self.leader_noop:
            self.log.append(Entry(self.current_term, None))  # no-op: commits earlier entries (section 8)
        self._timer_generation += 1
        self._heartbeat(self._timer_generation)
        self._advance_commit()  # a single-node cluster commits at once

    def _candidate_log_is_current(self, msg: RequestVote) -> bool:
        """Section 5.4.1: vote only for a candidate whose log is at least as up to date."""
        my_last_term = self.term_at(self.last_index)
        if msg.last_log_term != my_last_term:
            return msg.last_log_term > my_last_term
        return msg.last_log_index >= self.last_index

    # ------------------------------------------------------------- message handling

    def receive(self, msg: Any) -> None:
        if not self.alive:
            return
        if msg.term > self.current_term:
            self.storage.current_term = msg.term
            self.storage.voted_for = None
            was_leader = self.role == Role.LEADER
            if self.role != Role.FOLLOWER:
                self._log(f"sees term {msg.term}: steps down to follower")
            self.role = Role.FOLLOWER
            self.leader_id = None
            if was_leader:
                # A leader has no election timer running: stop its heartbeats and start one.
                # Other nodes keep their current timer. Seeing a higher term is not a reason to
                # wait longer (Figure 2): otherwise candidates whose logs are too old to win keep
                # postponing the elections of nodes that could win.
                self._reset_election_timer()
        if isinstance(msg, RequestVote):
            self._on_request_vote(msg)
        elif isinstance(msg, RequestVoteReply):
            self._on_vote_reply(msg)
        elif isinstance(msg, AppendEntries):
            self._on_append_entries(msg)
        elif isinstance(msg, AppendEntriesReply):
            self._on_append_reply(msg)

    def _on_request_vote(self, msg: RequestVote) -> None:
        granted = (
            msg.term == self.current_term
            and self.storage.voted_for in (None, msg.candidate)
            and self._candidate_log_is_current(msg)
        )
        if granted:
            self.storage.voted_for = msg.candidate
            self._reset_election_timer()
        self.network.send(self.node_id, msg.candidate, RequestVoteReply(self.current_term, self.node_id, granted))

    def _on_vote_reply(self, msg: RequestVoteReply) -> None:
        if self.role == Role.CANDIDATE and msg.term == self.current_term and msg.granted:
            self.votes.add(msg.voter)
            self._maybe_win()

    # ------------------------------------------------------------- replication (section 5.3)

    def _broadcast_append(self) -> None:
        for peer in self.peers:
            self._send_append(peer)

    def _send_append(self, peer: str) -> None:
        prev_index = self.next_index[peer] - 1
        entries = tuple(self.log[prev_index : prev_index + self.max_batch])
        message = AppendEntries(
            self.current_term, self.node_id, prev_index, self.term_at(prev_index), entries, self.commit_index
        )
        self.network.send(self.node_id, peer, message)

    def _on_append_entries(self, msg: AppendEntries) -> None:
        def reply(success: bool, match: int = 0, conflict: int = 0) -> None:
            answer = AppendEntriesReply(self.current_term, self.node_id, success, match, conflict)
            self.network.send(self.node_id, msg.leader, answer)

        if msg.term < self.current_term:
            reply(False)  # a stale leader learns the newer term from our reply
            return
        if self.role != Role.FOLLOWER:
            self._log(f"accepts {msg.leader} as leader of term {msg.term}")
        self.role = Role.FOLLOWER
        self.leader_id = msg.leader
        self._reset_election_timer()

        # Consistency check: our log must contain prev_index with the leader's term.
        if msg.prev_index > self.last_index:
            reply(False, conflict=self.last_index + 1)
            return
        if self.term_at(msg.prev_index) != msg.prev_term:
            conflict_term = self.term_at(msg.prev_index)
            first = msg.prev_index
            while first > 1 and self.term_at(first - 1) == conflict_term:
                first -= 1  # skip the whole conflicting term in one round trip
            reply(False, conflict=first)
            return

        # Append new entries. Truncate only on a real conflict: a delayed, older message must
        # never remove entries that a newer message already added.
        for offset, entry in enumerate(msg.entries):
            index = msg.prev_index + 1 + offset
            if index <= self.last_index and self.term_at(index) != entry.term:
                del self.log[index - 1 :]
            if index > self.last_index:
                self.log.append(entry)
        last_new = msg.prev_index + len(msg.entries)
        if msg.leader_commit > self.commit_index:
            self.commit_index = min(msg.leader_commit, last_new)
            self._apply_committed()
        reply(True, match=last_new)

    def _on_append_reply(self, msg: AppendEntriesReply) -> None:
        if self.role != Role.LEADER or msg.term != self.current_term:
            return
        peer = msg.follower
        if msg.success:
            self.match_index[peer] = max(self.match_index[peer], msg.match_index)
            self.next_index[peer] = self.match_index[peer] + 1
            self._advance_commit()
            if self.next_index[peer] <= self.last_index:
                self._send_append(peer)  # more to send: do not wait for the next heartbeat
        else:
            self.next_index[peer] = max(1, min(self.next_index[peer] - 1, msg.conflict_index or 1))
            self._send_append(peer)

    def _advance_commit(self) -> None:
        """Commit the highest index replicated on a majority *if it belongs to this term*."""
        for index in range(self.last_index, self.commit_index, -1):
            if self.term_at(index) != self.current_term:
                break  # section 5.4.2: never commit an older term's entry by counting replicas
            replicas = 1 + sum(1 for p in self.peers if self.match_index[p] >= index)
            if replicas >= self.majority:
                self.commit_index = index
                self._apply_committed()
                break

    def _apply_committed(self) -> None:
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = self.log[self.last_applied - 1]
            if entry.command is not None:
                self.state_machine.apply(entry.command)
                self.applied.append((self.last_applied, entry.command))

    # ------------------------------------------------------------- clients

    def submit(self, command: Command) -> int | None:
        """Append a command if this node is the leader. Returns its log index, or ``None``."""
        if not self.alive or self.role != Role.LEADER:
            return None
        self.log.append(Entry(self.current_term, command))
        self._broadcast_append()
        self._advance_commit()  # a single-node cluster is its own majority
        return self.last_index
