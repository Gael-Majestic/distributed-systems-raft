"""A Raft cluster on the simulated network, with fault injection and safety checks.

``Cluster`` wires the nodes together, lets tests crash, restart and partition them, offers a
client that retries until its command is committed, and checks the safety properties of
Figure 3 of the Raft paper after every step:

* **Election safety:** at most one leader is elected in a given term.
* **Log matching:** if two logs contain an entry with the same index and term, the logs are
  identical up to that index.
* **Leader completeness:** an entry committed in some term is present in the logs of the leaders
  of all later terms.
* **State machine safety:** no two nodes apply different commands at the same log index.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from .kv import Command
from .raft import PersistentState, RaftNode, Role
from .sim import Network, Simulator


class SafetyViolation(AssertionError):
    pass


@dataclass
class Cluster:
    size: int = 5
    seed: int = 0
    latency: tuple[float, float] = (1.0, 10.0)
    drop_rate: float = 0.0
    verbose: bool = False
    events: list[str] = field(default_factory=list)

    def __post_init__(self) -> None:
        self.sim = Simulator(self.seed)
        self.network = Network(self.sim, self.latency, self.drop_rate)
        ids = [f"n{i}" for i in range(1, self.size + 1)]
        self.storage = {i: PersistentState() for i in ids}
        self.nodes = {i: RaftNode(i, ids, self.sim, self.network, self.storage[i], on_event=self._record) for i in ids}
        self.leaders_by_term: dict[int, str] = {}
        # index -> (entry term, command, earliest term in which it was seen committed)
        self.committed: dict[int, tuple[int, Command | None, int]] = {}
        self.applied_at: dict[int, Command] = {}  # index -> command applied by anyone
        self._client_seq = 0

    def _record(self, text: str) -> None:
        self.events.append(text)
        if self.verbose:
            print(text)

    # ------------------------------------------------------------- running time

    def run(self, ms: float, check_every: float = 5.0) -> None:
        """Advance simulated time, checking the safety properties as we go."""
        end = self.sim.now + ms
        while self.sim.now < end:
            self.sim.run_until(min(end, self.sim.now + check_every))
            self.check_safety()

    def leader(self) -> str | None:
        leaders = [n for n in self.nodes.values() if n.alive and n.role == Role.LEADER]
        if not leaders:
            return None
        return max(leaders, key=lambda n: n.current_term).node_id

    def wait_for_leader(self, timeout: float = 3000.0) -> str | None:
        end = self.sim.now + timeout
        while self.sim.now < end:
            leader = self.leader()
            if leader is not None:
                return leader
            self.run(10)
        return None

    # ------------------------------------------------------------- faults

    def crash(self, node_id: str) -> None:
        self.nodes[node_id].crash()

    def restart(self, node_id: str) -> None:
        self.nodes[node_id].restart()

    def partition(self, *groups: list[str]) -> None:
        self.network.partition(*groups)
        self._record(f"t={self.sim.now:7.1f}ms  --  network partitioned into {[sorted(g) for g in groups]}")

    def heal(self) -> None:
        self.network.heal()
        self._record(f"t={self.sim.now:7.1f}ms  --  network healed")

    # ------------------------------------------------------------- client

    def submit(self, op: str, key: str, value: object = None, timeout: float = 3000.0) -> bool:
        """Send one command and retry through leader changes until it is committed.

        Retries reuse the same (client, seq) pair, so the store applies the command at most
        once even if an earlier attempt was committed after all. Returns ``True`` once a leader
        has applied it, ``False`` on timeout (the outcome is then unknown, as for a real client).
        """
        self._client_seq += 1
        command = Command(op, key, value, client="client-1", seq=self._client_seq)
        end = self.sim.now + timeout
        while self.sim.now < end:
            leader_id = self.leader()
            if leader_id is None:
                self.run(10)
                continue
            leader = self.nodes[leader_id]
            index = leader.submit(command)
            term = leader.current_term
            if index is None:
                self.run(10)
                continue
            while self.sim.now < end and leader.alive and leader.role == Role.LEADER and leader.current_term == term:
                if leader.last_applied >= index:
                    return leader.log[index - 1].command == command
                self.run(5)
        return False

    # ------------------------------------------------------------- safety checks

    def check_safety(self) -> None:
        for node in self.nodes.values():
            # Commits: the same index must always hold the same entry. Remember the earliest
            # term in which each index was seen committed, for the leader-completeness check.
            for index in range(1, node.commit_index + 1):
                entry = node.log[index - 1]
                known = self.committed.get(index)
                if known is None:
                    self.committed[index] = (entry.term, entry.command, node.current_term)
                elif known[:2] != (entry.term, entry.command):
                    raise SafetyViolation(f"{node.node_id} committed a different entry at index {index}")
                elif node.current_term < known[2]:
                    self.committed[index] = (known[0], known[1], node.current_term)
            if node.alive and node.role == Role.LEADER:
                holder = self.leaders_by_term.setdefault(node.current_term, node.node_id)
                if holder != node.node_id:
                    raise SafetyViolation(f"two leaders in term {node.current_term}: {holder} and {node.node_id}")
                # Entries committed in earlier terms must be in this leader's log.
                for index, (term, command, commit_term) in self.committed.items():
                    if commit_term >= node.current_term:
                        continue
                    entry = node.log[index - 1] if index <= node.last_index else None
                    if entry is None or (entry.term, entry.command) != (term, command):
                        raise SafetyViolation(
                            f"leader {node.node_id} lacks entry {index} committed in term {commit_term}"
                        )
            for index, command in node.applied:
                seen = self.applied_at.setdefault(index, command)
                if seen != command:
                    raise SafetyViolation(f"{node.node_id} applied a different command at index {index}")

    def check_log_matching(self) -> None:
        nodes = list(self.nodes.values())
        for i, a in enumerate(nodes):
            for b in nodes[i + 1 :]:
                for index in range(min(a.last_index, b.last_index), 0, -1):
                    if a.term_at(index) == b.term_at(index):
                        if a.log[:index] != b.log[:index]:
                            raise SafetyViolation(f"logs of {a.node_id} and {b.node_id} differ before {index}")
                        break
