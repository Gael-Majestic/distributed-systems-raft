"""Lecture 6, example 1: two-phase commit (2PC), and why it blocks.

A transfer touches three services: bank A (debit), bank B (credit) and a ledger. A coordinator
runs 2PC over the simulated network:

  phase 1  PREPARE -> each participant makes the change durable but not visible, locks the rows,
           and votes YES (it promises to commit if told to) or NO.
  phase 2  the coordinator writes its decision to its log, then sends COMMIT if every vote was
           YES, otherwise ABORT. Participants apply it and release their locks.

Three runs:
  1. all vote YES                         -> committed everywhere
  2. bank B votes NO                      -> aborted everywhere
  3. the coordinator crashes after logging COMMIT but before telling anyone: the participants
     voted YES, so they may neither commit nor abort on their own. They are "in doubt" and keep
     their locks until the coordinator comes back at t = 500 ms.

Run:  python lectures/06-distributed-transactions/examples/two_phase_commit.py
"""

from __future__ import annotations

from dataclasses import dataclass, field

from raftlab.sim import Network, Simulator

PARTICIPANTS = ["bank-a", "bank-b", "ledger"]


@dataclass
class Prepare:
    tx: str


@dataclass
class Vote:
    tx: str
    sender: str
    yes: bool


@dataclass
class Decision:
    tx: str
    outcome: str  # "commit" or "abort"


@dataclass
class Participant:
    node_id: str
    network: Network
    sim: Simulator
    votes_yes: bool = True
    alive: bool = True
    state: str = "idle"  # idle -> prepared -> committed / aborted
    locked_at: float | None = None
    lock_held_ms: float = 0.0

    def receive(self, message: Prepare | Decision) -> None:
        if isinstance(message, Prepare):
            if self.votes_yes:
                # Write the change and a "prepared" record to disk, lock the rows, then promise.
                self.state, self.locked_at = "prepared", self.sim.now
            else:
                self.state = "aborted"  # a NO voter may abort at once: the outcome cannot be commit
            self.network.send(self.node_id, "coordinator", Vote(message.tx, self.node_id, self.votes_yes))
        elif self.state == "prepared":
            assert self.locked_at is not None
            self.lock_held_ms = self.sim.now - self.locked_at
            self.state = "committed" if message.outcome == "commit" else "aborted"


@dataclass
class Coordinator:
    network: Network
    sim: Simulator
    crash_after_deciding: bool = False
    node_id: str = "coordinator"
    alive: bool = True
    votes: dict[str, bool] = field(default_factory=dict)
    log: list[str] = field(default_factory=list)  # stands for the coordinator's durable log

    def begin(self, tx: str) -> None:
        self.log.append(f"begin {tx}")
        for participant in PARTICIPANTS:
            self.network.send(self.node_id, participant, Prepare(tx))

    def receive(self, message: Vote) -> None:
        self.votes[message.sender] = message.yes
        if len(self.votes) == len(PARTICIPANTS):
            outcome = "commit" if all(self.votes.values()) else "abort"
            self.log.append(f"{outcome} {message.tx}")  # the decision is durable BEFORE anyone hears it
            if self.crash_after_deciding:
                self.alive = False
                return
            self.broadcast(message.tx, outcome)

    def broadcast(self, tx: str, outcome: str) -> None:
        for participant in PARTICIPANTS:
            self.network.send(self.node_id, participant, Decision(tx, outcome))

    def recover(self) -> None:
        """After a restart, finish whatever the log says was decided."""
        self.alive = True
        outcome, tx = self.log[-1].split()
        self.broadcast(tx, outcome)


def run(no_voter: str | None = None, crash: bool = False) -> tuple[dict[str, Participant], dict[str, str]]:
    sim = Simulator(seed=5)
    network = Network(sim, latency=(1.0, 10.0))
    coordinator = Coordinator(network, sim, crash_after_deciding=crash)
    participants = {p: Participant(p, network, sim, votes_yes=(p != no_voter)) for p in PARTICIPANTS}
    network.register(coordinator)
    for participant in participants.values():
        network.register(participant)

    coordinator.begin("tx-1")
    sim.run_until(400)
    during = {p: participants[p].state for p in PARTICIPANTS}  # snapshot while the coordinator is down
    sim.run_until(500)
    if crash:
        coordinator.recover()  # the coordinator restarts at t = 500 ms
    sim.run_until(1000)
    return participants, during


def main() -> None:
    print("1. Every participant votes YES")
    happy, _ = run()
    print("   " + ", ".join(f"{p}: {happy[p].state}" for p in PARTICIPANTS))

    print("2. bank-b votes NO (say, insufficient funds)")
    vetoed, _ = run(no_voter="bank-b")
    print("   " + ", ".join(f"{p}: {vetoed[p].state}" for p in PARTICIPANTS))

    print("3. The coordinator logs COMMIT, then crashes before sending it")
    blocked, during = run(crash=True)
    print("   at t=400 ms (coordinator down): " + ", ".join(f"{p}: {s}" for p, s in during.items()))
    print("   after it recovers and reads its log: " + ", ".join(f"{p}: {blocked[p].state}" for p in PARTICIPANTS))
    longest = max(p.lock_held_ms for p in blocked.values())
    normal = max(p.lock_held_ms for p in happy.values())
    print(f"   rows stayed locked for up to {longest:.0f} ms (vs {normal:.0f} ms normally)")

    # The claims of the lecture, checked:
    assert all(p.state == "committed" for p in happy.values()), "all YES -> commit everywhere"
    assert all(p.state == "aborted" for p in vetoed.values()), "one NO -> abort everywhere (atomicity)"
    assert set(during.values()) == {"prepared"}, "after voting YES, participants are stuck in doubt"
    assert all(p.state == "committed" for p in blocked.values()), "the logged decision is completed on recovery"
    assert longest > 350, "in-doubt participants hold their locks for the whole coordinator outage"
    print("\n2PC is atomic, but it BLOCKS: a prepared participant must wait for the coordinator.")


if __name__ == "__main__":
    main()
