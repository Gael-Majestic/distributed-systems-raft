"""Lecture 3, example 2: replication lag breaks "read your writes" and "monotonic reads".

A leader replicates every write to two followers **asynchronously**: follower F1 applies it after
20 ms, follower F2 after 120 ms. Reads are served by followers to spread the load.

1. Read your writes: a user renames their profile, the write is acknowledged by the leader, and
   10 ms later the page reloads from a follower that has not applied it yet: the user sees the old
   name and thinks the change was lost.
2. Monotonic reads: the user reads from F1 (already updated), then from F2 (still behind). Time
   appears to go backwards.

The fix used by many systems: the client keeps the **version** of the last value it wrote or read
(a session token). A replica only answers when it has caught up to that version; otherwise the
read goes to the leader (or waits).

Run:  python lectures/03-replication-and-consistency/examples/replication_lag.py
"""

from __future__ import annotations

from dataclasses import dataclass, field

from raftlab.sim import Simulator


@dataclass
class Replica:
    name: str
    version: int = 0
    value: str = "Thandi"
    applied: list[tuple[float, int]] = field(default_factory=list)

    def apply(self, version: int, value: str, now: float) -> None:
        self.version, self.value = version, value
        self.applied.append((now, version))


@dataclass
class Database:
    sim: Simulator
    lag_ms: dict[str, float]
    leader: Replica = field(default_factory=lambda: Replica("leader"))
    followers: dict[str, Replica] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.followers = {name: Replica(name) for name in self.lag_ms}

    def write(self, value: str) -> int:
        """Acknowledged as soon as the leader has it; followers get it later (async replication)."""
        version = self.leader.version + 1
        self.leader.apply(version, value, self.sim.now)
        for name, lag in self.lag_ms.items():
            follower = self.followers[name]
            self.sim.schedule(lag, lambda f=follower: f.apply(version, value, self.sim.now))
        return version

    def read(self, follower: str, at_least: int = 0) -> tuple[str, int, str]:
        """Read from a follower; with a session token, fall back to the leader if it is behind."""
        replica = self.followers[follower]
        if replica.version >= at_least:
            return replica.value, replica.version, replica.name
        return self.leader.value, self.leader.version, "leader"


def main() -> None:
    sim = Simulator()
    db = Database(sim, lag_ms={"F1": 20.0, "F2": 120.0})

    print("t=0 ms     user renames the profile to 'Thandi Nkosi' (acknowledged by the leader)")
    token = db.write("Thandi Nkosi")

    sim.run_until(10)
    stale_value, _, _ = db.read("F1")
    fixed_value, _, served_by = db.read("F1", at_least=token)
    print(f"t=10 ms    read from F1 without a token: {stale_value!r}   <- the user's own write is missing")
    print(f"           read from F1 with token v{token}:   {fixed_value!r} (served by {served_by})")

    sim.run_until(30)
    first_value, first_version, _ = db.read("F1")
    second_value, second_version, _ = db.read("F2")
    print(f"t=30 ms    read from F1: {first_value!r} (v{first_version}), ", end="")
    print(f"then from F2: {second_value!r} (v{second_version})")
    print("           <- monotonic reads violated: the second read is older than the first")
    session = first_version  # the session remembers the newest version it has seen
    monotonic_value, _, served_by = db.read("F2", at_least=session)
    print(f"           with the session token v{session}, the second read returns {monotonic_value!r} ({served_by})")

    sim.run_until(200)
    converged = {r.name: r.value for r in [db.leader, *db.followers.values()]}
    print(f"t=200 ms   all replicas: {converged}  <- eventual consistency: they converge... eventually")

    # The claims of the lecture, checked:
    assert stale_value == "Thandi", "an async follower can miss the user's acknowledged write"
    assert fixed_value == "Thandi Nkosi", "a session token restores read-your-writes"
    assert first_version > second_version, "reading two lagging followers can go back in time"
    assert monotonic_value == "Thandi Nkosi", "the token also gives monotonic reads"
    assert set(converged.values()) == {"Thandi Nkosi"}, "without new writes all replicas converge"


if __name__ == "__main__":
    main()
