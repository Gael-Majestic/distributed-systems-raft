"""Lecture 1, example 2: a heartbeat failure detector cannot be both fast and accurate.

Node A sends a heartbeat to a monitor every 10 ms over a network with 1-10 ms latency that loses
5% of messages. Two things happen to A:

* at t = 400 ms it freezes for 150 ms (think of a long garbage-collection pause): it is alive,
  but silent;
* at t = 1000 ms it really crashes.

The monitor suspects A when it has heard nothing for ``timeout`` ms. For each timeout we count the
false suspicions (A suspected while alive) and the detection delay (how long after the real crash
the monitor notices). No timeout gets both right: that is the trade-off every system with
timeouts has to choose.

Run:  python lectures/01-why-distributed-systems-are-hard/examples/failure_detector.py
"""

from __future__ import annotations

from dataclasses import dataclass, field

from raftlab.sim import Network, Simulator

HEARTBEAT_MS = 10.0
PAUSE = (400.0, 550.0)  # A is alive but frozen
CRASH_AT = 1000.0
END = 1500.0


@dataclass
class Monitor:
    node_id: str = "monitor"
    alive: bool = True
    arrivals: list[float] = field(default_factory=list)
    sim: Simulator | None = None

    def receive(self, message: str) -> None:
        assert self.sim is not None
        self.arrivals.append(self.sim.now)


def heartbeat_arrivals(seed: int = 3) -> list[float]:
    sim = Simulator(seed)
    network = Network(sim, latency=(1.0, 10.0), drop_rate=0.05)
    monitor = Monitor(sim=sim)
    network.register(monitor)

    def beat() -> None:
        now = sim.now
        if now >= CRASH_AT:
            return  # crashed: silence forever
        if not PAUSE[0] <= now < PAUSE[1]:
            network.send("A", "monitor", "heartbeat")
        sim.schedule(HEARTBEAT_MS, beat)

    sim.schedule(0.0, beat)
    sim.run_until(END)
    return monitor.arrivals


def evaluate(arrivals: list[float], timeout: float) -> tuple[int, float]:
    """False suspicions while A is alive, and delay between the crash and its detection."""
    false_suspicions = 0
    previous = 0.0
    for arrival in arrivals:
        if arrival - previous > timeout:
            false_suspicions += 1  # a silent gap longer than the timeout, but A came back
        previous = arrival
    detected_at = previous + timeout  # after the last heartbeat, silence until suspected
    return false_suspicions, detected_at - CRASH_AT


def main() -> None:
    arrivals = heartbeat_arrivals()
    print(f"heartbeat every {HEARTBEAT_MS:.0f} ms, 5% loss, a {PAUSE[1] - PAUSE[0]:.0f} ms pause at t={PAUSE[0]:.0f},")
    print(f"a real crash at t={CRASH_AT:.0f} ms\n")
    print(f"{'timeout':>10}{'false suspicions':>18}{'crash detected after':>22}")
    results = {}
    for timeout in (15.0, 40.0, 100.0, 200.0):
        false_suspicions, delay = evaluate(arrivals, timeout)
        results[timeout] = (false_suspicions, delay)
        print(f"{timeout:>8.0f}ms{false_suspicions:>18}{delay:>20.0f}ms")

    # The claims of the lecture, checked:
    assert results[15.0][0] > 1, "a very short timeout mistakes lost or slow heartbeats for a crash"
    assert results[100.0][0] == 1, "a medium timeout still mistakes the 150 ms pause for a crash"
    assert results[200.0][0] == 0, "only a timeout longer than the pause avoids false suspicions..."
    assert results[200.0][1] > results[15.0][1] + 150, "...and it detects the real crash much later"
    print("\nShort timeouts: fast detection, many false alarms. Long timeouts: no false alarms, slow detection.")
    print("A silent node may be dead, slow, paused, or cut off: from the outside these look the same.")


if __name__ == "__main__":
    main()
