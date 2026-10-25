"""Lecture 1, example 1: retries over a lossy network, with and without idempotency keys.

A client deposits 1 unit, 100 times, into an account on a server. The network loses 30% of the
messages in each direction. When the client hears nothing back within its timeout it cannot tell
whether the request was lost (nothing happened) or the reply was lost (the deposit happened), so
it sends the request again.

* Without deduplication, every retry whose original request did arrive is applied twice.
* With an idempotency key (a unique id per logical request, reused on every retry), the server
  remembers which requests it has already applied and only replays the answer.

Run:  python lectures/01-why-distributed-systems-are-hard/examples/retries_and_idempotency.py
"""

from __future__ import annotations

from dataclasses import dataclass, field

from raftlab.sim import Network, Simulator

DEPOSITS = 100
DROP_RATE = 0.3  # each message, request or reply, is lost with this probability
TIMEOUT_MS = 30.0  # latency is 1-10 ms each way, so a round trip never takes longer than 20 ms


@dataclass
class Deposit:
    request_id: str
    amount: int


@dataclass
class Ack:
    request_id: str


@dataclass
class AccountServer:
    node_id: str
    network: Network
    deduplicate: bool
    alive: bool = True
    balance: int = 0
    applied: set[str] = field(default_factory=set)

    def receive(self, message: Deposit) -> None:
        if self.deduplicate and message.request_id in self.applied:
            pass  # already applied: do not apply again, just acknowledge again
        else:
            self.balance += message.amount
            self.applied.add(message.request_id)
        self.network.send(self.node_id, "client", Ack(message.request_id))


@dataclass
class Client:
    node_id: str
    network: Network
    sim: Simulator
    alive: bool = True
    acknowledged: set[str] = field(default_factory=set)
    attempts: int = 0

    def deposit(self, request_id: str, amount: int) -> None:
        if request_id in self.acknowledged:
            return
        self.attempts += 1
        self.network.send(self.node_id, "server", Deposit(request_id, amount))
        # No answer within the timeout? Try again, with the SAME request id.
        self.sim.schedule(TIMEOUT_MS, lambda: self.deposit(request_id, amount))

    def receive(self, message: Ack) -> None:
        self.acknowledged.add(message.request_id)


def run(deduplicate: bool, seed: int = 7) -> tuple[int, int]:
    sim = Simulator(seed)
    network = Network(sim, latency=(1.0, 10.0), drop_rate=DROP_RATE)
    server = AccountServer("server", network, deduplicate)
    client = Client("client", network, sim)
    network.register(server)
    network.register(client)
    for n in range(DEPOSITS):
        client.deposit(f"deposit-{n}", 1)
    sim.run_for(10_000)
    assert len(client.acknowledged) == DEPOSITS, "every deposit is eventually acknowledged"
    return server.balance, client.attempts


def main() -> None:
    naive_balance, naive_attempts = run(deduplicate=False)
    safe_balance, safe_attempts = run(deduplicate=True)

    print(f"{DEPOSITS} deposits of 1, {DROP_RATE:.0%} of messages lost in each direction\n")
    print(f"{'server':<28}{'attempts sent':>14}{'final balance':>15}")
    print(f"{'no deduplication':<28}{naive_attempts:>14}{naive_balance:>15}")
    print(f"{'idempotency keys':<28}{safe_attempts:>14}{safe_balance:>15}")

    # The claims of the lecture, checked:
    assert naive_balance > DEPOSITS, "retries without deduplication apply some deposits twice"
    assert safe_balance == DEPOSITS, "with idempotency keys each deposit is applied exactly once"
    print(
        f"\nWithout deduplication the account gained {naive_balance - DEPOSITS} units nobody paid for: "
        "lost replies made the client retry deposits that had already happened."
    )
    print("With idempotency keys, at-least-once delivery + deduplication = exactly-once effect.")


if __name__ == "__main__":
    main()
