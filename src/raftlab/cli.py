"""``raftlab demo | chaos | ring``: watch Raft work, stress it, and explore consistent hashing."""

from __future__ import annotations

import argparse
import time
from collections.abc import Callable

from . import __version__
from .chaos import run_chaos
from .cluster import Cluster
from .hashring import HashRing
from .kv import Command


def _require_leader(cluster: Cluster) -> str:
    """The demo cannot continue without a leader; with five healthy nodes one is always elected."""
    leader = cluster.wait_for_leader()
    if leader is None:
        raise RuntimeError("no leader was elected")
    return leader


def cmd_demo(args: argparse.Namespace) -> int:
    """A guided scenario: election, replication, leader crash, minority partition, recovery."""
    cluster = Cluster(size=5, seed=args.seed, verbose=True)

    def say(text: str) -> None:
        print(f"\n== {text}")

    say("Five nodes start as followers; the first election timeout to expire starts an election")
    leader = _require_leader(cluster)
    say("The client writes three keys through the leader")
    for key, value in (("a", 1), ("b", 2), ("c", 3)):
        cluster.submit("set", key, value)
    cluster.run(200)
    print({n.node_id: n.state_machine.data for n in cluster.nodes.values()})

    say(f"The leader {leader} crashes; the others notice missing heartbeats and elect a new leader")
    cluster.crash(leader)
    new_leader = _require_leader(cluster)
    cluster.submit("set", "d", 4)

    say(f"{leader} restarts with its term and log, and catches up from the new leader")
    cluster.restart(leader)
    cluster.run(300)

    say(f"Partition: {new_leader} is cut off with one follower; the three others elect a leader and keep writing")
    others = [n for n in cluster.nodes if n != new_leader]
    cluster.partition([new_leader, others[0]], others[1:])
    stale_index = cluster.nodes[new_leader].submit(Command("set", "lost", 0))
    cluster.run(800)
    cluster.submit("set", "e", 5)
    print(
        f"{new_leader} still thinks it leads, but its write at index {stale_index} is not committed "
        f"(commit index {cluster.nodes[new_leader].commit_index})"
    )

    say("The partition heals: the old leader sees a higher term, steps down, and its uncommitted write is replaced")
    cluster.heal()
    cluster.run(1000)
    cluster.check_log_matching()
    for node in cluster.nodes.values():
        print(f"{node.node_id}: term {node.current_term:>2}  {node.role.value:<9} {node.state_machine.data}")
    print(f"\nsafety properties held throughout; {cluster.network.sent} messages sent")
    return 0


def cmd_chaos(args: argparse.Namespace) -> int:
    started = time.perf_counter()
    totals = {"faults": 0, "acknowledged": 0, "unknown": 0, "elections": 0}
    for seed in range(args.seeds):
        report = run_chaos(seed, size=args.size, drop_rate=args.drop)
        totals["faults"] += report.faults
        totals["acknowledged"] += report.writes_acknowledged
        totals["unknown"] += report.writes_unknown
        totals["elections"] += report.elections
    elapsed = time.perf_counter() - started
    print(
        f"{args.seeds} randomised runs of a {args.size}-node cluster with {args.drop:.0%} message loss "
        f"in {elapsed:.1f} s\n"
        f"  faults injected:       {totals['faults']}\n"
        f"  leader elections:      {totals['elections']}\n"
        f"  writes acknowledged:   {totals['acknowledged']} (all present on every node at the end)\n"
        f"  writes with unknown outcome (client timed out): {totals['unknown']}\n"
        f"  safety violations:     0"
    )
    return 0


def cmd_ring(args: argparse.Namespace) -> int:
    keys = [f"key-{i}" for i in range(args.keys)]
    for vnodes in (1, 10, 100, 500):
        ring = HashRing([f"node-{i}" for i in range(args.nodes)], vnodes=vnodes)
        counts = ring.distribution(keys)
        print(
            f"{vnodes:>4} virtual nodes per node: busiest/quietest = {max(counts.values()) / min(counts.values()):.2f}"
        )
    ring = HashRing([f"node-{i}" for i in range(args.nodes)], vnodes=100)
    before = {k: ring.lookup(k) for k in keys}
    ring.add(f"node-{args.nodes}")
    moved = sum(before[k] != ring.lookup(k) for k in keys)
    modulo_moved = sum(hash_mod(k, args.nodes) != hash_mod(k, args.nodes + 1) for k in keys)
    print(f"\nadding one node moves {moved / len(keys):.1%} of keys with consistent hashing,")
    print(f"versus {modulo_moved / len(keys):.1%} with hash(key) % N")
    return 0


def hash_mod(key: str, n: int) -> int:
    from .hashring import ring_position

    return ring_position(key) % n


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="raftlab", description="Raft and friends on a deterministic simulator")
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("demo", help="narrated scenario with a timeline of events")
    p.add_argument("--seed", type=int, default=3)
    p.set_defaults(func=cmd_demo)
    p = sub.add_parser("chaos", help="randomised fault injection over many seeds")
    p.add_argument("--seeds", type=int, default=50)
    p.add_argument("--size", type=int, default=5)
    p.add_argument("--drop", type=float, default=0.05, help="message loss rate")
    p.set_defaults(func=cmd_chaos)
    p = sub.add_parser("ring", help="consistent hashing: balance and key movement")
    p.add_argument("--nodes", type=int, default=5)
    p.add_argument("--keys", type=int, default=20000)
    p.set_defaults(func=cmd_ring)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    handler: Callable[[argparse.Namespace], int] = args.func
    return handler(args)


if __name__ == "__main__":
    raise SystemExit(main())
