"""The replicated state machine: a key-value store.

Raft replicates a log of commands; every node applies the committed commands in log order to an
identical deterministic state machine, so all nodes end in the same state.

Each command carries a client id and a sequence number. If a client retries a command (for
example because the leader crashed before answering), the store recognises the duplicate and
does not apply it twice, which gives exactly-once semantics (Ongaro & Ousterhout, 2014, section 8).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class Command:
    op: str  # "set" or "delete"
    key: str
    value: Any = None
    client: str = "anonymous"
    seq: int = 0


@dataclass
class KVStore:
    data: dict[str, Any] = field(default_factory=dict)
    last_seq: dict[str, int] = field(default_factory=dict)
    duplicates_ignored: int = 0

    def apply(self, command: Command) -> None:
        if command.seq and self.last_seq.get(command.client, 0) >= command.seq:
            self.duplicates_ignored += 1
            return
        if command.op == "set":
            self.data[command.key] = command.value
        elif command.op == "delete":
            self.data.pop(command.key, None)
        else:
            raise ValueError(f"unknown operation {command.op!r}")
        if command.seq:
            self.last_seq[command.client] = command.seq
