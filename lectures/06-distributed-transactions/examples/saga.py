"""Lecture 6, example 2: a saga, with compensations instead of a distributed lock.

Placing an order touches three services that each own their database: inventory, payments and
shipping. Instead of one distributed transaction, the order runs as a **saga**: a sequence of
local transactions, each with a **compensating action** that semantically undoes it.

    reserve stock  -> charge card     -> book courier
    (release stock)   (refund card)      (cancel courier)

If a step fails, the orchestrator runs the compensations of the completed steps in reverse order.

The last scenario shows what sagas give up: **isolation**. Order 2 reserves the last camera, so
order 3 (arriving while order 2 is still running) is refused as out of stock. Then order 2's
payment is declined and the camera is released: order 3 was refused for stock that, in the end,
was never sold.

Run:  python lectures/06-distributed-transactions/examples/saga.py
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field


class StepFailed(Exception):
    pass


@dataclass
class Inventory:
    stock: dict[str, int] = field(default_factory=lambda: {"camera": 1, "tripod": 5})
    reserved: dict[str, str] = field(default_factory=dict)  # order -> item

    def reserve(self, order: str, item: str) -> None:
        if self.stock[item] == 0:
            raise StepFailed(f"{item} out of stock")
        self.stock[item] -= 1
        self.reserved[order] = item

    def release(self, order: str) -> None:
        item = self.reserved.pop(order, None)  # idempotent: releasing twice is harmless
        if item is not None:
            self.stock[item] += 1


@dataclass
class Payments:
    card_limit: dict[str, int] = field(default_factory=lambda: {"alice": 1000, "bob": 100, "carol": 1000})
    charged: dict[str, int] = field(default_factory=dict)

    def charge(self, order: str, customer: str, amount: int) -> None:
        if amount > self.card_limit[customer]:
            raise StepFailed("card declined")
        self.charged[order] = amount

    def refund(self, order: str) -> None:
        self.charged.pop(order, None)  # idempotent: a retried refund does not pay out twice


@dataclass
class Shipping:
    regions: set[str] = field(default_factory=lambda: {"Cape Town", "Johannesburg"})
    booked: set[str] = field(default_factory=set)

    def book(self, order: str, city: str) -> None:
        if city not in self.regions:
            raise StepFailed(f"no courier for {city}")
        self.booked.add(order)

    def cancel(self, order: str) -> None:
        self.booked.discard(order)


@dataclass
class Shop:
    inventory: Inventory = field(default_factory=Inventory)
    payments: Payments = field(default_factory=Payments)
    shipping: Shipping = field(default_factory=Shipping)
    log: list[str] = field(default_factory=list)

    def place_order(
        self, order: str, customer: str, item: str, price: int, city: str,
        between_steps: Callable[[], None] | None = None,
    ) -> bool:  # fmt: skip
        steps: list[tuple[str, Callable[[], None], Callable[[], None]]] = [
            ("reserve stock", lambda: self.inventory.reserve(order, item), lambda: self.inventory.release(order)),
            ("charge card", lambda: self.payments.charge(order, customer, price), lambda: self.payments.refund(order)),
            ("book courier", lambda: self.shipping.book(order, city), lambda: self.shipping.cancel(order)),
        ]
        done: list[tuple[str, Callable[[], None]]] = []
        for name, action, compensation in steps:
            try:
                action()
            except StepFailed as error:
                self.log.append(f"{order}: {name} FAILED ({error})")
                for done_name, undo in reversed(done):  # compensate in reverse order
                    undo()
                    self.log.append(f"{order}:   compensated '{done_name}'")
                return False
            self.log.append(f"{order}: {name} ok")
            done.append((name, compensation))
            if between_steps is not None and name == "reserve stock":
                between_steps()  # other requests can run while the saga is in progress
        return True


def main() -> None:
    shop = Shop()
    ok = shop.place_order("order-1", "alice", "tripod", 80, "Cape Town")
    no_courier = shop.place_order("order-4", "alice", "tripod", 80, "Windhoek")

    refused: list[bool] = []
    declined = shop.place_order(
        "order-2", "bob", "camera", 600, "Johannesburg",
        between_steps=lambda: refused.append(shop.place_order("order-3", "carol", "camera", 600, "Cape Town")),
    )  # fmt: skip

    print("\n".join(shop.log))
    print(f"\nstock: {shop.inventory.stock}, charged: {shop.payments.charged}, booked: {sorted(shop.shipping.booked)}")

    shop.payments.refund("order-2")  # a retried compensation...
    shop.inventory.release("order-2")  # ...changes nothing the second time

    # The claims of the lecture, checked:
    assert ok and shop.payments.charged == {"order-1": 80}, "a successful saga commits every step"
    assert not no_courier and "order-4" not in shop.payments.charged, "a late failure refunds the card"
    assert not declined and shop.inventory.stock["camera"] == 1, "compensation released the camera"
    assert refused == [False], "...but order 3 was refused while order 2 held the camera: no isolation"
    assert shop.inventory.stock == {"camera": 1, "tripod": 4}, "compensations are idempotent"
    print("\nEvery saga ended all-or-nothing, but others could see (and act on) its intermediate state.")


if __name__ == "__main__":
    main()
