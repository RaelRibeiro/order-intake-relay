from typing import Protocol

from relay.order.model import Intake, Order


class OrderRepository(Protocol):
    def receive(self, orders: list[Order]) -> Intake: ...

    def search(self, after: str, limit: int) -> list[Order]: ...
