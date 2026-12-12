import sqlite3
from contextlib import closing
from pathlib import Path

from relay.order.model import Intake, Order, OrderConflict


class SQLiteOrders:
    def __init__(self, database: Path):
        self.database = database
        with closing(self.connect()) as connection, connection:
            connection.executescript(
                "CREATE TABLE IF NOT EXISTS orders ("
                "order_id TEXT PRIMARY KEY, sku TEXT NOT NULL, quantity INTEGER NOT NULL CHECK(quantity > 0), "
                "amount_cents INTEGER NOT NULL CHECK(amount_cents > 0), fingerprint TEXT NOT NULL);"
            )

    def connect(self):
        connection = sqlite3.connect(self.database, timeout=10)
        connection.row_factory = sqlite3.Row
        return connection

    def receive(self, orders: list[Order]) -> Intake:
        created = 0
        with closing(self.connect()) as connection, connection:
            connection.execute("BEGIN IMMEDIATE")
            for order in orders:
                data = order.model_dump()
                fingerprint = order.fingerprint()
                inserted = connection.execute(
                    "INSERT INTO orders VALUES (:order_id, :sku, :quantity, :amount_cents, :fingerprint) "
                    "ON CONFLICT(order_id) DO NOTHING",
                    {**data, "fingerprint": fingerprint},
                ).rowcount
                if not inserted:
                    existing = connection.execute(
                        "SELECT fingerprint FROM orders WHERE order_id = ?", (order.order_id,)
                    ).fetchone()
                    if existing["fingerprint"] != fingerprint:
                        raise OrderConflict(order.order_id)
                created += inserted
        return Intake(created, len(orders) - created)

    def search(self, after: str, limit: int) -> list[Order]:
        with closing(self.connect()) as connection:
            records = connection.execute(
                "SELECT order_id, sku, quantity, amount_cents FROM orders WHERE order_id > ? "
                "ORDER BY order_id LIMIT ?", (after, limit)
            ).fetchall()
        return [Order.model_validate(dict(row)) for row in records]
