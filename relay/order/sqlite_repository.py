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
        if not orders:
            return Intake()
        ids = list(dict.fromkeys(order.order_id for order in orders))
        with closing(self.connect()) as connection, connection:
            connection.execute("BEGIN IMMEDIATE")
            existing = {}
            for offset in range(0, len(ids), 500):
                chunk = ids[offset:offset + 500]
                marks = ",".join("?" for _ in chunk)
                records = connection.execute(
                    f"SELECT order_id, sku, quantity, amount_cents FROM orders WHERE order_id IN ({marks})",
                    chunk,
                )
                for row in records:
                    existing[row["order_id"]] = (row["sku"], row["quantity"], row["amount_cents"])
            inserts = []
            for order in orders:
                fields = (order.sku, order.quantity, order.amount_cents)
                if order.order_id in existing:
                    if existing[order.order_id] != fields:
                        raise OrderConflict(order.order_id)
                    continue
                existing[order.order_id] = fields
                inserts.append((order.order_id, *fields, order.fingerprint()))
            if inserts:
                connection.executemany(
                    "INSERT INTO orders (order_id, sku, quantity, amount_cents, fingerprint) VALUES (?, ?, ?, ?, ?)",
                    inserts,
                )
        created = len(inserts)
        return Intake(created, len(orders) - created)

    def search(self, after: str, limit: int) -> list[Order]:
        with closing(self.connect()) as connection:
            records = connection.execute(
                "SELECT order_id, sku, quantity, amount_cents FROM orders WHERE order_id > ? "
                "ORDER BY order_id LIMIT ?", (after, limit)
            ).fetchall()
        return [Order.model_validate(dict(row)) for row in records]
