import csv
import io
import json
import sqlite3
from contextlib import closing
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field


class Order(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    order_id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,64}$")
    sku: str = Field(pattern=r"^[A-Z0-9_-]{1,64}$")
    quantity: int = Field(ge=1, le=1000)
    amount_cents: int = Field(ge=1, le=100_000_000)

    def fingerprint(self) -> str:
        payload = json.dumps(self.model_dump(), separators=(",", ":"), sort_keys=True)
        return sha256(payload.encode()).hexdigest()


class OrderConflict(Exception):
    pass


def read_csv(payload: bytes) -> list[Order]:
    fields = set(Order.model_fields)
    rows = csv.DictReader(io.StringIO(payload.decode("utf-8-sig"), newline=""), strict=True)
    if not rows.fieldnames or len(rows.fieldnames) != len(fields) or set(rows.fieldnames) != fields:
        raise ValueError("Expected order_id, sku, quantity and amount_cents columns")
    orders = []
    for row in rows:
        if len(orders) == 500 or None in row:
            raise ValueError(f"CSV row {rows.line_num} exceeds the import limits")
        try:
            orders.append(Order.model_validate(row))
        except ValueError as error:
            raise ValueError(f"Invalid values at CSV row {rows.line_num}") from error
    if not orders:
        raise ValueError("CSV has no orders")
    return orders


@dataclass(frozen=True)
class Intake:
    created: int = 0
    replayed: int = 0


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
