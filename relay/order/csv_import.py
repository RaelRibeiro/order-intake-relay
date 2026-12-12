import csv
import io

from relay.order.model import Order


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
