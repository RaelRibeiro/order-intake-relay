from relay.order.model import Order, OrderConflict


def put_order(client, table: str, order: Order):
    key = {"order_id": {"S": order.order_id}}
    fingerprint = order.fingerprint()
    item = {
        **key, "sku": {"S": order.sku}, "quantity": {"N": str(order.quantity)},
        "amount_cents": {"N": str(order.amount_cents)}, "fingerprint": {"S": fingerprint},
    }
    try:
        client.put_item(TableName=table, Item=item, ConditionExpression="attribute_not_exists(order_id)")
    except client.exceptions.ConditionalCheckFailedException:
        current = client.get_item(TableName=table, Key=key, ConsistentRead=True).get("Item")
        if not current or current.get("fingerprint") != {"S": fingerprint}:
            raise OrderConflict(order.order_id) from None
