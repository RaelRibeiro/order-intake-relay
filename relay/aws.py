import json
import logging
import os

from relay.orders import Order, OrderConflict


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


def process_queue(event, client, table: str):
    failures = []
    fifo_blocked = False
    for record in event["Records"]:
        identifier = record["messageId"]
        group = record.get("attributes", {}).get("MessageGroupId")
        if fifo_blocked:
            failures.append({"itemIdentifier": identifier})
            continue
        try:
            put_order(client, table, Order.model_validate_json(record["body"]))
        except Exception as error:
            logging.getLogger(__name__).warning("Queue message %s failed: %s", identifier, type(error).__name__)
            failures.append({"itemIdentifier": identifier})
            if group:
                fifo_blocked = True
    return {"batchItemFailures": failures}


def publish_stream(event, client, topic: str):
    for record in event["Records"]:
        if record["eventName"] != "INSERT":
            continue
        item = record["dynamodb"]["NewImage"]
        order = Order(order_id=item["order_id"]["S"], sku=item["sku"]["S"],
                      quantity=item["quantity"]["N"], amount_cents=item["amount_cents"]["N"])
        request = {
            "TopicArn": topic,
            "Message": json.dumps({"type": "order.accepted", "data": order.model_dump()}, separators=(",", ":")),
        }
        if topic.endswith(".fifo"):
            request["MessageGroupId"] = order.order_id
            request["MessageDeduplicationId"] = order.fingerprint()
        client.publish(**request)


def ingest_handler(event, context):
    import boto3
    return process_queue(event, boto3.client("dynamodb"), os.environ["ORDERS_TABLE"])


def publish_handler(event, context):
    import boto3
    publish_stream(event, boto3.client("sns"), os.environ["ORDERS_TOPIC_ARN"])
