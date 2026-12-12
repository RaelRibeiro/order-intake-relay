import json
import os

from relay.order.model import Order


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


def publish_handler(event, context):
    import boto3
    publish_stream(event, boto3.client("sns"), os.environ["ORDERS_TOPIC_ARN"])
