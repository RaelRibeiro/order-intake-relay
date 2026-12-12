import logging
import os

from relay.integration.dynamo import put_order
from relay.order.model import Order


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


def ingest_handler(event, context):
    import boto3
    return process_queue(event, boto3.client("dynamodb"), os.environ["ORDERS_TABLE"])
