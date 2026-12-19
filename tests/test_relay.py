import json
import os
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from redis import Redis

from relay.api import create_app
from relay.aws import process_queue, publish_stream
from relay.order.model import OrderConflict
from relay.orders import Order, SQLiteOrders
from relay.rate_limit import RedisImportLimiter


def order(order_id="ERP-1", quantity=1):
    return {"order_id": order_id, "sku": "PART-1", "quantity": quantity, "amount_cents": 2000}


def test_api_replay_conflict_and_atomic_import(tmp_path):
    client = TestClient(create_app(tmp_path / "orders.sqlite3"))
    assert client.post("/orders", json=order()).status_code == 201
    assert client.post("/orders", json=order()).json() == {"created": 0, "replayed": 1}
    assert client.post("/orders", json=order(quantity=9)).status_code == 409
    headers = {"Content-Type": "text/csv; charset=utf-8"}
    mixed = "order_id,sku,quantity,amount_cents\nERP-2,PART-1,1,2000\nERP-1,PART-1,9,2000\n"
    assert client.post("/imports/csv", content=mixed, headers=headers).status_code == 409
    assert client.get("/orders?limit=1").json() == [order()]
    assert client.get("/orders?after=ERP-1").json() == []
    valid = mixed.rsplit("ERP-1", 1)[0]
    assert client.post("/imports/csv", content=valid, headers=headers).json() == {"created": 1, "replayed": 0}
    assert client.get("/orders?after=ERP-1&limit=1").json() == [order("ERP-2")]
    graphql = client.post("/graphql", json={"query": '{ orders(after:"ERP-1", limit:1) { orderId amountCents } }'})
    assert graphql.json() == {"data": {"orders": [{"orderId": "ERP-2", "amountCents": 2000}]}}
    assert client.post("/imports/csv", content=b"x" * 1_000_001, headers=headers).status_code == 413
    assert client.post("/imports/csv", content=b"invalid", headers=headers).status_code == 422
    assert client.post("/imports/csv", content=b"invalid").status_code == 415


def test_batch_duplicates_and_conflict_across_lookup_chunks(tmp_path):
    storage = SQLiteOrders(tmp_path / "batch.sqlite3")
    original = Order(**order("ERP-501"))
    result = storage.receive([original, original])
    assert (result.created, result.replayed) == (1, 1)
    batch = [Order(**order(f"ERP-{i}")) for i in range(501)]
    with pytest.raises(OrderConflict):
        storage.receive(batch + [Order(**order("ERP-501", 2))])
    assert storage.search("", 10) == [original]
    with pytest.raises(OrderConflict):
        storage.receive([batch[0], batch[0].model_copy(update={"sku": "OTHER"})])
    assert storage.search("", 10) == [original]
    assert storage.receive(batch + [original]).created == 501


def test_concurrent_retries(tmp_path):
    storage = SQLiteOrders(tmp_path / "race.sqlite3")
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(lambda _: storage.receive([Order(**order())]), range(12)))
    assert sum(item.created for item in results) == 1
    assert sum(item.replayed for item in results) == 11


class Duplicate(Exception):
    pass


class Dynamo:
    exceptions = SimpleNamespace(ConditionalCheckFailedException=Duplicate)

    def __init__(self):
        self.items = {}

    def put_item(self, *, TableName, Item, ConditionExpression):
        assert TableName == "orders"
        assert ConditionExpression == "attribute_not_exists(order_id)"
        key = Item["order_id"]["S"]
        if key in self.items:
            raise Duplicate()
        self.items[key] = Item

    def get_item(self, *, TableName, Key, ConsistentRead):
        assert TableName == "orders" and ConsistentRead
        return {"Item": self.items[Key["order_id"]["S"]]}


def record(identifier, payload, group=None):
    return {"messageId": identifier, "body": json.dumps(payload),
            "attributes": {} if group is None else {"MessageGroupId": group}}


def test_sqs_partial_failures_and_fifo():
    dynamo = Dynamo()
    standard = {"Records": [record("one", order()), record("retry", order()),
                            record("conflict", order(quantity=3)), record("two", order("ERP-2"))]}
    assert process_queue(standard, dynamo, "orders") == {"batchItemFailures": [{"itemIdentifier": "conflict"}]}
    fifo = {"Records": [record("conflict", order(quantity=4), "A"), record("three", order("ERP-3"), "B")]}
    assert process_queue(fifo, dynamo, "orders") == {
        "batchItemFailures": [{"itemIdentifier": "conflict"}, {"itemIdentifier": "three"}]}
    assert set(dynamo.items) == {"ERP-1", "ERP-2"}


def test_dynamo_stream_publishes_stable_sns_fifo_message():
    dynamo = Dynamo()
    process_queue({"Records": [record("one", order())]}, dynamo, "orders")
    calls = []
    sns = SimpleNamespace(publish=lambda **message: calls.append(message))
    stream = {"Records": [{"eventName": "MODIFY"}, {
        "eventName": "INSERT", "dynamodb": {"NewImage": dynamo.items["ERP-1"]}}]}
    publish_stream(stream, sns, "arn:aws:sns:us-east-1:123456789012:orders.fifo")
    assert len(calls) == 1
    assert calls[0]["MessageGroupId"] == "ERP-1"
    assert calls[0]["MessageDeduplicationId"] == Order(**order()).fingerprint()
    assert json.loads(calls[0]["Message"]) == {"type": "order.accepted", "data": order()}


def test_redis_window_against_server():
    url = os.getenv("RELAY_TEST_REDIS_URL")
    if not url:
        pytest.skip("Set RELAY_TEST_REDIS_URL for the Redis integration test")
    with Redis.from_url(url) as cache:
        limiter = RedisImportLimiter(cache, limit=2, seconds=10)
        peer = str(uuid4())
        assert limiter.retry_after(peer) is None
        assert limiter.retry_after(peer) is None
        assert 1 <= limiter.retry_after(peer) <= 10
        assert limiter.retry_after(str(uuid4())) is None
