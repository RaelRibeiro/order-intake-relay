# Order Intake Relay

An ERP order intake API and AWS event adapter. The local API accepts JSON orders and atomic CSV batches, persists them in SQLite and exposes cursor-based ordering. The same validation and fingerprint are used by the AWS Lambda adapters.

![Order Intake Relay OpenAPI explorer showing GraphQL, orders, and CSV import endpoints](docs/preview.webp)

## Run locally

In a Python 3.12+ environment:

```text
python -m pip install -r requirements.txt
python -m uvicorn relay.api:create_app --factory --host 127.0.0.1 --port 8091
```

Open `http://127.0.0.1:8091/docs` for the OpenAPI interface.

```text
curl -H "Content-Type: text/csv" --data-binary "@examples/orders.csv" http://127.0.0.1:8091/imports/csv
curl http://127.0.0.1:8091/orders
python -m pytest -q
```

An identical order retry returns its existing result. Reusing an order ID with changed quantities or price returns 409. A conflicting row rolls back a whole CSV import.

Use `POST /graphql` for read-only queries with `orderId` and `amountCents` field selection. Set `RELAY_REDIS_URL` to enable an atomic fixed-window limit of ten CSV imports per minute per peer. The API returns 429 with `Retry-After` once a peer reaches the limit. The default local setup uses SQLite and starts without Redis.

## AWS adapter contracts

- `relay.aws.ingest_handler` handles SQS events and conditionally writes to the DynamoDB table named by `ORDERS_TABLE`. Its partition key is the string `order_id`. Configure `ReportBatchItemFailures` and a queue dead-letter policy.
- `relay.aws.publish_handler` publishes DynamoDB Stream INSERT records to the SNS topic named by `ORDERS_TOPIC_ARN`. Enable `NEW_IMAGE` for the stream. FIFO topics receive deterministic deduplication IDs. Downstream consumers should still be idempotent because notification delivery is at least once.
- For Lambda packaging, include `pydantic` in the deployment bundle for the target architecture and grant only the DynamoDB and SNS actions used by each function. The AWS SDK clients are supplied through the Lambda runtime or installed separately. The API runs locally and the AWS adapters are verified with local event fixtures and service doubles.
