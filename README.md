# Order Intake Relay

An ERP order intake API and AWS event adapter. The local API accepts JSON orders and atomic CSV batches, persists them in SQLite and exposes cursor-based ordering. The same validation and fingerprint are used by the AWS Lambda adapters.

![Order Intake Relay OpenAPI explorer showing GraphQL, orders, and CSV import endpoints](docs/preview.webp)

## CSV import performance

For a repeated 500-row import, the original implementation attempted 500 inserts and issued 500 lookups. The new implementation reads the stored rows in one query, checks every field and inserts only new orders. A single write transaction protects the check and insert. A conflicting ID still rejects the entire batch.

| Workload | Concurrent clients | p95 before → after | Requests/s before → after |
|---|---:|---:|---:|
| New orders | 1 | 18.295 → 16.541 ms | 52.70 → 66.23 |
| Identical retries | 1 | 13.015 → 5.860 ms | 80.30 → 186.94 |
| Identical retries | 8 | 340.209 → 183.527 ms | 68.04 → 139.62 |

The single-client retry p95 fell by 55%. At eight clients the tail remained high because SQLite serializes writers. Each scenario used eight warm-up requests followed by 120 timed requests with synthetic CSV input. Every response was checked for status and exact order counts. Each client waited for its response before sending the next request.

These are single-run, in-process HTTPX/ASGI measurements including FastAPI, CSV parsing, validation and a temporary SQLite database. Redis, network latency, external services and production traffic are outside the measurement. Client count describes the load tested. Production capacity requires a separate sustained network test under a specified latency target.

Run `python -m benchmarks.csv_load` from the repository root at revisions `44d2703` and `d60fb3c` with the same dependencies. The [baseline](benchmarks/before.json) and [optimized run](benchmarks/after.json) include individual timings, runtime versions and full Git revisions.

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
