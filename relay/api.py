import csv
import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated

from fastapi import FastAPI, HTTPException, Query, Request, Response
from redis import Redis, RedisError
from starlette.concurrency import run_in_threadpool

from relay.graphql_api import query_routes
from relay.orders import Intake, Order, OrderConflict, SQLiteOrders, read_csv
from relay.rate_limit import RedisImportLimiter

MAX_CSV_BYTES = 1_000_000


def create_app(database: Path | None = None, limiter: RedisImportLimiter | None = None) -> FastAPI:
    storage = SQLiteOrders(database or Path(os.getenv("RELAY_DB", "orders.sqlite3")))
    redis_url = os.getenv("RELAY_REDIS_URL")
    cache = Redis.from_url(redis_url, socket_connect_timeout=1, socket_timeout=1) if redis_url and limiter is None else None
    limiter = limiter or (RedisImportLimiter(cache) if cache is not None else None)

    @asynccontextmanager
    async def lifespan(app):
        try:
            yield
        finally:
            if cache is not None:
                await run_in_threadpool(cache.close)

    app = FastAPI(title="Order Intake Relay", version="1.0.0", lifespan=lifespan)
    app.include_router(query_routes(storage), prefix="/graphql")

    def receive(orders: list[Order]) -> Intake:
        try:
            return storage.receive(orders)
        except OrderConflict as error:
            raise HTTPException(409, f"Order {error.args[0]} has a different payload") from error

    @app.post("/orders")
    def submit(order: Order, response: Response) -> Intake:
        result = receive([order])
        response.status_code = 201 if result.created else 200
        return result

    @app.post("/imports/csv")
    async def upload(request: Request) -> Intake:
        if request.headers.get("content-type", "").partition(";")[0].strip().lower() != "text/csv":
            raise HTTPException(415, "Expected text/csv")
        if limiter is not None:
            try:
                delay = await run_in_threadpool(limiter.retry_after, request.client.host if request.client else "unknown")
            except RedisError as error:
                raise HTTPException(503, "Import rate limiter unavailable") from error
            if delay is not None:
                raise HTTPException(429, "Import limit exceeded", headers={"Retry-After": str(delay)})
        payload = bytearray()
        async for chunk in request.stream():
            if len(payload) + len(chunk) > MAX_CSV_BYTES:
                raise HTTPException(413, "CSV exceeds one megabyte")
            payload.extend(chunk)
        try:
            orders = read_csv(payload)
        except (ValueError, csv.Error) as error:
            raise HTTPException(422, str(error)) from error
        return await run_in_threadpool(receive, orders)

    @app.get("/orders")
    def search(after: Annotated[str, Query(max_length=64)] = "",
               limit: Annotated[int, Query(ge=1, le=100)] = 25) -> list[Order]:
        return storage.search(after, limit)

    return app
