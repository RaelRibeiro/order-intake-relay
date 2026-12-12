import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from redis import Redis
from starlette.concurrency import run_in_threadpool

from relay.http.graphql import query_routes
from relay.http.orders import order_routes
from relay.integration.redis import RedisImportLimiter
from relay.order.sqlite_repository import SQLiteOrders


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
    app.include_router(order_routes(storage, limiter))
    return app
