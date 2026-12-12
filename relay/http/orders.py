import csv
from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Request, Response
from redis import RedisError
from starlette.concurrency import run_in_threadpool

from relay.integration.redis import RedisImportLimiter
from relay.order.csv_import import read_csv
from relay.order.model import Intake, Order, OrderConflict
from relay.order.repository import OrderRepository

MAX_CSV_BYTES = 1_000_000


def order_routes(storage: OrderRepository, limiter: RedisImportLimiter | None) -> APIRouter:
    router = APIRouter()

    def receive(orders: list[Order]) -> Intake:
        try:
            return storage.receive(orders)
        except OrderConflict as error:
            raise HTTPException(409, f"Order {error.args[0]} has a different payload") from error

    @router.post("/orders")
    def submit(order: Order, response: Response) -> Intake:
        result = receive([order])
        response.status_code = 201 if result.created else 200
        return result

    @router.post("/imports/csv")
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

    @router.get("/orders")
    def search(after: Annotated[str, Query(max_length=64)] = "",
               limit: Annotated[int, Query(ge=1, le=100)] = 25) -> list[Order]:
        return storage.search(after, limit)

    return router
