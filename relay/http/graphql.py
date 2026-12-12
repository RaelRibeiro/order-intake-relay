import strawberry
from strawberry.fastapi import GraphQLRouter

from relay.order.repository import OrderRepository


@strawberry.type
class OrderResult:
    order_id: str
    sku: str
    quantity: int
    amount_cents: int


def query_routes(storage: OrderRepository):
    @strawberry.type
    class Query:
        @strawberry.field
        def orders(self, after: str = "", limit: int = 25) -> list[OrderResult]:
            if len(after) > 64 or not 1 <= limit <= 100:
                raise ValueError("Limit must be between 1 and 100")
            return [OrderResult(**order.model_dump()) for order in storage.search(after, limit)]

    return GraphQLRouter(strawberry.Schema(query=Query), allow_queries_via_get=False)
