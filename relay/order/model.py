import json
from dataclasses import dataclass
from hashlib import sha256

from pydantic import BaseModel, ConfigDict, Field


class Order(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    order_id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,64}$")
    sku: str = Field(pattern=r"^[A-Z0-9_-]{1,64}$")
    quantity: int = Field(ge=1, le=1000)
    amount_cents: int = Field(ge=1, le=100_000_000)

    def fingerprint(self) -> str:
        payload = json.dumps(self.model_dump(), separators=(",", ":"), sort_keys=True)
        return sha256(payload.encode()).hexdigest()


class OrderConflict(Exception):
    pass


@dataclass(frozen=True)
class Intake:
    created: int = 0
    replayed: int = 0
