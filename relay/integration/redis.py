from hashlib import sha256

from redis import Redis


class RedisImportLimiter:
    def __init__(self, cache: Redis, limit: int = 10, seconds: int = 60):
        self.cache = cache
        self.limit = limit
        self.seconds = seconds

    def retry_after(self, peer: str) -> int | None:
        key = "order-relay:imports:" + sha256(peer.encode()).hexdigest()
        with self.cache.pipeline() as transaction:
            transaction.incr(key)
            transaction.expire(key, self.seconds, nx=True)
            transaction.ttl(key)
            count, _, ttl = transaction.execute()
        return max(1, ttl) if count > self.limit else None
