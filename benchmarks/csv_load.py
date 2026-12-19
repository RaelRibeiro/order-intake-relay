import asyncio
import json
import os
import platform
import sqlite3
import statistics
import subprocess
import tempfile
import time
from pathlib import Path

import httpx

from relay.api import create_app


def batch(prefix):
    rows = ["order_id,sku,quantity,amount_cents"]
    rows.extend(f"{prefix}-{i},PART-{i},1,2000" for i in range(500))
    return "\n".join(rows).encode()


async def measure(client, mode, workers, count):
    payloads = [batch(str(i)) for i in range(count)] if mode == "fresh" else [batch("seed")] * count
    created = 500 if mode == "fresh" else 0
    samples = []

    async def worker(index):
        for i in range(index, count, workers):
            start = time.perf_counter()
            response = await client.post("/imports/csv", content=payloads[i], headers={"Content-Type": "text/csv"})
            elapsed = time.perf_counter() - start
            if response.status_code != 200 or response.json() != {"created": created, "replayed": 500-created}:
                raise RuntimeError(response.text)
            samples.append(round(elapsed * 1000, 3))

    start = time.perf_counter()
    await asyncio.gather(*(worker(i) for i in range(workers)))
    duration = time.perf_counter() - start
    return dict(mode=mode, clients=workers, requests=count, requests_per_second=round(count/duration, 2),
                p50_ms=statistics.median(samples), p95_ms=sorted(samples)[(count*95-1)//100], samples_ms=samples)


async def main():
    os.environ.pop("RELAY_REDIS_URL", None)
    results = []
    for mode, workers in [("fresh", 1), ("replay", 1), ("replay", 8)]:
        with tempfile.TemporaryDirectory() as directory:
            app = create_app(Path(directory) / "orders.sqlite3")
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://local") as client:
                seed = await client.post("/imports/csv", content=batch("seed"), headers={"Content-Type": "text/csv"})
                if seed.json() != {"created": 500, "replayed": 0}:
                    raise RuntimeError(seed.text)
                await measure(client, "replay", workers, 8)
                results.append(await measure(client, mode, workers, 120))
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    print(json.dumps(dict(revision=revision, python=platform.python_version(), system=platform.platform(),
                          cpu=platform.processor(), sqlite=sqlite3.sqlite_version, rows_per_request=500,
                          results=results), indent=2))


if __name__ == "__main__":
    asyncio.run(main())

