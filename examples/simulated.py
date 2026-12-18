"""Offline demo: two fake endpoints, one throttles every third call with 429.

usage: python examples/simulated.py
"""

import asyncio
import itertools
import json
import time
from collections import Counter

from rpclanes import Client, Response

counter = itertools.count(1)


async def fake_transport(url: str, body: bytes, timeout: float) -> Response:
    n = next(counter)
    request = json.loads(body)
    if "busy" in url and n % 3 == 0:
        return Response(429, {"retry-after": "0.2"}, b"slow down")
    host = url.split("//")[1]
    return Response(200, {}, json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": host}).encode())


async def main() -> None:
    rpc = Client(["https://busy.example.com", "https://quiet.example.com"], rps=10, transport=fake_transport)
    start = time.perf_counter()
    results = await asyncio.gather(*(rpc.call("getHeight") for _ in range(20)))
    print(f"20 calls in {(time.perf_counter() - start) * 1000:.0f} ms")
    print("served by", dict(Counter(results)))
    print("stats    ", rpc.stats)


asyncio.run(main())
