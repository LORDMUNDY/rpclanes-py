"""Spread calls across real JSON-RPC endpoints.

usage: python examples/live.py <method> <https-url> [https-url ...]
"""

import asyncio
import sys

from rpclanes import Client, RpcError


async def main(method: str, lanes: list[str]) -> None:
    rpc = Client(lanes, rps=2)
    results = await asyncio.gather(*(rpc.call(method) for _ in range(len(lanes) * 4)), return_exceptions=True)
    for result in results:
        if isinstance(result, RpcError):
            print("error ", f"{result.lane}: {result}")
        else:
            print("ok    ", str(result)[:80])
    print(rpc.stats)


if len(sys.argv) < 3:
    sys.exit("usage: python examples/live.py <method> <https-url> [https-url ...]")
asyncio.run(main(sys.argv[1], sys.argv[2:]))
