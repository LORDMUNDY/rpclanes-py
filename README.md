```text
rpclanes for python

json-rpc client that spreads calls across several endpoints,
each with its own rate limits, and survives throttling.
asyncio, standard library only. python 3.11+.

python port of LORDMUNDY/rpclanes (node), same behaviour.

> the problem
  free and shared rpc endpoints throttle per endpoint and
  often per method. one url hits the limit; naive retries make
  it worse; some endpoints return incomplete data for certain
  methods.

> what it does
  - lanes: any number of endpoints, picked by who can serve
    soonest
  - token bucket per lane and per method class (heavy vs cheap
    calls)
  - 429, 5xx and "too many requests" errors: cool the lane,
    honour retry-after, retry on another lane
  - malformed request errors fail fast, never retried
  - lanes can be limited to the methods they answer correctly
  - pluggable transport; the default runs urllib in a thread
    so the event loop never blocks

> install
  pip install git+https://github.com/LORDMUNDY/rpclanes-py

> test
  python -m unittest discover -s tests    16 tests
  coverage                                100% of lines,
                                          100% of branches
  mypy --strict, ruff                     clean
  ci                                      python 3.11 to 3.14
```

```text
> usage
```

```python
import asyncio
from rpclanes import Client, Lane

async def main() -> None:
    rpc = Client(
        [
            "https://rpc-a.example.com",
            Lane("https://rpc-b.example.com", methods=["getTransaction"]),
        ],
        rps=4,                                 # default class, per lane
        class_of={"getTransaction": "heavy"},  # method -> class
        class_rps={"heavy": 1},                # 1 heavy call per second per lane
    )
    height = await rpc.call("getHeight")
    tx = await rpc.call("getTransaction", [tx_id])
    print(rpc.stats)

asyncio.run(main())
```

```text
> options
  lanes             urls, or Lane(url, rps, classes, methods)
  rps               5         default rate per lane
  class_of          {}        method to class map
  class_rps         {}        class to rate map
  max_attempts      5         attempts before giving up
  base_backoff      0.5       seconds, without retry-after
  max_backoff       30.0      seconds; backoff ceiling
  timeout           15.0      seconds per request
  transport         urllib    async (url, body, timeout)
                              returning a Response
  now, sleep                  injectable clock for tests

> result
  await call(method, params) returns result, or raises
  RpcError(code, status, lane, method)

> examples
  python examples/simulated.py    offline, one lane throttles
  python examples/live.py <method> <urls>
                                  real endpoints

  20 calls in 1201 ms
  served by {'busy.example.com': 7, 'quiet.example.com': 13}

> design notes
  - throughput is the sum of the lanes. calls go to the lane
    whose bucket frees up first, so two endpoints at 4 rps act
    like one at 8.
  - throttling is not failure. a 429 cools only that lane for
    the retry-after window; the request moves on at once.
  - some errors must not be retried. a malformed request fails
    the same way everywhere; retrying it only burns quota.
  - no dependencies. the transport is one async function, so
    httpx or aiohttp can be plugged in without changing the
    client.

> privacy
  no telemetry. network calls go only to the lanes you pass.

mit license
```

<p><a href="https://github.com/LORDMUNDY/rpclanes-py/actions/workflows/ci.yml"><img src="https://github.com/LORDMUNDY/rpclanes-py/actions/workflows/ci.yml/badge.svg" alt="ci"></a> <a href="https://github.com/LORDMUNDY/rpclanes-py/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-mit-00e5ff?style=flat-square&labelColor=1c1c1c&color=00e5ff" alt="license: mit"></a> <a href="https://www.python.org"><img src="https://img.shields.io/badge/python-3.11%20%E2%80%93%203.14-00e5ff?style=flat-square&labelColor=1c1c1c&color=00e5ff&logo=python&logoColor=00e5ff" alt="python: 3.11 to 3.14"></a> <a href="https://github.com/LORDMUNDY/rpclanes-py/blob/main/pyproject.toml"><img src="https://img.shields.io/badge/dependencies-0-00e5ff?style=flat-square&labelColor=1c1c1c&color=00e5ff" alt="dependencies: 0"></a> <a href="https://github.com/LORDMUNDY/rpclanes-py/tree/main/tests"><img src="https://img.shields.io/badge/tests-16%20passing-00e5ff?style=flat-square&labelColor=1c1c1c&color=00e5ff" alt="tests: 16 passing"></a> <a href="https://github.com/LORDMUNDY/rpclanes-py/actions/workflows/ci.yml"><img src="https://img.shields.io/badge/coverage-100%25-00e5ff?style=flat-square&labelColor=1c1c1c&color=00e5ff" alt="coverage: 100%"></a> <a href="https://mypy-lang.org"><img src="https://img.shields.io/badge/mypy-strict-00e5ff?style=flat-square&labelColor=1c1c1c&color=00e5ff" alt="mypy: strict"></a> <a href="https://github.com/astral-sh/ruff"><img src="https://img.shields.io/badge/lint-ruff-00e5ff?style=flat-square&labelColor=1c1c1c&color=00e5ff" alt="lint: ruff"></a> <a href="https://github.com/LORDMUNDY/rpclanes-py/actions/workflows/codeql.yml"><img src="https://github.com/LORDMUNDY/rpclanes-py/actions/workflows/codeql.yml/badge.svg" alt="codeql"></a> <a href="https://github.com/LORDMUNDY/rpclanes-py/releases/latest"><img src="https://img.shields.io/badge/release-v1.0.0-00e5ff?style=flat-square&labelColor=1c1c1c&color=00e5ff" alt="release: v1.0.0"></a></p>

<p><a href="https://github.com/LORDMUNDY"><img src="https://avatars.githubusercontent.com/u/370743645?v=4&s=40" width="20" height="20" alt="LORDMUNDY"></a><a href="https://github.com/LORDMUNDY"><img src="https://img.shields.io/badge/built%20by-LORDMUNDY-00e5ff?style=flat-square&labelColor=1c1c1c&color=00e5ff" height="20" alt="built by LORDMUNDY"></a></p>
