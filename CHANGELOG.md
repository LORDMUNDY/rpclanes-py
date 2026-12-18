```text
changelog

all notable changes to this project are documented here.

[1.0.0] 2026-12-18
  added
  - Client: calls spread across lanes, token buckets per method
    class, same behaviour as the node version
  - throttle handling: 429, 5xx and rate limit errors cool the
    lane, honour retry-after and retry on another lane
  - request errors (-32700 to -32600) fail fast, never retried
  - pluggable async transport; urllib default in a worker thread
  - full type hints (py.typed), mypy --strict clean
```
