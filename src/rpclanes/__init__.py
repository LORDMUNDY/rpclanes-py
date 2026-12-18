"""rpclanes: a JSON-RPC client that spreads calls across several endpoints
("lanes"), each with its own rate limits, and survives throttling.

Free and shared RPC endpoints throttle per endpoint and often per method.
Sending everything to one URL hits the limit; naive retries make it worse.
rpclanes gives every lane a token bucket per method class, picks the lane
that can serve soonest, backs off on 429 and 5xx (honouring Retry-After),
moves the retry to another lane, and never retries a request the server
rejected as malformed.
"""

from __future__ import annotations

import asyncio
import itertools
import json
import random
import re
import time
import urllib.error
import urllib.request
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from email.utils import parsedate_to_datetime
from typing import Any
from urllib.parse import urlsplit

__all__ = [
    "Client",
    "Lane",
    "LaneStats",
    "Response",
    "RpcError",
    "Stats",
    "TokenBucket",
    "parse_retry_after",
    "urllib_transport",
]

__version__ = "1.0.0"

Clock = Callable[[], float]
"""Returns the current time in seconds."""

Sleep = Callable[[float], Awaitable[None]]
"""Waits for a number of seconds."""


@dataclass(frozen=True)
class Response:
    """What a transport returns: HTTP status, lowercase headers and the raw body."""

    status: int
    headers: Mapping[str, str]
    body: bytes


Transport = Callable[[str, bytes, float], Awaitable[Response]]
"""Posts a JSON body to a URL with a timeout in seconds and returns a Response."""


class RpcError(Exception):
    """A failed call. ``code`` is the JSON-RPC error code, ``status`` the HTTP status."""

    def __init__(
        self,
        message: str,
        *,
        code: int | None = None,
        status: int | None = None,
        lane: str | None = None,
        method: str | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.status = status
        self.lane = lane
        self.method = method


class TokenBucket:
    """Spaces requests evenly at ``rps`` requests per second."""

    def __init__(self, rps: float, now: Clock = time.monotonic) -> None:
        if not rps > 0:
            raise ValueError("rps must be > 0")
        self.gap = 1.0 / rps
        self.next = 0.0
        self.now = now

    def wait(self) -> float:
        """Seconds until a token is available (0 if now)."""
        return max(0.0, self.next - self.now())

    def reserve(self) -> float:
        """Reserve the next token and return how long to wait for it."""
        t = self.now()
        at = max(t, self.next)
        self.next = at + self.gap
        return at - t


@dataclass
class Lane:
    """One endpoint. ``classes`` sets per class rates; ``methods`` restricts what it serves."""

    url: str
    rps: float | None = None
    classes: Mapping[str, float] = field(default_factory=dict)
    methods: Sequence[str] | None = None


@dataclass
class LaneStats:
    ok: int = 0
    throttled: int = 0
    errors: int = 0


@dataclass
class Stats:
    calls: int = 0
    ok: int = 0
    throttled: int = 0
    retried: int = 0
    failed: int = 0
    by_lane: dict[str, LaneStats] = field(default_factory=dict)


@dataclass
class _LaneState:
    lane: Lane
    host: str
    rates: dict[str, float]
    buckets: dict[str, TokenBucket] = field(default_factory=dict)
    cooldown_until: float = 0.0

    def serves(self, method: str) -> bool:
        return self.lane.methods is None or method in self.lane.methods


async def urllib_transport(url: str, body: bytes, timeout: float) -> Response:
    """Default transport: urllib in a worker thread, so the event loop never blocks."""

    def post() -> Response:
        request = urllib.request.Request(url, data=body, method="POST", headers={"content-type": "application/json"})
        try:
            with urllib.request.urlopen(request, timeout=timeout) as reply:
                headers = {k.lower(): v for k, v in reply.headers.items()}
                return Response(reply.status, headers, reply.read())
        except urllib.error.HTTPError as err:
            with err:
                headers = {k.lower(): v for k, v in err.headers.items()}
                return Response(err.code, headers, err.read())

    return await asyncio.to_thread(post)


_THROTTLE_TEXT = re.compile(r"too many|rate limit", re.IGNORECASE)


class Client:
    """Spreads JSON-RPC calls across lanes.

    >>> rpc = Client(["https://rpc-a.example.com", "https://rpc-b.example.com"], rps=4)
    >>> # height = await rpc.call("getHeight")
    """

    def __init__(
        self,
        lanes: Iterable[str | Lane],
        *,
        rps: float = 5,
        class_of: Mapping[str, str] | None = None,
        class_rps: Mapping[str, float] | None = None,
        max_attempts: int = 5,
        base_backoff: float = 0.5,
        max_backoff: float = 30.0,
        timeout: float = 15.0,
        transport: Transport = urllib_transport,
        now: Clock = time.monotonic,
        sleep: Sleep = asyncio.sleep,
    ) -> None:
        configured = [Lane(url=lane) if isinstance(lane, str) else lane for lane in lanes]
        if not configured:
            raise ValueError("lanes must be a non empty list")
        defaults = {"default": rps, **(class_rps or {})}
        self._lanes = []
        for lane in configured:
            rates = {**defaults, **lane.classes}
            if lane.rps:
                rates["default"] = lane.rps
            self._lanes.append(_LaneState(lane, _host_of(lane.url), rates))
        self._class_of = dict(class_of or {})
        self._max_attempts = max_attempts
        self._base_backoff = base_backoff
        self._max_backoff = max_backoff
        self._timeout = timeout
        self._transport = transport
        self._now = now
        self._sleep = sleep
        self._ids = itertools.count(1)
        self.stats = Stats()

    @property
    def lanes(self) -> list[str]:
        """Lane hosts, in configuration order."""
        return [state.host for state in self._lanes]

    def _bucket(self, state: _LaneState, cls: str) -> TokenBucket:
        bucket = state.buckets.get(cls)
        if bucket is None:
            rate = state.rates.get(cls, state.rates["default"])
            bucket = state.buckets[cls] = TokenBucket(rate, self._now)
        return bucket

    def _pick(self, method: str, cls: str, avoid: set[int]) -> _LaneState:
        eligible = [s for s in self._lanes if s.serves(method)]
        if not eligible:
            raise RpcError(f"no lane serves {method}", method=method)
        fresh = [s for s in eligible if id(s) not in avoid]
        pool = fresh or eligible
        return min(pool, key=lambda s: max(self._bucket(s, cls).wait(), s.cooldown_until - self._now()))

    def _backoff(self, attempt: int, retry_after: str | None = None) -> float:
        hinted = parse_retry_after(retry_after, now=time.time)
        if hinted is not None:
            return min(hinted, self._max_backoff)
        exp = min(self._max_backoff, self._base_backoff * 2 ** (attempt - 1))
        return exp / 2 + random.random() * (exp / 2)

    async def call(self, method: str, params: Sequence[Any] | Mapping[str, Any] = ()) -> Any:
        """Call one JSON-RPC method. Returns ``result`` or raises RpcError."""
        cls = self._class_of.get(method, "default")
        tried: set[int] = set()
        last_error: RpcError | None = None
        self.stats.calls += 1

        for attempt in range(1, self._max_attempts + 1):
            state = self._pick(method, cls, tried)
            tried.add(id(state))
            cool = state.cooldown_until - self._now()
            if cool > 0:
                await self._sleep(cool)
            wait = self._bucket(state, cls).reserve()
            if wait > 0:
                await self._sleep(wait)

            lane_stats = self.stats.by_lane.setdefault(state.host, LaneStats())
            payload = {
                "jsonrpc": "2.0",
                "id": next(self._ids),
                "method": method,
                "params": list(params) if not isinstance(params, Mapping) else dict(params),
            }
            try:
                reply = await self._transport(state.lane.url, json.dumps(payload).encode(), self._timeout)
            except (TimeoutError, OSError) as err:
                lane_stats.errors += 1
                last_error = RpcError(f"network error on {state.host}: {err}", lane=state.host, method=method)
                state.cooldown_until = self._now() + self._backoff(attempt)
                self.stats.retried += 1
                continue

            if reply.status == 429 or reply.status >= 500:
                lane_stats.throttled += 1
                self.stats.throttled += 1
                state.cooldown_until = self._now() + self._backoff(attempt, reply.headers.get("retry-after"))
                last_error = RpcError(
                    f"HTTP {reply.status} from {state.host}", status=reply.status, lane=state.host, method=method
                )
                self.stats.retried += 1
                continue
            if not 200 <= reply.status < 300:
                lane_stats.errors += 1
                self.stats.failed += 1
                raise RpcError(
                    f"HTTP {reply.status} from {state.host}", status=reply.status, lane=state.host, method=method
                )

            body = json.loads(reply.body)
            error = body.get("error")
            if error:
                code, message = error.get("code"), str(error.get("message", ""))
                # -32700..-32600 are request errors: retrying elsewhere cannot fix them.
                if isinstance(code, int) and -32700 <= code <= -32600:
                    lane_stats.errors += 1
                    self.stats.failed += 1
                    raise RpcError(message, code=code, lane=state.host, method=method)
                # -32005 and "too many requests" style errors are throttling in disguise.
                if code == -32005 or _THROTTLE_TEXT.search(message):
                    lane_stats.throttled += 1
                    self.stats.throttled += 1
                    state.cooldown_until = self._now() + self._backoff(attempt)
                    last_error = RpcError(message, code=code, lane=state.host, method=method)
                    self.stats.retried += 1
                    continue
                lane_stats.errors += 1
                self.stats.failed += 1
                raise RpcError(message, code=code, lane=state.host, method=method)

            lane_stats.ok += 1
            self.stats.ok += 1
            return body.get("result")

        self.stats.failed += 1
        raise last_error or RpcError(f"{method} failed", method=method)


def parse_retry_after(value: str | None, now: Clock = time.time) -> float | None:
    """Retry-After header value (seconds or HTTP date) in seconds, or None."""
    if value is None or value.strip() == "":
        return None
    try:
        return max(0.0, float(value))
    except ValueError:
        pass
    try:
        at = parsedate_to_datetime(value).timestamp()
    except (TypeError, ValueError):
        return None
    return max(0.0, at - now())


def _host_of(url: str) -> str:
    return urlsplit(url).netloc or url
