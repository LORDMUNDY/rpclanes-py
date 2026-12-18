from __future__ import annotations

import asyncio
import json
import unittest
from collections.abc import Mapping
from typing import Any
from unittest import mock

from rpclanes import Client, Lane, Response, RpcError, TokenBucket, parse_retry_after, urllib_transport


class FakeTime:
    def __init__(self) -> None:
        self.t = 0.0
        self.slept: list[float] = []

    def now(self) -> float:
        return self.t

    async def sleep(self, seconds: float) -> None:
        self.slept.append(round(seconds, 6))
        self.t += seconds


class Scripted:
    """A transport where each lane URL has a queue of replies."""

    def __init__(self, plan: Mapping[str, list[Any]]) -> None:
        self.plan = {url: list(replies) for url, replies in plan.items()}
        self.calls: list[tuple[str, str]] = []

    async def __call__(self, url: str, body: bytes, timeout: float) -> Response:
        request = json.loads(body)
        self.calls.append((url, request["method"]))
        queue = self.plan.get(url)
        if not queue:
            raise AssertionError(f"no scripted reply for {url}")
        reply = queue.pop(0)
        if isinstance(reply, BaseException):
            raise reply
        status = reply.get("status", 200)
        payload = {"jsonrpc": "2.0", "id": request["id"], **reply.get("json", {})}
        return Response(status, reply.get("headers", {}), json.dumps(payload).encode())


def client(
    plan: Mapping[str, list[Any]], lanes: list[str | Lane] | None = None, **options: Any
) -> tuple[Client, Scripted, FakeTime]:
    clock = FakeTime()
    transport = Scripted(plan)
    configured = lanes if lanes is not None else list(plan)
    rpc = Client(configured, transport=transport, now=clock.now, sleep=clock.sleep, **options)
    return rpc, transport, clock


class TokenBucketTest(unittest.TestCase):
    def test_spaces_requests_at_the_configured_rate(self) -> None:
        t = 0.0
        bucket = TokenBucket(4, now=lambda: t)
        self.assertEqual([bucket.reserve(), bucket.reserve(), bucket.reserve()], [0.0, 0.25, 0.5])
        self.assertEqual(bucket.wait(), 0.75)
        t = 1.0
        self.assertEqual(bucket.reserve(), 0.0)

    def test_rejects_a_non_positive_rate(self) -> None:
        with self.assertRaises(ValueError):
            TokenBucket(0)


class ClientTest(unittest.IsolatedAsyncioTestCase):
    async def test_returns_the_result_from_a_healthy_lane(self) -> None:
        rpc, _, _ = client({"https://a": [{"json": {"result": 42}}]})
        self.assertEqual(await rpc.call("getHeight"), 42)
        self.assertEqual(rpc.stats.ok, 1)
        self.assertEqual(rpc.lanes, ["a"])

    async def test_429_moves_the_retry_to_another_lane_and_honours_retry_after(self) -> None:
        rpc, transport, clock = client(
            {
                "https://a": [{"status": 429, "headers": {"retry-after": "1"}}],
                "https://b": [{"json": {"result": "ok"}}],
            }
        )
        self.assertEqual(await rpc.call("getHeight"), "ok")
        self.assertEqual([url for url, _ in transport.calls], ["https://a", "https://b"])
        self.assertEqual(rpc.stats.by_lane["a"].throttled, 1)
        # lane a now cools for the Retry-After window
        rpc2_wait = rpc._lanes[0].cooldown_until - clock.now()
        self.assertAlmostEqual(rpc2_wait, 1.0)

    async def test_request_errors_are_never_retried(self) -> None:
        rpc, transport, _ = client(
            {
                "https://a": [{"json": {"error": {"code": -32602, "message": "invalid params"}}}],
                "https://b": [{"json": {"result": 1}}],
            }
        )
        with self.assertRaises(RpcError) as caught:
            await rpc.call("getBlock", ["x"])
        self.assertEqual(caught.exception.code, -32602)
        self.assertEqual(len(transport.calls), 1)

    async def test_rate_limit_errors_inside_a_200_are_throttling(self) -> None:
        rpc, transport, _ = client(
            {
                "https://a": [{"json": {"error": {"code": -32000, "message": "Too many requests"}}}],
                "https://b": [{"json": {"result": 7}}],
            }
        )
        self.assertEqual(await rpc.call("getHeight"), 7)
        self.assertEqual(rpc.stats.throttled, 1)
        self.assertEqual(len(transport.calls), 2)

    async def test_gives_up_after_max_attempts_with_the_last_error(self) -> None:
        rpc, transport, _ = client({"https://a": [{"status": 503}] * 3}, max_attempts=3)
        with self.assertRaises(RpcError) as caught:
            await rpc.call("getHeight")
        self.assertEqual(caught.exception.status, 503)
        self.assertEqual(len(transport.calls), 3)
        self.assertEqual(rpc.stats.failed, 1)

    async def test_network_errors_cool_the_lane_and_retry(self) -> None:
        rpc, _, _ = client(
            {
                "https://a": [ConnectionResetError("reset")],
                "https://b": [{"json": {"result": "fine"}}],
            }
        )
        self.assertEqual(await rpc.call("getHeight"), "fine")
        self.assertEqual(rpc.stats.by_lane["a"].errors, 1)
        self.assertEqual(rpc.stats.retried, 1)

    async def test_heavy_methods_wait_on_their_own_bucket(self) -> None:
        rpc, _, clock = client(
            {"https://a": [{"json": {"result": i}} for i in range(4)]},
            rps=10,
            class_of={"getTransaction": "heavy"},
            class_rps={"heavy": 1},
        )
        await rpc.call("getTransaction")
        await rpc.call("getTransaction")
        await rpc.call("getHeight")
        await rpc.call("getHeight")
        self.assertEqual(clock.slept, [1.0, 0.1])

    async def test_lanes_can_be_restricted_to_certain_methods(self) -> None:
        b = Lane("https://b", methods=["getTransaction"], rps=2, classes={"heavy": 1})
        lanes: list[str | Lane] = ["https://a", b]
        rpc, transport, _ = client(
            {"https://a": [{"json": {"result": 1}}], "https://b": [{"json": {"result": 2}}]},
            lanes=lanes,
        )
        rpc._lanes[0].lane.methods = ["getHeight"]
        self.assertEqual(await rpc.call("getTransaction", {"id": "x"}), 2)
        self.assertEqual(await rpc.call("getHeight"), 1)
        with self.assertRaises(RpcError):
            await rpc.call("getBlock")
        self.assertEqual(transport.calls, [("https://b", "getTransaction"), ("https://a", "getHeight")])

    async def test_a_4xx_other_than_429_fails_fast(self) -> None:
        rpc, transport, _ = client({"https://a": [{"status": 403}], "https://b": [{"json": {"result": 1}}]})
        with self.assertRaises(RpcError) as caught:
            await rpc.call("getHeight")
        self.assertEqual((caught.exception.status, caught.exception.lane), (403, "a"))
        self.assertEqual(len(transport.calls), 1)

    async def test_an_application_error_is_returned_not_retried(self) -> None:
        rpc, transport, _ = client(
            {
                "https://a": [{"json": {"error": {"code": -32000, "message": "block not available"}}}],
                "https://b": [{"json": {"result": 1}}],
            }
        )
        with self.assertRaisesRegex(RpcError, "block not available"):
            await rpc.call("getBlock", [1])
        self.assertEqual(len(transport.calls), 1)

    async def test_backoff_without_retry_after_grows_and_is_capped(self) -> None:
        rpc, _, _ = client({"https://a": []}, base_backoff=1, max_backoff=4)
        with mock.patch("rpclanes.random.random", return_value=1.0):
            self.assertEqual([rpc._backoff(n) for n in (1, 2, 3, 4)], [1.0, 2.0, 4.0, 4.0])
        self.assertEqual(rpc._backoff(1, "60"), 4.0)

    def test_rejects_an_empty_lane_list(self) -> None:
        with self.assertRaises(ValueError):
            Client([])


class RetryAfterTest(unittest.TestCase):
    def test_handles_seconds_dates_and_junk(self) -> None:
        self.assertEqual(parse_retry_after("2"), 2.0)
        self.assertEqual(parse_retry_after("-5"), 0.0)
        self.assertIsNone(parse_retry_after(None))
        self.assertIsNone(parse_retry_after(" "))
        self.assertIsNone(parse_retry_after("soon"))
        when = parse_retry_after("Wed, 21 Oct 2015 07:28:10 GMT", now=lambda: 1445412480.0)
        self.assertEqual(when, 10.0)


class UrllibTransportTest(unittest.IsolatedAsyncioTestCase):
    async def test_posts_json_and_returns_status_headers_and_body(self) -> None:
        import threading
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                body = self.rfile.read(int(self.headers["content-length"]))
                status = 429 if json.loads(body)["method"] == "busy" else 200
                self.send_response(status)
                self.send_header("Retry-After", "3")
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args: object) -> None:
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        url = f"http://127.0.0.1:{server.server_address[1]}"
        try:
            ok = await urllib_transport(url, b'{"method":"ping"}', 5)
            busy = await urllib_transport(url, b'{"method":"busy"}', 5)
        finally:
            await asyncio.to_thread(server.shutdown)
            server.server_close()
        self.assertEqual((ok.status, ok.body), (200, b'{"method":"ping"}'))
        self.assertEqual((busy.status, busy.headers["retry-after"]), (429, "3"))


if __name__ == "__main__":
    unittest.main()
