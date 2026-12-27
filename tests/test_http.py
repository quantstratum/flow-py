import asyncio
import traceback
from collections.abc import Callable

import httpx
import pytest

from quantstratum_flow import (
    ApiError,
    ApiKey,
    DeadlineExceededError,
    ProtocolError,
    RetryPolicy,
    TransportError,
)
from quantstratum_flow.http import HttpClient

SECRET = "test-key-not-real"
FAST = RetryPolicy(attempts=3, base_s=0, cap_s=0)


def client(
    handler: Callable[[httpx.Request], httpx.Response],
    *,
    deadline_s: float = 5.0,
    max_body_bytes: int = 1_000,
) -> HttpClient:
    return HttpClient(
        "https://flow.test",
        ApiKey(SECRET),
        deadline_s=deadline_s,
        retry=FAST,
        max_body_bytes=max_body_bytes,
        transport=httpx.MockTransport(handler),
    )


def answers(*items: httpx.Response | Exception) -> tuple[Callable[..., httpx.Response], list[str]]:
    queue = list(items)
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.raw_path.decode())
        item = queue.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    return handler, calls


async def test_a_plain_address_does_not_go_through_a_proxy(monkeypatch: pytest.MonkeyPatch) -> None:
    lines: list[bytes] = []

    async def answer(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        lines.append(await reader.readline())
        writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
        await writer.drain()
        writer.close()

    # An address where nobody listens: a client that used it would fail.
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:1")
    monkeypatch.setenv("ALL_PROXY", "http://127.0.0.1:1")
    monkeypatch.delenv("NO_PROXY", raising=False)
    monkeypatch.delenv("no_proxy", raising=False)
    async with await asyncio.start_server(answer, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        async with HttpClient(f"http://127.0.0.1:{port}", ApiKey(SECRET), retry=FAST) as http:
            await http.get("/events")
    assert lines == [b"GET /events HTTP/1.1\r\n"]


async def test_the_key_goes_only_in_the_header() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={})

    async with client(handler) as http:
        await http.get("/events", {"market": "xyz:NVDA"})
    assert seen[0].headers["Authorization"] == f"Bearer {SECRET}"
    assert seen[0].url.raw_path == b"/events?market=xyz%3ANVDA"
    assert SECRET not in str(seen[0].url)


@pytest.mark.parametrize("status", [429, 502, 503, 504])
async def test_a_passing_failure_is_tried_again(status: int) -> None:
    handler, calls = answers(httpx.Response(status), httpx.Response(200, json=[1]))
    async with client(handler) as http:
        assert (await http.get("/v1/x")).body == [1]
    assert len(calls) == 2


@pytest.mark.parametrize("status", [204, 302, 400, 401, 403, 404, 410, 413, 500])
async def test_any_other_status_is_an_error_at_once(status: int) -> None:
    headers = {"Location": "https://elsewhere.test/"}
    handler, calls = answers(httpx.Response(status, headers=headers, content=b"why"))
    async with client(handler) as http:
        with pytest.raises(ApiError) as caught:
            await http.get("/v1/x")
    assert (caught.value.status, caught.value.retryable, len(calls)) == (status, False, 1)
    assert caught.value.code is None


async def test_attempts_are_bounded_and_no_error_shows_the_key() -> None:
    handler, calls = answers(*(httpx.ConnectError("down") for _ in range(3)))
    async with client(handler) as http:
        with pytest.raises(TransportError) as caught:
            await http.get("/v1/x")
    assert len(calls) == 3
    assert SECRET not in "".join(traceback.format_exception(caught.value))
    assert SECRET not in repr(ApiKey(SECRET))


@pytest.mark.parametrize("wait", ["3600", "Fri, 31 Dec 2100 00:00:00 GMT"])
async def test_a_wait_past_the_deadline_gives_the_reason_at_once(wait: str) -> None:
    handler, calls = answers(httpx.Response(429, headers={"Retry-After": wait}))
    async with client(handler) as http:
        with pytest.raises(ApiError) as caught:
            await http.get("/v1/x")
    assert len(calls) == 1
    assert caught.value.retry_after_ms is not None
    assert caught.value.retry_after_ms >= 3_600_000


async def test_retry_after_is_respected() -> None:
    handler, _ = answers(
        httpx.Response(503, headers={"Retry-After": "1"}), httpx.Response(200, json=1)
    )
    loop = asyncio.get_running_loop()
    start = loop.time()
    async with client(handler) as http:
        await http.get("/v1/x")
    assert loop.time() - start >= 0.99


async def test_the_deadline_and_a_cancellation_stop_a_read() -> None:
    started = asyncio.Event()

    async def hang(request: httpx.Request) -> httpx.Response:
        started.set()
        await asyncio.sleep(60)
        return httpx.Response(200)

    transport = httpx.MockTransport(hang)
    async with HttpClient(
        "https://flow.test", ApiKey(SECRET), deadline_s=0.05, transport=transport
    ) as http:
        with pytest.raises(DeadlineExceededError):
            await http.get("/v1/x")
    started.clear()
    async with HttpClient("https://flow.test", ApiKey(SECRET), transport=transport) as http:
        task = asyncio.create_task(http.get("/v1/x"))
        await started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


async def test_a_broken_answer_is_tried_again_and_a_large_one_is_not() -> None:
    for content, attempts in ((b"<html>", 3), (b" " * 1_001, 1)):
        handler, calls = answers(*(httpx.Response(200, content=content) for _ in range(attempts)))
        async with client(handler) as http:
            with pytest.raises(ProtocolError):
                await http.get("/v1/x")
        assert len(calls) == attempts


async def test_the_delay_of_the_body_wins_over_the_header() -> None:
    body = {
        "request_id": "r",
        "error": {
            "code": "rate_limited",
            "message": "m",
            "retryable": True,
            "retry_after_ms": 1,
            "details": {},
        },
    }
    handler, calls = answers(
        httpx.Response(429, headers={"Retry-After": "3600"}, json=body), httpx.Response(200, json=1)
    )
    async with client(handler) as http:
        await http.get("/v1/x")
    assert len(calls) == 2


async def test_the_body_decides_that_an_error_is_final() -> None:
    body = {
        "request_id": "r",
        "error": {
            "code": "quota_exceeded",
            "message": "m",
            "retryable": False,
            "retry_after_ms": None,
            "details": {"reset_ms": 5},
        },
    }
    handler, calls = answers(httpx.Response(429, json=body))
    async with client(handler) as http:
        with pytest.raises(ApiError) as caught:
            await http.get("/v1/x")
    assert len(calls) == 1
    assert caught.value.details == {"reset_ms": 5}


@pytest.mark.parametrize(
    "url", ["http://flow.test", "ftp://flow.test", "https://a:b@flow.test", "https://flow.test?k=1"]
)
def test_an_unsafe_base_address_is_refused(url: str) -> None:
    with pytest.raises(ValueError, match="base address"):
        HttpClient(url, ApiKey(SECRET))


@pytest.mark.parametrize(
    "path", ["v1/x", "//elsewhere.test/x", "https://elsewhere.test", "/v1/x?a=b"]
)
async def test_a_path_cannot_leave_the_base_address(path: str) -> None:
    handler, calls = answers()
    async with client(handler) as http:
        with pytest.raises(ValueError, match="path"):
            await http.get(path)
    assert calls == []


def test_a_broken_key_is_refused_without_showing_it() -> None:
    with pytest.raises(ValueError, match="visible ASCII") as caught:
        ApiKey("secret\r\nX: y")
    assert "secret" not in str(caught.value)
