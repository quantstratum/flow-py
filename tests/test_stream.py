"""The stream through the public client, against a WebSocket server on this machine."""

import asyncio
import json
import threading
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from http import HTTPStatus
from pathlib import Path
from typing import Any

import pytest
from websockets.asyncio.server import ServerConnection, serve
from websockets.datastructures import Headers
from websockets.http11 import Request, Response
from websockets.sync.server import ServerConnection as SyncConnection
from websockets.sync.server import serve as serve_in_a_thread

from quantstratum_flow import (
    ApiError,
    BookSnapshot,
    BookUpdate,
    Disconnected,
    FlowClient,
    ProtocolError,
    Refused,
    Resumed,
    RetryPolicy,
    Stream,
    StreamClosedError,
    StreamGap,
    TradesSnapshot,
    TradesUpdate,
    TransportError,
)

SECRET = "test-key-not-real"
CASES = sorted((Path(__file__).parent / "fixtures").glob("stream-*.json"))
FAST = RetryPolicy(attempts=2, base_s=0, cap_s=0)
TRADE = {
    "event_ms": 1,
    "received_ms": 2,
    "trade_id": 3,
    "side": "buy",
    "price": "2999.10",
    "size": "0.0001",
}
type Script = Callable[[ServerConnection], Awaitable[None]]


@asynccontextmanager
async def served(
    *scripts: Script, answers: tuple[Response | None, ...] = (), retry: RetryPolicy = FAST
) -> AsyncIterator[Any]:
    """A client of a server that plays one script for each connection and then waits."""
    left, refusals, requests = list(scripts), list(answers), list[Request]()

    async def handler(socket: ServerConnection) -> None:
        await left.pop(0)(socket)
        await socket.wait_closed()

    def refuse(_: ServerConnection, request: Request) -> Response | None:
        requests.append(request)
        return refusals.pop(0) if refusals else None

    async with (
        serve(handler, "127.0.0.1", 0, process_request=refuse, close_timeout=0.1) as server,
        asyncio.timeout(10),
    ):
        port = next(iter(server.sockets)).getsockname()[1]
        url = f"http://127.0.0.1:{port}/api/v1"
        async with FlowClient(SECRET, base_url=url, retry=retry) as c:
            yield c, requests


def refusal(status: int, *, retryable: bool) -> Response:
    error = {
        "code": "a_code",
        "message": "No.",
        "retryable": retryable,
        "retry_after_ms": None,
        "details": {},
    }
    body = json.dumps({"request_id": "r1", "error": error}).encode()
    headers = Headers({"Content-Length": str(len(body)), "Connection": "close"})
    return Response(status, HTTPStatus(status).phrase, headers, body)


def frame(kind: str, sequence: int, *, stream: str = "trades:ETH", **more: object) -> str:
    data = {"trades": [TRADE]} if stream.startswith("trades") else {"book": None}
    common = {"type": kind, "stream": stream, "epoch": "e1", "sequence": sequence}
    return json.dumps(common | {"generated_ms": 5, "data": data} | more)


def failure(number: str | None, code: str, *, retryable: bool, wait: int | None = None) -> str:
    error = {
        "code": code,
        "message": "No.",
        "retryable": retryable,
        "retry_after_ms": wait,
        "details": {},
    }
    return json.dumps({"type": "error", "id": number, "stream": None, "error": error})


async def asked(socket: ServerConnection) -> dict[str, Any]:
    message: dict[str, Any] = json.loads(await socket.recv())
    return message


async def quiet(stream: Stream) -> None:
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.05):
            await anext(stream)


KINDS = {
    "replace": TradesSnapshot,
    "apply": TradesUpdate,
    "mark_gap": StreamGap,
    "fail_request": Refused,
    "reconnect_and_resume": Disconnected,
}
SILENT = {"none", "ignore", "resume", "wait_snapshot", "stop"}


@pytest.mark.parametrize("path", CASES, ids=lambda path: path.stem)
async def test_every_stream_example(path: Path) -> None:
    # The client counts its own requests from 1.
    text = path.read_text().replace('\\"id\\":\\"21\\"', '\\"id\\":\\"1\\"')
    frames = json.loads(text)["frames"]
    again = asyncio.get_running_loop().create_future()

    async def play(socket: ServerConnection) -> None:
        for item in frames:
            if item.get("from") == "client":
                assert await asked(socket) == json.loads(item["text"])
            elif "close" in item:
                await socket.close(item["close"])
            else:
                await socket.send(item["text"])

    async def second(socket: ServerConnection) -> None:
        again.set_result(await asked(socket))

    first = json.loads(frames[0]["text"])
    async with (
        served(play, second) as (flow, _),
        flow.stream([(first["channel"], first["market"])]) as stream,
    ):
        for item in frames:
            action = item.get("action")
            assert action is None or action in KINDS or action in SILENT
            if action not in KINDS:
                continue
            message = await anext(stream)
            assert type(message) is KINDS[action]
            if isinstance(message, TradesSnapshot | TradesUpdate):
                assert message.sequence == item["applied"]
                assert str(message.trades[0].price) == "2999.10"
        match frames[-1]["action"]:
            case "stop":
                with pytest.raises(StreamClosedError) as caught:
                    await anext(stream)
                assert caught.value.code == frames[-1]["close"]
            case "fail_request":
                with pytest.raises(StopAsyncIteration):
                    await anext(stream)
            case "reconnect_and_resume":
                await quiet(stream)
                assert await again == {
                    "op": "resume",
                    "id": "1",
                    "stream": "trades:ETH",
                    "epoch": "epoch-example-1",
                    "after": frames[-1].get("applied", 40),
                }
            case _:
                await quiet(stream)


async def test_a_refused_key_ends_the_stream_and_is_not_shown() -> None:
    async with (
        served(answers=(refusal(401, retryable=False),)) as (flow, requests),
        flow.stream([("trades", "ETH")]) as stream,
    ):
        with pytest.raises(ApiError) as caught:
            await anext(stream)
        assert (caught.value.status, caught.value.code) == (401, "a_code")
        assert SECRET not in repr(caught.value) + str(caught.value.__context__)
        with pytest.raises(StopAsyncIteration):
            await anext(stream)
    assert [r.path for r in requests] == ["/api/v1/stream"]
    assert requests[0].headers["Authorization"] == f"Bearer {SECRET}"


async def test_the_first_opening_has_bounded_attempts() -> None:
    busy = refusal(503, retryable=True)
    async with (
        served(answers=(busy, busy, busy)) as (flow, requests),
        flow.stream([("trades", "ETH")]) as stream,
    ):
        with pytest.raises(ApiError):
            await anext(stream)
    assert len(requests) == 2


async def test_a_redirect_is_not_followed() -> None:
    answer = refusal(302, retryable=False)
    answer.headers["Location"] = "/elsewhere"
    async with (
        served(answers=(answer,)) as (flow, requests),
        flow.stream([("trades", "ETH")]) as stream,
    ):
        with pytest.raises(ApiError) as caught:
            await anext(stream)
        assert caught.value.status == 302
    assert len(requests) == 1


async def test_after_a_loss_trades_resume_and_a_book_subscribes() -> None:
    seen: list[dict[str, Any]] = []

    async def first(socket: ServerConnection) -> None:
        seen.extend([await asked(socket), await asked(socket)])
        await socket.send(frame("snapshot", 7))
        await socket.send(frame("snapshot", 0, stream="book:ETH"))
        await socket.send(frame("update", 1, stream="book:ETH"))
        await socket.close(1012)

    async def second(socket: ServerConnection) -> None:
        seen.extend([await asked(socket), await asked(socket)])
        await socket.send(json.dumps({"type": "resumed", "id": "1"} | EPOCH))
        await socket.send(frame("update", 8))
        await socket.send(frame("snapshot", 0, stream="book:ETH", epoch="e2"))

    async with (
        # The first try after the loss fails, and the client goes on.
        served(first, second, answers=(None, refusal(503, retryable=True))) as (flow, _),
        flow.stream([("trades", "ETH"), ("book", "ETH")]) as stream,
    ):
        kinds = [type(await anext(stream)) for _ in range(8)]
    assert kinds == [
        TradesSnapshot,
        BookSnapshot,
        BookUpdate,
        Disconnected,
        Disconnected,
        Resumed,
        TradesUpdate,
        BookSnapshot,
    ]
    assert [m["op"] for m in seen] == ["subscribe", "subscribe", "resume", "subscribe"]


EPOCH = {"stream": "trades:ETH", "epoch": "e1", "after": 7}


async def test_silence_is_a_loss_but_the_pause_of_the_caller_is_not() -> None:
    async def talk(socket: ServerConnection) -> None:
        await socket.send(frame("snapshot", 7))

    async def nothing(_: ServerConnection) -> None:
        pass

    async with served(talk, nothing) as (flow, _), flow.stream([("trades", "ETH")]) as stream:
        stream._silence_s = 0.2
        await anext(stream)
        await asyncio.sleep(0.3)
        # A caller with a short timeout of its own does not hide the silence.
        await quiet(stream)
        lost = None
        for _ in range(9):
            try:
                async with asyncio.timeout(0.05):
                    lost = await anext(stream)
                    break
            except TimeoutError:
                continue
        assert isinstance(lost, Disconnected)
        assert isinstance(lost.error, TransportError)


async def test_a_stopped_process_reads_what_arrived_meanwhile() -> None:
    def play(socket: SyncConnection) -> None:
        socket.recv()
        socket.send(frame("snapshot", 7))
        time.sleep(0.3)
        socket.send(frame("update", 8))
        for _ in socket:
            pass

    with serve_in_a_thread(play, "127.0.0.1", 0) as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            url = f"http://127.0.0.1:{server.socket.getsockname()[1]}/api/v1"
            async with (
                asyncio.timeout(10),
                FlowClient(SECRET, base_url=url, retry=FAST) as flow,
                flow.stream([("trades", "ETH")]) as stream,
            ):
                stream._silence_s = 0.2
                assert isinstance(await anext(stream), TradesSnapshot)
                # It stops the loop of the client while the server goes on.
                asyncio.get_running_loop().call_later(0.05, time.sleep, 0.5)
                assert isinstance(await anext(stream), TradesUpdate)
        finally:
            server.shutdown()
            thread.join()


@pytest.mark.parametrize(("wait", "expected"), [(1500, 1500), (None, 60_000)])
async def test_too_many_waits_what_the_service_says(wait: int | None, expected: int) -> None:
    async def busy(socket: ServerConnection) -> None:
        await socket.send(failure(None, "rate_limited", retryable=True, wait=wait))
        await socket.close(4429)

    async with served(busy) as (flow, _), flow.stream([("trades", "ETH")]) as stream:
        message = await anext(stream)
        assert isinstance(message, Disconnected)
        assert message.retry_in_ms == expected
        # Closing does not wait for it.
        await quiet(stream)


async def test_the_waits_grow_until_a_connection_lasts() -> None:
    async def short(socket: ServerConnection) -> None:
        await asked(socket)
        await socket.send(frame("snapshot", 7))
        await socket.close(1001)

    async def long(socket: ServerConnection) -> None:
        await socket.send(frame("snapshot", 7))
        await asyncio.sleep(0.5)
        await socket.close(1001)

    retry = RetryPolicy(base_s=0.01, cap_s=0.4)
    waits: list[int] = []
    async with (
        served(*[short] * 8, long, retry=retry) as (flow, _),
        flow.stream([("trades", "ETH")]) as stream,
    ):
        while len(waits) < 9:
            message = await anext(stream)
            if isinstance(message, Disconnected):
                waits.append(message.retry_in_ms)
    # They are random: three small ones in a row by chance happen once in 60,000 runs.
    assert max(waits[5:8]) > 20
    assert waits[8] <= 20


async def test_a_loss_does_not_shorten_the_wait_of_a_subscription() -> None:
    times: list[float] = []

    async def first(socket: ServerConnection) -> None:
        await asked(socket)
        times.append(asyncio.get_running_loop().time())
        await socket.send(failure("1", "unavailable", retryable=True, wait=300))
        await socket.close(1001)

    async def second(socket: ServerConnection) -> None:
        assert (await asked(socket))["op"] == "subscribe"
        times.append(asyncio.get_running_loop().time())
        await socket.send(frame("snapshot", 0))

    async with (
        served(first, second) as (flow, _),
        flow.stream([("trades", "ETH")]) as stream,
    ):
        assert isinstance(await anext(stream), Disconnected)
        assert isinstance(await anext(stream), TradesSnapshot)
    assert times[1] - times[0] >= 0.29


async def test_a_subscription_that_can_be_tried_again_is_and_a_refused_one_is_not() -> None:
    async def play(socket: ServerConnection) -> None:
        await asked(socket)
        await asked(socket)
        await socket.send(failure("1", "unavailable", retryable=True, wait=30))
        await socket.send(failure("2", "unknown_market", retryable=False))
        again = await asked(socket)
        assert (again["id"], again["op"], again["market"]) == ("3", "subscribe", "ETH")
        await socket.send(frame("snapshot", 0))

    async with (
        served(play) as (flow, _),
        flow.stream([("trades", "ETH"), ("book", "eth")]) as stream,
    ):
        refused = await anext(stream)
        assert isinstance(refused, Refused)
        assert (refused.market, refused.error.code) == ("eth", "unknown_market")
        assert isinstance(await anext(stream), TradesSnapshot)


@pytest.mark.parametrize(
    "text", [frame("snapshot", 1, data={}), '{"no": "type"}', frame("snapshot", -1)]
)
async def test_a_message_against_the_contract_ends_the_stream(text: str) -> None:
    async def play(socket: ServerConnection) -> None:
        await socket.send(text)

    async with served(play) as (flow, _), flow.stream([("trades", "ETH")]) as stream:
        with pytest.raises(ProtocolError):
            await anext(stream)


async def test_wrong_subscriptions_are_refused_at_once() -> None:
    async with FlowClient(SECRET) as flow:
        for wrong in ([], [("trades", "")], [("events", "ETH")], [("book", "ETH")] * 2):
            with pytest.raises(ValueError, match=r"."):
                flow.stream(wrong)  # type: ignore[arg-type]
