"""The live stream: order, missing messages and new connections."""

import asyncio
import json
from collections import deque
from collections.abc import Iterable
from contextlib import suppress
from dataclasses import dataclass
from types import TracebackType
from typing import Literal, Self

from websockets.asyncio.client import ClientConnection
from websockets.exceptions import ConnectionClosed

from ._decode import Fields, decode_json
from .errors import (
    ApiError,
    FlowError,
    ProtocolError,
    StreamClosedError,
    StreamError,
    TransportError,
)
from .http import HttpClient
from .models import Book, Trade

type Channel = Literal["trades", "book"]

# The server sends a heartbeat every 15 seconds.
_SILENCE_S = 45.0
# To read what already arrived, when the whole process was stopped for longer than that.
_LAST_LOOK_S = 0.1
# Of a close 4429 without an error before it.
_TOO_MANY_WAIT_S = 60.0
_FINAL_CLOSES = frozenset({4400, 4401})
_TOO_MANY = 4429
_TOO_BIG = 1009


@dataclass(frozen=True, slots=True)
class TradesSnapshot:
    """The last prints, or none. It replaces all that came before."""

    market: str
    epoch: str
    sequence: int
    generated_ms: int
    trades: tuple[Trade, ...]


@dataclass(frozen=True, slots=True)
class TradesUpdate:
    """New prints."""

    market: str
    epoch: str
    sequence: int
    generated_ms: int
    trades: tuple[Trade, ...]


@dataclass(frozen=True, slots=True)
class BookSnapshot:
    """The present book, or None when there is none. It replaces all that came before."""

    market: str
    epoch: str
    sequence: int
    generated_ms: int
    book: Book | None


@dataclass(frozen=True, slots=True)
class BookUpdate:
    """The whole book after a change. Some in between can be left out."""

    market: str
    epoch: str
    sequence: int
    generated_ms: int
    book: Book | None


@dataclass(frozen=True, slots=True)
class StreamGap:
    """Flow lost the venue. While it lasts `to_ms` is None; one with the same `from_ms` ends it."""

    channel: Channel
    market: str
    from_ms: int
    to_ms: int | None
    reason: str


@dataclass(frozen=True, slots=True)
class Disconnected:
    """The connection is lost and the client opens another one.

    What the caller has can be old until each stream gives Resumed or a snapshot.
    """

    error: FlowError
    retry_in_ms: int


@dataclass(frozen=True, slots=True)
class Resumed:
    """After a Disconnected, this stream goes on without a loss."""

    channel: Channel
    market: str


@dataclass(frozen=True, slots=True)
class Refused:
    """The service does not give this stream. The other ones go on."""

    channel: Channel
    market: str
    error: StreamError


type StreamMessage = (
    TradesSnapshot
    | TradesUpdate
    | BookSnapshot
    | BookUpdate
    | StreamGap
    | Disconnected
    | Resumed
    | Refused
)


@dataclass(slots=True)
class _State:
    channel: Channel
    market: str
    # None while it waits for a snapshot.
    epoch: str | None = None
    applied: int = 0
    resuming: bool = False
    interrupted: bool = False
    failures: int = 0
    # When to subscribe or resume.
    due: float | None = None

    @property
    def name(self) -> str:
        return f"{self.channel}:{self.market}"

    def ask(self, number: str) -> dict[str, object]:
        if self.epoch is None:
            return {"op": "subscribe", "id": number, "channel": self.channel, "market": self.market}
        return {
            "op": "resume",
            "id": number,
            "stream": self.name,
            "epoch": self.epoch,
            "after": self.applied,
        }


class Stream:
    """One connection with a fixed list of streams.

    Use `async with` to close it and `async for` to read it. It connects again alone, and says so.
    Read without long pauses: the service closes the connection of a slow reader.
    """

    def __init__(self, http: HttpClient, subscriptions: Iterable[tuple[Channel, str]]) -> None:
        self._streams: dict[str, _State] = {}
        for channel, market in subscriptions:
            if channel not in ("trades", "book"):
                raise ValueError("the channel must be trades or book")
            if not 1 <= len(market) <= 64:
                raise ValueError("market must have from 1 to 64 characters")
            state = _State(channel, market)
            if state.name in self._streams:
                raise ValueError(f"{state.name} is twice")
            self._streams[state.name] = state
        if not self._streams:
            raise ValueError("a stream needs one subscription or more")
        self._http = http
        self._socket: ClientConnection | None = None
        self._ready: deque[StreamMessage] = deque()
        self._asked: dict[str, _State] = {}
        self._requests = 0
        self._opened = False
        self._closed = False
        self._failures = 0
        # When this connection gave its first snapshot or resumed.
        self._good_since: float | None = None
        self._retry_at = 0.0
        self._error_wait_ms: int | None = None
        self._silence_s = _SILENCE_S
        self._silent_s = 0.0
        self._looked_s = 0.0

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        kind: type[BaseException] | None,
        error: BaseException | None,
        trace: TracebackType | None,
    ) -> None:
        await self.close()

    async def close(self) -> None:
        """Close the connection. Reading ends."""
        self._closed = True
        self._ready.clear()
        socket, self._socket = self._socket, None
        if socket is not None:
            await socket.close()

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> StreamMessage:
        while not self._ready:
            if self._closed or not self._streams:
                await self.close()
                raise StopAsyncIteration
            try:
                await self._step()
            except FlowError:
                await self.close()
                raise
        return self._ready.popleft()

    # Every step can be cancelled, for example by a timeout of the caller, and done again.
    async def _step(self) -> None:
        loop = asyncio.get_running_loop()
        if self._socket is None:
            await self._connect()
            return
        socket = self._socket
        try:
            for state in self._streams.values():
                if state.due is not None and state.due <= loop.time():
                    await self._ask(socket, state)
            frame = await self._receive(socket)
        except ConnectionClosed as error:
            self._lose_closed(error)
            return
        if frame is None:
            return
        try:
            message = decode_json(frame)
        except ProtocolError as error:
            self._lose(error)
            return
        self._read(Fields(message, "message"))

    async def _connect(self) -> None:
        loop = asyncio.get_running_loop()
        if self._opened:
            await asyncio.sleep(max(0.0, self._retry_at - loop.time()))
            try:
                self._socket = await self._http.open_stream(again=True)
            except ApiError as error:
                if not error.retryable:
                    raise
                self._lose(error, error.retry_after_ms)
                return
            except TransportError as error:
                self._lose(error)
                return
        else:
            self._socket = await self._http.open_stream()
            self._opened = True
        self._asked.clear()
        self._requests = 0
        self._silent_s = self._looked_s = 0.0
        self._error_wait_ms = None
        for state in self._streams.values():
            if state.channel == "book":
                # Its epoch ended with its connection.
                state.epoch = None
            state.resuming = state.epoch is not None
            # The wait that the service asked for a subscription goes on in the new connection.
            if state.due is None:
                state.due = 0.0

    async def _ask(self, socket: ClientConnection, state: _State) -> None:
        self._requests += 1
        number = str(self._requests)
        self._asked[number] = state
        # After a close, what the server sent before it is still to be read, and then its code.
        with suppress(ConnectionClosed):
            await socket.send(json.dumps(state.ask(number)))
        state.due = None

    async def _receive(self, socket: ClientConnection) -> bytes | None:
        """The next frame, or None when another thing is due before it."""
        loop = asyncio.get_running_loop()
        start = loop.time()
        ends = [state.due for state in self._streams.values() if state.due is not None]
        try:
            async with asyncio.timeout_at(
                min(start + self._silence_s - self._silent_s, *ends, 1e18)
            ):
                frame = await socket.recv(decode=False)
        except TimeoutError:
            self._silent_s += loop.time() - start
            if self._silent_s < self._silence_s:
                return None
            start = loop.time()
            try:
                async with asyncio.timeout(_LAST_LOOK_S - self._looked_s):
                    frame = await socket.recv(decode=False)
            except TimeoutError:
                self._lose(TransportError(f"no message in {self._silence_s} s"))
                return None
            except asyncio.CancelledError:
                self._looked_s += loop.time() - start
                raise
        except asyncio.CancelledError:
            self._silent_s += loop.time() - start
            raise
        self._silent_s = self._looked_s = 0.0
        return frame

    def _lose_closed(self, error: ConnectionClosed) -> None:
        if error.sent is not None and error.sent.code == _TOO_BIG and not error.rcvd_then_sent:
            raise ProtocolError("a message of the stream exceeds the size limit") from error
        code = None if error.rcvd is None else error.rcvd.code
        if code in _FINAL_CLOSES:
            raise StreamClosedError(code) from error
        wait_ms = None
        if code == _TOO_MANY:
            wait_ms = self._error_wait_ms
            if wait_ms is None:
                wait_ms = int(_TOO_MANY_WAIT_S * 1000)
        text = "without a close frame" if code is None else f"with {code}"
        self._lose(TransportError(f"the stream was closed {text}"), wait_ms)

    def _lose(self, error: FlowError, wait_ms: int | None = None) -> None:
        socket, self._socket = self._socket, None
        if socket is not None:
            socket.transport.abort()
        now = asyncio.get_running_loop().time()
        # Each opening costs a request of the quota, so a short connection does not end the growth.
        if self._good_since is not None and now - self._good_since >= self._http.retry.cap_s:
            self._failures = 0
        self._good_since = None
        self._failures += 1
        if wait_ms is None:
            wait_ms = self._wait_ms(self._failures)
        self._retry_at = now + wait_ms / 1000
        for state in self._streams.values():
            state.interrupted = True
        self._ready.append(Disconnected(error, wait_ms))

    def _wait_ms(self, failures: int) -> int:
        # The bound keeps the power small; the policy has its own longest wait.
        return round(self._http.retry.wait_s(min(failures, 30)) * 1000)

    def _read(self, f: Fields) -> None:
        kind = f.text("type")
        if kind == "error":
            self._read_error(f)
            return
        if kind not in ("snapshot", "update", "gap", "resumed"):
            return
        state = self._streams.get(f.text("stream"))
        if state is None:
            return
        epoch = f.text("epoch")
        if kind == "resumed":
            if epoch == state.epoch and state.resuming:
                state.resuming = False
                if state.interrupted:
                    self._ready.append(Resumed(state.channel, state.market))
                self._recovered(state)
            return
        sequence = f.integer("sequence")
        if kind == "snapshot":
            self._ready.append(_rows(f, state, epoch, sequence, first=True))
            state.epoch, state.applied, state.resuming = epoch, sequence, False
            self._recovered(state)
            return
        if state.resuming or epoch != state.epoch or sequence <= state.applied:
            return
        if sequence > state.applied + 1:
            state.resuming, state.due = True, 0.0
            return
        if kind == "gap":
            self._ready.append(
                StreamGap(
                    state.channel,
                    state.market,
                    f.integer("from_ms"),
                    f.integer_or_none("to_ms"),
                    f.text("reason"),
                )
            )
        else:
            self._ready.append(_rows(f, state, epoch, sequence, first=False))
        state.applied = sequence

    def _recovered(self, state: _State) -> None:
        state.interrupted = False
        state.due = None
        state.failures = 0
        if self._good_since is None:
            self._good_since = asyncio.get_running_loop().time()

    def _read_error(self, f: Fields) -> None:
        number = f.text_or_none("id")
        e = f.child("error")
        error = StreamError(
            code=e.text("code"),
            message=e.text("message"),
            retryable=e.boolean("retryable"),
            retry_after_ms=e.integer_or_none("retry_after_ms"),
            details=e.raw_map("details"),
        )
        self._error_wait_ms = error.retry_after_ms
        state = None if number is None else self._asked.pop(number, None)
        if state is None:
            return
        state.epoch, state.resuming = None, False
        if error.code == "resume_expired":
            return
        if error.retryable:
            state.failures += 1
            wait_ms = error.retry_after_ms
            if wait_ms is None:
                wait_ms = self._wait_ms(state.failures)
            state.due = asyncio.get_running_loop().time() + wait_ms / 1000
            return
        del self._streams[state.name]
        self._ready.append(Refused(state.channel, state.market, error))


def _rows(
    f: Fields, state: _State, epoch: str, sequence: int, *, first: bool
) -> TradesSnapshot | TradesUpdate | BookSnapshot | BookUpdate:
    generated_ms = f.integer("generated_ms")
    data = f.child("data")
    if state.channel == "trades":
        kind = TradesSnapshot if first else TradesUpdate
        return kind(state.market, epoch, sequence, generated_ms, data.rows("trades", Trade.read))
    book = data.child_or_none("book")
    whole = BookSnapshot if first else BookUpdate
    return whole(
        state.market, epoch, sequence, generated_ms, None if book is None else Book.read(book)
    )
