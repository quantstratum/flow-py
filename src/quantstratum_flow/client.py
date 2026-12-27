"""The operations of the data API."""

from collections.abc import AsyncIterator, Callable, Generator, Iterable
from types import TracebackType
from typing import Self
from urllib.parse import quote

import httpx

from ._decode import MAX_INTEGER, Fields
from .errors import ProtocolError
from .http import ApiKey, HttpClient, RetryPolicy
from .models import (
    Book,
    Candle,
    Context,
    Coverage,
    CoverageReport,
    Event,
    EventAnswer,
    Funding,
    Market,
    MarketList,
    Meta,
    Page,
    Trade,
    Window,
)
from .stream import Channel, Stream

BASE_URL = "https://flow.quantstratum.com/api/v1"


def _text(name: str, value: str, longest: int) -> str:
    if not 1 <= len(value) <= longest:
        raise ValueError(f"{name} must have from 1 to {longest} characters")
    return value


def _query(
    *,
    market: str | None = None,
    from_ms: int | None = None,
    to_ms: int | None = None,
    limit: int | None = None,
    cursor: str | None = None,
) -> dict[str, str]:
    query: dict[str, str] = {}
    if market is not None:
        query["market"] = _text("market", market, 64)
    for name, value in (("from", from_ms), ("to", to_ms)):
        if value is not None:
            if type(value) is not int or not 0 <= value <= MAX_INTEGER:
                raise ValueError(f"{name}_ms must be an integer of UTC milliseconds")
            query[name] = str(value)
    if from_ms is not None and to_ms is not None and from_ms >= to_ms:
        raise ValueError("from_ms must be before to_ms")
    if limit is not None:
        if type(limit) is not int or limit < 1:
            raise ValueError("limit must be an integer of 1 or more")
        query["limit"] = str(limit)
    if cursor is not None:
        query["cursor"] = _text("cursor", cursor, 512)
    return query


class PagedRead[T]:
    """A list that is not read yet.

    `await` it for one page, or use `async for` to read every page from there to the end.
    """

    __slots__ = ("_http", "_name", "_path", "_query", "_read")

    def __init__(
        self,
        http: HttpClient,
        path: str,
        name: str,
        read: Callable[[Fields], T],
        query: dict[str, str],
    ) -> None:
        self._http = http
        self._path = path
        self._name = name
        self._read = read
        self._query = query

    def __await__(self) -> Generator[object, None, Page[T]]:
        return self._page(self._query).__await__()

    async def __aiter__(self) -> AsyncIterator[Page[T]]:
        query = self._query
        seen = {query.get("cursor")}
        while True:
            page = await self._page(query)
            yield page
            if page.next_cursor is None:
                return
            if page.next_cursor in seen:
                raise ProtocolError("the service repeated a cursor")
            seen.add(page.next_cursor)
            query = {**self._query, "cursor": page.next_cursor}

    async def _page(self, query: dict[str, str]) -> Page[T]:
        answer = await self._http.get(self._path, query)
        f = Fields(answer.body, "answer")
        return Page(
            meta=Meta.read(f.child("meta")),
            market=None if self._name == "events" else f.text("market"),
            window=Window.read(f.child("window")),
            coverage=Coverage.read(f.child("coverage")),
            rows=f.rows(self._name, self._read),
            next_cursor=f.child("page").text_or_none("next"),
            withheld=f.integer("withheld") if self._name == "events" else None,
            limits=answer.limits,
        )


class FlowClient:
    """Read only client. Times are UTC milliseconds and a window is [from_ms, to_ms).

    Without `from_ms` or `to_ms` the service uses its default and the answer says the window.
    A market key keeps its case: ETH, xyz:NVDA, spot:HYPE-USDC.
    """

    def __init__(
        self,
        key: ApiKey | str,
        *,
        base_url: str = BASE_URL,
        deadline_s: float = 60.0,
        retry: RetryPolicy | None = None,
        max_body_bytes: int = 32 * 1024 * 1024,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._http = HttpClient(
            base_url,
            ApiKey(key) if isinstance(key, str) else key,
            deadline_s=deadline_s,
            retry=retry,
            max_body_bytes=max_body_bytes,
            transport=transport,
        )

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
        """Close the connections."""
        await self._http.close()

    async def markets(self, *, delisted: bool = False) -> MarketList:
        """Every market of the catalog. With `delisted`, also the ones that the venue removed."""
        answer = await self._http.get("/markets", {"delisted": "true"} if delisted else {})
        f = Fields(answer.body, "answer")
        return MarketList(
            Meta.read(f.child("meta")),
            f.integer("catalog_ms"),
            f.rows("markets", Market.read),
            answer.limits,
        )

    async def coverage(
        self, market: str, *, from_ms: int | None = None, to_ms: int | None = None
    ) -> CoverageReport:
        """What Flow recorded of one market: trades, book and contexts."""
        query = _query(market=market, from_ms=from_ms, to_ms=to_ms)
        answer = await self._http.get("/coverage", query)
        f = Fields(answer.body, "answer")
        return CoverageReport(
            Meta.read(f.child("meta")),
            f.text("market"),
            Window.read(f.child("window")),
            f.rows("datasets", Coverage.read),
            answer.limits,
        )

    def trades(
        self,
        market: str,
        *,
        from_ms: int | None = None,
        to_ms: int | None = None,
        limit: int | None = None,
        cursor: str | None = None,
    ) -> PagedRead[Trade]:
        """Recorded prints, from the oldest to the newest by received_ms."""
        query = _query(market=market, from_ms=from_ms, to_ms=to_ms, limit=limit, cursor=cursor)
        return PagedRead(self._http, "/history/trades", "trades", Trade.read, query)

    def books(
        self,
        market: str,
        *,
        from_ms: int | None = None,
        to_ms: int | None = None,
        limit: int | None = None,
        cursor: str | None = None,
    ) -> PagedRead[Book]:
        """Recorded books of up to 20 levels a side, by received_ms."""
        query = _query(market=market, from_ms=from_ms, to_ms=to_ms, limit=limit, cursor=cursor)
        return PagedRead(self._http, "/history/book", "books", Book.read, query)

    def contexts(
        self,
        market: str,
        *,
        from_ms: int | None = None,
        to_ms: int | None = None,
        limit: int | None = None,
        cursor: str | None = None,
    ) -> PagedRead[Context]:
        """Mark, oracle, open interest and funding as they were, by received_ms."""
        query = _query(market=market, from_ms=from_ms, to_ms=to_ms, limit=limit, cursor=cursor)
        return PagedRead(self._http, "/history/contexts", "contexts", Context.read, query)

    def candles(
        self,
        market: str,
        interval: str,
        *,
        from_ms: int | None = None,
        to_ms: int | None = None,
        limit: int | None = None,
        cursor: str | None = None,
    ) -> PagedRead[Candle]:
        """Candles of 1m, 5m, 15m, 1h, 4h or 1d, by open_ms.

        The service rounds both ends out to whole candles, and the page says the result.
        """
        query = _query(market=market, from_ms=from_ms, to_ms=to_ms, limit=limit, cursor=cursor)
        query["interval"] = _text("interval", interval, 16)
        return PagedRead(self._http, "/history/candles", "candles", Candle.read, query)

    def funding(
        self,
        market: str,
        *,
        from_ms: int | None = None,
        to_ms: int | None = None,
        limit: int | None = None,
        cursor: str | None = None,
    ) -> PagedRead[Funding]:
        """Settled funding of a perpetual, by event_ms."""
        query = _query(market=market, from_ms=from_ms, to_ms=to_ms, limit=limit, cursor=cursor)
        return PagedRead(self._http, "/history/funding", "funding", Funding.read, query)

    def events(
        self,
        *,
        market: str | None = None,
        kind: str | None = None,
        from_ms: int | None = None,
        to_ms: int | None = None,
        limit: int | None = None,
        cursor: str | None = None,
    ) -> PagedRead[Event]:
        """Market events, from the newest to the oldest by known_ms."""
        query = _query(market=market, from_ms=from_ms, to_ms=to_ms, limit=limit, cursor=cursor)
        if kind is not None:
            query["kind"] = _text("kind", kind, 64)
        return PagedRead(self._http, "/events", "events", Event.read, query)

    async def event(self, event_id: str) -> EventAnswer:
        """One event at any age."""
        if _text("event_id", event_id, 96) in {".", ".."}:
            raise ValueError("event_id is not an identifier")
        answer = await self._http.get(f"/events/{quote(event_id, safe='')}")
        f = Fields(answer.body, "answer")
        return EventAnswer(Meta.read(f.child("meta")), Event.read(f.child("event")), answer.limits)

    def stream(self, subscriptions: Iterable[tuple[Channel, str]]) -> Stream:
        """Live trades and books: `flow.stream([("trades", "ETH"), ("book", "ETH")])`.

        The connection opens with the first read. Close the stream before the client.
        """
        return Stream(self._http, subscriptions)
