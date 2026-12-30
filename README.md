[![License](https://img.shields.io/badge/license-MIT-blue)](./LICENSE)
[![Version](https://img.shields.io/github/v/tag/quantstratum/flow-py?label=version)](https://github.com/quantstratum/flow-py/tags)
[![Flow API](https://img.shields.io/badge/flow%20api-v1%20draft%205-purple)](./CONTRACT)
[![Python](https://img.shields.io/badge/python-3.13%2B-blue)](#installation)
[![Stars](https://img.shields.io/github/stars/quantstratum/flow-py.svg)](https://github.com/quantstratum/flow-py/stargazers)
[![Issues](https://img.shields.io/github/issues/quantstratum/flow-py.svg)](https://github.com/quantstratum/flow-py/issues)
[![PRs](https://img.shields.io/github/issues-pr/quantstratum/flow-py.svg)](https://github.com/quantstratum/flow-py/pulls)
[![Flow](https://img.shields.io/badge/live-flow.quantstratum.com-brightgreen)](https://flow.quantstratum.com)

# flow-py

Official async Python client library for the data API of [QuantStratum Flow](https://flow.quantstratum.com), the order flow and market microstructure terminal for Hyperliquid.

`flow-py` gives typed, exact and async access to what Flow records and computes: **trades**, **order books**, **market contexts**, **candles**, **funding** and **market events** over REST, and **live trades and books** over one WebSocket. Prices, sizes and rates are exact decimals and never a float, and every answer says what is missing.

> **Status: draft.** The data API is built and tested, and it is not open yet: no customer has a key and there is no opening date. The client is ready for that day, and its interface can change until then.

It is read only. There are no orders, wallets, signing or paper trading.

## Service Compatibility

The contract of the service is pinned by its commit in [`CONTRACT`](./CONTRACT). Its 56 examples of REST, of retries and of the stream are in [`tests/fixtures`](./tests/fixtures), and the tests run them all.

| `flow-py` | Flow API | Contract | REST | Stream |
|---|---|---|---|---|
| `0.1.x` | `v1` | Draft 5 | 9 operations | `trades` and `book` |

## Key Features

- **The whole data API**: the nine operations of REST, with lists that follow their cursor to the end, and the live stream with its order, its resume and its new connections.
- **Exact numbers**: `decimal.Decimal` of the standard library, built from the text of the service. Python prints a very small one with an exponent, such as `2.845E-7`: `format(value, "f")` gives the digits of the service.
- **Honest about missing data**: `coverage` says which parts of a window Flow does not know. A measure without a value is `None` with its reason in `unavailable`, never a zero.
- **Careful retries**: up to four attempts within one deadline. The service decides if an error can be tried again and how long to wait.
- **A stream that recovers alone**: the client checks the sequence of each message, asks for what it missed and connects again after a loss. It tells you when the data is old, and whether something was lost.
- **Strict reading**: an answer that breaks the contract is an error, never an empty list. A new field or a new value does not break the client.
- **The key stays private**: it travels only in a header over TLS, the client follows no redirect, and neither its text form nor an error shows it.
- **Typed and immutable**: every answer is a frozen dataclass with slots, and the package ships `py.typed`. It passes `mypy` in strict use.
- **Async from end to end**: `await` a list for one page, or use `async for` to read every page. Cancel the task to stop a read.
- **Two runtime dependencies**: `httpx` for REST and `websockets` for the stream.

## Architecture

```mermaid
flowchart LR
    App["Your Python service"] --> Client["FlowClient"]
    Client --> Rest["Reads and lists by page\n(retries, deadline, limits)"]
    Client --> Stream["Live stream\n(order, resume, new connections)"]
    Rest -->|"HTTPS GET /api/v1/*"| Flow["flow.quantstratum.com"]
    Stream -->|"WSS /api/v1/stream"| Flow
```

## Modules

| Module | What it has |
|---|---|
| `quantstratum_flow` | Every public name. Import from here |
| `quantstratum_flow.client` | `FlowClient`, `PagedRead`, `BASE_URL` |
| `quantstratum_flow.http` | `ApiKey`, `RetryPolicy`, retries, deadline and limits of a body |
| `quantstratum_flow.stream` | `Stream`, its messages, order, resume and new connections |
| `quantstratum_flow.models` | `Page`, `Trade`, `Book`, `Candle` and the other answers |
| `quantstratum_flow.errors` | `FlowError` and its subclasses, `Limits` |
| `quantstratum_flow.times` | `from_datetime`, `to_datetime` |

## Endpoints & API Key

| Protocol | Address | Format | Key |
|---|---|---|---|
| **REST** | `https://flow.quantstratum.com/api/v1` | HTTPS, JSON, gzip | `Authorization: Bearer qsk_…` |
| **Stream** | `wss://flow.quantstratum.com/api/v1/stream` | WSS, one JSON object in each text frame | The same header in the opening |

A key is only for servers: a page in a browser cannot keep it secret. The examples read it from the environment variable `FLOW_API_KEY`. Do not write it in the code. Its permissions are `history:read`, `aggregates:read`, `events:read` and `ws:stream`, which opens the stream.

## Units & Data Model

| Concept | Form | Meaning |
|---|---|---|
| **Price, size, amount, rate** | Exact decimal, at most 38 digits | A rate is a fraction: `0.0000125` is 0.00125% |
| **Time** | Integer of UTC milliseconds | Its name ends in `_ms` |
| **Window** | `[from, to)` | The start is in it and the end is not |
| **Market** | Text with its case | `ETH`, `xyz:NVDA`, `spot:HYPE-USDC` |
| **Side** | Text of the venue | It does not say who took liquidity |
| **No value** | `None` | The service does not know it. A zero was observed |

What the main types have:

| Type | Fields |
|---|---|
| `Trade` | `event_ms`, `received_ms`, `trade_id`, `side`, `price`, `size` |
| `Book` | `event_ms`, `received_ms`, `bids`, `asks` |
| `Level` | `price`, `size`, `orders` |
| `Context` | `received_ms`, `mark`, `oracle`, `open_interest`, `funding_hourly`, `volume_24h`, `unavailable` |
| `Candle` | `open_ms`, `close_ms`, `open`, `high`, `low`, `close`, `volume`, `volume_quote`, `trades`, `partial` |
| `Funding` | `event_ms`, `rate_hourly`, `premium` |
| `Event` | `id`, `market`, `kind`, `rule`, `state`, `start_ms`, `end_ms`, `known_ms`, `parameters`, `metrics` |
| `Market` | `market`, `kind`, `dex`, `base`, `quote`, `size_decimals`, `delisted` |
| `Page` | `meta`, `market`, `window`, `coverage`, `rows`, `next_cursor`, `withheld`, `limits` |
| `Coverage` | `dataset`, `complete`, `through_ms`, `gaps`, `not_examined` |
| `Unexamined` | `kind`, `from_ms`, `to_ms`, `reason` |
| `Limits` | `rate_limit`, `rate_remaining`, `rate_reset_s`, `quota_limit`, `quota_remaining`, `quota_reset_ms` |

`trade_id` alone is not unique in a market: compare it together with the time of the venue.

## Installation

It needs Python 3.13 or later. The package is not in a public registry yet: install it from its tag.

```sh
uv add "quantstratum-flow @ git+https://github.com/quantstratum/flow-py@v0.2.0"
```

Or with pip:

```sh
pip install "quantstratum-flow @ git+https://github.com/quantstratum/flow-py@v0.2.0"
```

## Operations

| Operation | Endpoint | What it reads | Permission |
|---|---|---|---|
| `markets(delisted=False)` | `GET /markets` | Every market of the catalog | `history:read` |
| `coverage(market)` | `GET /coverage` | What Flow recorded of a market: trades, book and contexts | `history:read` |
| `trades(market)` | `GET /history/trades` | Recorded prints | `history:read` |
| `books(market)` | `GET /history/book` | Recorded books of up to 20 levels a side | `history:read` |
| `contexts(market)` | `GET /history/contexts` | Mark, oracle, open interest, funding and volume as they were | `history:read` |
| `candles(market, interval)` | `GET /history/candles` | Candles of 1m, 5m, 15m, 1h, 4h or 1d | `aggregates:read` |
| `funding(market)` | `GET /history/funding` | Settled funding of a perpetual | `history:read` |
| `events(market=None, kind=None)` | `GET /events` | Market events, from the newest to the oldest | `events:read` |
| `event(event_id)` | `GET /events/{id}` | One event at any age | `events:read` |

`await` a list for one page, or use `async for` for every page. Lists take `from_ms`, `to_ms`, `limit` and `cursor`.

### Windows

Without a start or an end the service uses its default, and `window` in the answer says which one.

| Data | Default | Longest window | How far back | Ordered by |
|---|---|---|---|---|
| Trades | 15 min | 1 h | 24 h | `received_ms` |
| Books | 1 min | 15 min | 24 h | `received_ms` |
| Contexts | 24 h | 24 h | 6 days | `received_ms` |
| Candles | 240 candles | 1,500 candles and 91 days | The recording | `open_ms` |
| Funding | 7 days | 30 days | 30 days | `event_ms` |
| Events | 24 h | 24 h | 24 h | `known_ms` |
| Coverage | 24 h | 6 days | 6 days | `received_ms` |

Divide a longer period into windows: the end of one is the start of the next. The service rounds a window of candles out to whole candles.

### Pages and Missing Data

* Only a `next_cursor` of `None` is the end of a list. A page can have no rows and still have a next one.
* No rows and `coverage.complete`: nothing happened. No rows and a gap: Flow does not know.
* Flow does not look for every kind of event in every market. In the events of one market, `coverage.not_examined` has the kinds that it did not look for, each with its part of the window and a reason, also when `complete` is true. An empty list means that it looked for all of them. Without a market it is `None`, and the answer does not say.
* Rows inside a gap are real, but there can be more. Never fill a gap with zeros or with the last value.
* A cursor lasts one hour, and a list lasts six. After `cursor_expired` the client does not start again alone: ask again from the time of the last row that you kept, and leave out the rows that you have. Events go from the newest to the oldest, so for them move the end of the window.

## Quick Start

Each example takes the key from `FLOW_API_KEY` or gets a client that is already made.

### 1. Recorded Trades

```python
import asyncio
import os
import time

from quantstratum_flow import FlowClient, to_datetime


async def main() -> None:
    hour_ago = time.time_ns() // 1_000_000 - 3_600_000
    async with FlowClient(os.environ["FLOW_API_KEY"]) as flow:
        page = await flow.trades("ETH", limit=100)  # one page of the default window
        print(len(page.rows), "rows, quota left:", page.limits.quota_remaining)

        async for page in flow.trades("ETH", from_ms=hour_ago):  # every page
            for trade in page.rows:
                print(to_datetime(trade.received_ms), trade.side, trade.price, trade.size)
        for gap in page.coverage.gaps:  # each page has the coverage of the whole window
            print("MISSING DATA", gap.from_ms, gap.to_ms, gap.reason)


asyncio.run(main())
```

### 2. Catalog, Coverage, Candles, Funding, Contexts and Events

```python
import asyncio
import os

from quantstratum_flow import FlowClient


async def main() -> None:
    async with FlowClient(os.environ["FLOW_API_KEY"]) as flow:
        catalog = await flow.markets()
        print(len(catalog.markets), "markets")

        report = await flow.coverage("ETH")
        for dataset in report.datasets:
            print(dataset.dataset, "complete" if dataset.complete else dataset.gaps)

        for candle in (await flow.candles("ETH", "1h")).rows:
            print(candle.open_ms, candle.open, candle.close, candle.volume, candle.partial)

        for settlement in (await flow.funding("ETH")).rows:
            print(settlement.event_ms, settlement.rate_hourly)

        for sample in (await flow.contexts("ETH")).rows:
            if sample.open_interest is None:
                print("no open interest:", sample.unavailable.get("open_interest"))

        async for page in flow.events(market="ETH"):
            for event in page.rows:
                print(event.known_ms, event.kind, event.metrics)


asyncio.run(main())
```

### 3. Live Trades and Books

```python
import asyncio
import os

from quantstratum_flow import (
    BookSnapshot,
    BookUpdate,
    Disconnected,
    FlowClient,
    Refused,
    Resumed,
    StreamGap,
    Trade,
    TradesSnapshot,
    TradesUpdate,
)


async def main() -> None:
    last: list[Trade] = []
    async with (
        FlowClient(os.environ["FLOW_API_KEY"]) as flow,
        flow.stream([("trades", "ETH"), ("book", "ETH")]) as stream,
    ):
        async for message in stream:
            match message:
                case TradesSnapshot(trades=trades):  # replaces what you had, and can be empty
                    last = list(trades)
                case TradesUpdate(trades=trades):  # new prints
                    last.extend(trades)
                case BookSnapshot(book=book) | BookUpdate(book=book):
                    print(book.bids[:1] if book else "no present book")
                case StreamGap(from_ms=start, to_ms=end):
                    print("MISSING DATA from", start, "to", "now" if end is None else end)
                case Disconnected(error=error, retry_in_ms=wait):
                    print(f"NOT LIVE: {error}. Next try in {wait} ms")
                case Resumed(channel=channel, market=market):
                    print(channel, market, "live again, and nothing was lost")
                case Refused(market=market, error=error):
                    print(market, "refused:", error.code)


asyncio.run(main())
```

### 4. Settings and Errors

```python
import asyncio
import os

from quantstratum_flow import ApiError, FlowClient, FlowError, RetryPolicy


async def main() -> None:
    retry = RetryPolicy(attempts=2)
    async with FlowClient(os.environ["FLOW_API_KEY"], deadline_s=20.0, retry=retry) as flow:
        try:
            await flow.trades("ETH")
        except ApiError as error:
            print(error.status, error.code, error.retry_after_ms, error.request_id)
        except FlowError as error:  # transport, deadline or an answer that breaks the contract
            print(type(error).__name__, error)


asyncio.run(main())
```

Two complete programs are in [`examples`](./examples): one reads the last hour of trades and the other follows a market live.

```sh
export FLOW_API_KEY=...
uv run examples/history.py
uv run examples/live.py
```

## Live Stream

| Message | What it means |
|---|---|
| `TradesSnapshot` | The last prints. They replace all that you had, and there can be none |
| `TradesUpdate` | New prints. None is left out |
| `BookSnapshot` | The present book, or `None` when there is none |
| `BookUpdate` | The whole book after a change. It replaces the one that you had. Some in between can be left out |
| `StreamGap` | A time that Flow did not see. While it lasts its `to_ms` is `None`. Another one with the same `from_ms` has the end |
| `Disconnected` | The connection is lost, and the client tries again after `retry_in_ms`. What you have can be old |
| `Resumed` | After a loss, this subscription goes on and nothing was lost |
| `Refused` | The service does not take this subscription. The others go on |

* After a loss, each subscription gives `Resumed` or a new snapshot. With a snapshot, prints in between can be missing: read the recorded trades later.
* The first opening has the attempts and the deadline of a read. After it, the client connects again for as long as you read.
* A key that is not valid any more ends the stream with `ApiError` or `StreamClosedError`. When every subscription is refused, the stream ends.
* The waits grow while the connections are short, since each opening counts in the quota. They start again from the shortest one after a connection that gave data for 30 seconds, the longest wait of the retry setting.
* Without any frame for 45 seconds the connection is lost. The client answers the pings itself.
* Read without long pauses. The service closes the connection of a slow reader, and then the client resumes.
* The list of subscriptions is fixed. For other markets open another stream. The service allows 20 streams in a connection and 3 connections in an account, and these limits can change.
* Close the stream before the client: `async with` does it in the right order.

## Errors, Retries & Limits

| Error | When |
|---|---|
| `ApiError` | The service refused the request or failed. It has `status`, `code`, `message`, `retryable`, `retry_after_ms`, `details`, `request_id`, `limits` |
| `ProtocolError` | A correct status with an answer that does not follow the contract |
| `TransportError` | The request got no complete answer |
| `DeadlineExceededError` | The total time of the read ran out, retries included |
| `StreamClosedError` | The service closed the stream for good. 4401 is a key that is not valid any more |
| `ValueError` | A wrong argument |
| `StreamError` | Why a subscription was refused, inside `Refused` |

Every failure of the package is a `FlowError`. A wrong argument is a `ValueError`, and nothing is sent.

| Code | HTTP | Tried again |
|---|---|---|
| `bad_request`, `cursor_invalid` | 400 | No |
| `unauthorized` | 401 | No |
| `forbidden` | 403 | No |
| `unknown_market`, `not_recorded`, `not_found` | 404 | No |
| `withheld` | 409 | No |
| `delisted_market`, `cursor_expired` | 410 | No |
| `window_too_large` | 413 | No |
| `not_ready` | 425 | Yes |
| `rate_limited` | 429 | Yes |
| `quota_exceeded` | 429 | No, until the next UTC day |
| `internal`, `unavailable`, `timeout` | 500, 503, 504 | Yes |

The wait is the one that the service asks for. Without one, it is a random wait that grows. The figures of a key come in `limits` with each answer: read them there and do not write them in your code.

### Settings

| Setting | Default | What it does |
|---|---|---|
| `base_url` | `BASE_URL` | Another address, for tests. It must use https, except on this machine |
| `deadline_s` | `60.0` | Total time of one read, with its retries and waits |
| `retry` | `RetryPolicy(attempts=4, base_s=0.5, cap_s=30.0)` | Attempts in total and the bounds of the random wait |
| `max_body_bytes` | 32 MiB | Largest body after decompression |
| `transport` | `None` | An `httpx.AsyncBaseTransport`, for tests |

They are keyword arguments of `FlowClient(key, ...)`.

## Repository Layout

```text
flow-py/
├── src/quantstratum_flow/
│   ├── __init__.py       # Public names
│   ├── client.py         # FlowClient and the lists by page
│   ├── http.py           # Key, retries, deadline and limits
│   ├── stream.py         # Live stream: order, resume and new connections
│   ├── models.py         # Answers of the service
│   ├── errors.py         # FlowError and its subclasses
│   ├── times.py          # UTC milliseconds and datetime
│   └── _decode.py        # Strict reading of JSON
├── examples/             # history.py and live.py
├── tests/                # Tests, and the fixtures of the contract
├── CONTRACT              # Commit of the contract
├── LICENSE
├── Makefile
└── pyproject.toml
```

## Building & Verification

```sh
make pre-push
```

`make pre-push` runs every check:

1. `fmt-check`: `ruff format --check`
2. `lint`: `ruff check`
3. `typecheck`: `mypy`
4. `test`: `pytest`, with every fixture of the contract

It needs [uv](https://docs.astral.sh/uv/), which installs the rest.

## Other Languages

- [flow-js](https://github.com/quantstratum/flow-js): TypeScript
- [flow-go](https://github.com/quantstratum/flow-go): Go
- [flow-rs](https://github.com/quantstratum/flow-rs): Rust
- [flow-cpp](https://github.com/quantstratum/flow-cpp): C++

## License

MIT; see [LICENSE](./LICENSE). It covers this client. The Flow service is proprietary software of QuantStratum.

## Contact Information

- **Author:** Joaquín Béjar García
- **Email:** joaquin.bejar@quantstratum.com
- **Telegram:** `@joaquin_bejar`
- **Repository:** <https://github.com/quantstratum/flow-py>
- **Service:** <https://flow.quantstratum.com>
- **Web:** <https://quantstratum.com>
