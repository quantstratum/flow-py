# flow-py

Read only async Python client for the QuantStratum Flow data API, version 1.

**Draft.** The service is not open and no key exists yet. This client follows the contract of Flow at the
commit in `CONTRACT` and passes its examples of REST and of the stream, copied to `tests/fixtures`.

```python
import asyncio
import os

from quantstratum_flow import FlowClient


async def main() -> None:
    async with FlowClient(os.environ["FLOW_API_KEY"]) as flow:
        page = await flow.trades("ETH", limit=100)          # one page
        async for page in flow.trades("ETH"):               # every page
            for trade in page.rows:
                print(trade.received_ms, trade.price, trade.size)
            if not page.coverage.complete:
                print("not known:", page.coverage.gaps)


asyncio.run(main())
```

* Operations: `markets`, `coverage`, `trades`, `books`, `contexts`, `candles`, `funding`, `events`, `event`.
* Prices, sizes and rates are `Decimal`, never a float. Python prints a very small one with an exponent, such as
  `2.845E-7`: `format(value, "f")` gives the digits of the service.
* Times are UTC milliseconds and windows are `[from_ms, to_ms)`.
* No rows and `coverage.complete` is a quiet market. No rows and a gap means that Flow does not know.
* A measure that is `None` has its reason in `unavailable`. A zero was observed.
* After `cursor_expired` the client does not start again alone: see "Pages" in the README of the contract.
* `ApiError` has `code`, `retryable`, `retry_after_ms` and `details`. `ProtocolError` is an answer that breaks the contract.
* Reads that can be tried again are tried up to four times within `deadline_s`. Cancel the task to stop a read.
* The key is only for servers. It travels in a header, and the client does not follow redirects.

## Stream

```python
from quantstratum_flow import BookSnapshot, BookUpdate, Disconnected, TradesSnapshot, TradesUpdate

async with flow.stream([("trades", "ETH"), ("book", "ETH")]) as stream:
    async for message in stream:
        match message:
            case TradesSnapshot(trades=trades):    # replaces what you had, and can be empty
                last = list(trades)
            case TradesUpdate(trades=trades):      # new prints
                last.extend(trades)
            case BookSnapshot(book=book) | BookUpdate(book=book):
                print(book)                        # a whole book, or None when there is none
            case Disconnected(retry_in_ms=ms):
                print("old data for now, next try in", ms)
            case other:                            # StreamGap, Resumed, Refused
                print(other)
```

* The client keeps the order, asks for what it missed and connects again alone. After a `Disconnected`, each stream gives
  `Resumed` (nothing was lost) or a new snapshot (prints in between can be missing: ask `trades` later).
* `StreamGap` is a time that Flow did not see. While it lasts its `to_ms` is `None`; another one with the same `from_ms` ends it.
* `Refused` ends one stream and the others go on. A key that is not valid ends all with `ApiError` or `StreamClosedError`.
* Read without long pauses. The service closes the connection of a slow reader, and then the client resumes.

There are no orders, wallets, signing or paper trading. Publication and licence are not decided.

Run `make pre-push` for every check.
