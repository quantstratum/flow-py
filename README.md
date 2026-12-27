# flow-py

Read only async Python client for the QuantStratum Flow data API, version 1.

**Draft.** The service is not open and no key exists yet. This client follows the REST contract of Flow at
the commit in `CONTRACT` and passes its 41 REST examples, copied to `tests/fixtures`. The stream comes later.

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

There are no orders, wallets, signing or paper trading. Publication and licence are not decided.

Run `make pre-push` for every check.
