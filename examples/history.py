"""The last hour of BTC trades, and the parts of it that Flow does not know."""

import asyncio
import os
import sys
import time

from quantstratum_flow import ApiError, FlowClient, to_datetime


async def main() -> None:
    from_ms = time.time_ns() // 1_000_000 - 3_600_000
    count = 0
    page = None
    # After a 429 the client waits its retry_after_ms and asks again, four times in all.
    async with FlowClient(os.environ["FLOW_API_KEY"]) as flow:
        async for page in flow.trades("BTC", from_ms=from_ms):  # follows the cursor to the end
            count += len(page.rows)
            for trade in page.rows:
                print(to_datetime(trade.received_ms), trade.side, trade.price, trade.size)
    if page is None:
        return
    # Every page has the coverage of the whole window.
    for gap in page.coverage.gaps:
        start, end = to_datetime(gap.from_ms), to_datetime(gap.to_ms)
        print(f"MISSING DATA from {start} to {end}: {gap.reason}")
    print(count, "trades,", "complete" if page.coverage.complete else "and there can be more")


try:
    asyncio.run(main())
except ApiError as error:
    # The client gave up. A quota_exceeded is a 429 too, and it lasts until the next day.
    sys.exit(f"{error}; wait {error.retry_after_ms} ms before another try")
