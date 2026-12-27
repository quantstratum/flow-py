"""Live BTC trades, until Ctrl+C."""

import asyncio
import os

from quantstratum_flow import (
    Disconnected,
    FlowClient,
    Refused,
    Resumed,
    StreamGap,
    TradesSnapshot,
    TradesUpdate,
)


async def main() -> None:
    async with (
        FlowClient(os.environ["FLOW_API_KEY"]) as flow,
        flow.stream([("trades", "BTC")]) as stream,
    ):
        async for message in stream:
            match message:
                case TradesSnapshot(trades=trades):
                    print("start again from these", len(trades), "trades")
                case TradesUpdate(trades=trades):
                    for trade in trades:
                        print(trade.event_ms, trade.side, trade.price, trade.size)
                case StreamGap(from_ms=start, to_ms=end):
                    print("MISSING DATA from", start, "to", "now" if end is None else end)
                case Disconnected(error=error, retry_in_ms=wait):
                    print(f"NOT LIVE: {error}. Next try in {wait} ms")
                case Resumed():
                    print("live again, and nothing was lost")
                case Refused(error=error):
                    print("refused:", error)


asyncio.run(main())
