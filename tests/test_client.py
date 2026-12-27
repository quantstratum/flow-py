import json
from pathlib import Path

import httpx
import pytest

from quantstratum_flow import FlowClient, ProtocolError

EMPTY_PAGE = json.loads(
    (Path(__file__).parent / "fixtures/rest-trades-empty-page-continues.json").read_text()
)["response"]["body"]


def client(body: str, seen: list[httpx.Request]) -> FlowClient:
    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, content=body)

    return FlowClient("qsk_example", transport=httpx.MockTransport(handler))


async def test_the_default_address_is_version_one_and_the_case_is_kept() -> None:
    seen: list[httpx.Request] = []
    async with client(EMPTY_PAGE, seen) as flow:
        await flow.trades("xyz:NVDA")
    assert str(seen[0].url) == (
        "https://flow.quantstratum.com/api/v1/history/trades?market=xyz%3ANVDA"
    )


async def test_a_repeated_cursor_stops_the_iteration() -> None:
    seen: list[httpx.Request] = []
    async with client(EMPTY_PAGE, seen) as flow:
        with pytest.raises(ProtocolError, match="cursor"):
            async for _ in flow.trades("ETH"):
                pass
        assert len(seen) == 2
        with pytest.raises(ProtocolError, match="cursor"):
            async for _ in flow.trades("ETH", cursor="c2_example"):
                pass
    assert len(seen) == 3


async def test_a_wrong_field_is_an_error_and_is_not_tried_again() -> None:
    seen: list[httpx.Request] = []
    async with client('{"meta": {}}', seen) as flow:
        with pytest.raises(ProtocolError, match="request_id") as caught:
            await flow.trades("ETH")
    assert caught.value.retryable is False
    assert len(seen) == 1


async def test_an_event_id_is_one_segment() -> None:
    seen: list[httpx.Request] = []
    async with client("{}", seen) as flow:
        with pytest.raises(ProtocolError):
            await flow.event("a/b?c")
        with pytest.raises(ValueError, match="event_id"):
            await flow.event("..")
    assert [request.url.raw_path for request in seen] == [b"/api/v1/events/a%2Fb%3Fc"]


async def test_wrong_arguments_do_not_reach_the_service() -> None:
    seen: list[httpx.Request] = []
    async with client("{}", seen) as flow:
        with pytest.raises(ValueError, match="market"):
            flow.trades("")
        with pytest.raises(ValueError, match="before"):
            flow.trades("ETH", from_ms=2, to_ms=2)
        with pytest.raises(ValueError, match="from_ms"):
            flow.trades("ETH", from_ms=True)
        with pytest.raises(ValueError, match="limit"):
            flow.trades("ETH", limit=0)
    assert seen == []
