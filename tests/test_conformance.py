"""Every REST example of the contract, through the public client. CONTRACT names its commit."""

import json
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import pytest

from quantstratum_flow import (
    ApiError,
    CoverageReport,
    EventAnswer,
    FlowClient,
    MarketList,
    Page,
    PagedRead,
    ProtocolError,
    RetryPolicy,
    Unexamined,
)

ROOT = Path(__file__).parent / "fixtures"
CASES = sorted(ROOT.glob("rest-*.json"))
RETRIES = sorted(ROOT.glob("retry-*.json"))
LISTS = {
    "/history/trades": "trades",
    "/history/book": "books",
    "/history/contexts": "contexts",
    "/history/candles": "candles",
    "/history/funding": "funding",
    "/events": "events",
}
type Result = MarketList | CoverageReport | EventAnswer | Page[Any]


def call(flow: FlowClient, path: str, query: dict[str, Any]) -> Any:
    names = {"from": "from_ms", "to": "to_ms"}
    arguments = {names.get(name, name): value for name, value in query.items()}
    if path.startswith("/events/"):
        return flow.event(path.removeprefix("/events/"))
    name = LISTS.get(path, path.removeprefix("/"))
    return getattr(flow, name)(**arguments)


def at(result: Any, path: str) -> Any:
    first, *rest = path.split(".")
    node = result.rows if first in LISTS.values() else getattr(result, first)
    for part in rest:
        node = node[int(part)] if part.isdigit() else getattr(node, part)
    return node


def rows(result: Result) -> int:
    match result:
        case MarketList():
            return len(result.markets)
        case CoverageReport():
            return len(result.datasets)
        case Page():
            return len(result.rows)
        case _:
            pytest.fail("this answer has no rows")


def strings(query: dict[str, Any]) -> dict[str, str]:
    return {name: str(value) for name, value in query.items()}


def test_the_examples_are_there() -> None:
    assert len(CASES) == 41
    assert len(RETRIES) == 2


@pytest.mark.parametrize("path", CASES, ids=lambda path: path.stem)
async def test_example(path: Path) -> None:
    case: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    request, response, expected = case["request"], case["response"], case["expected"]
    seen: list[httpx.Request] = []

    def handler(sent: httpx.Request) -> httpx.Response:
        seen.append(sent)
        body = response["body"]
        if len(seen) > 1:
            last = json.loads(body)
            last["page"]["next"] = None
            body = json.dumps(last)
        return httpx.Response(response["status"], headers=response["headers"], content=body)

    async with FlowClient(
        "qsk_example_not_a_real_key",
        base_url="https://flow.test/api/v1",
        retry=RetryPolicy(attempts=1),
        transport=httpx.MockTransport(handler),
    ) as flow:
        read = call(flow, request["path"], request["query"])
        if expected["result"] == "error":
            with pytest.raises((ApiError, ProtocolError)) as caught:
                await read
            error = caught.value
            assert isinstance(error, ApiError | ProtocolError)
            assert error.retryable is expected["retryable"]
            if isinstance(error, ApiError):
                assert error.status == expected["status"]
                assert error.code == expected["code"]
                assert error.retry_after_ms == expected["retry_after_ms"]
            else:
                assert expected["status"] == 200
                assert expected["code"] is None
        else:
            result = await read
            check(result, expected)
            if "next_query" in expected:
                assert isinstance(read, PagedRead)
                seen.clear()
                assert len([page async for page in read]) == 2
                assert dict(seen[1].url.params) == strings(expected["next_query"])
    assert seen[0].method == request["method"]
    assert seen[0].url.path == "/api/v1" + request["path"]
    assert dict(seen[0].url.params) == strings(request["query"])
    if "targets" in request:
        assert seen[0].url.raw_path.decode() in [
            "/api/v1" + target for target in request["targets"]
        ]
    assert seen[0].headers["Authorization"] == "Bearer qsk_example_not_a_real_key"


@pytest.mark.parametrize("listed", ["one", "none", "absent"])
async def test_the_kinds_that_were_not_examined(listed: str) -> None:
    text = (ROOT / "rest-events-kind-not-examined.json").read_text(encoding="utf-8")
    body = json.loads(json.loads(text)["response"]["body"])
    if listed == "none":
        body["coverage"]["not_examined"] = []
    elif listed == "absent":
        del body["coverage"]["not_examined"]
    transport = httpx.MockTransport(lambda _: httpx.Response(200, json=body))
    async with FlowClient("qsk_example_not_a_real_key", transport=transport) as flow:
        page = await flow.events(market="SOL", kind="depth-shock")
    one = Unexamined("depth-shock", 1798286400000, 1798372800000, "not_applied")
    assert page.coverage.not_examined == {"one": (one,), "none": (), "absent": None}[listed]


def check(result: Any, expected: dict[str, Any]) -> None:
    known = {"result", "rows", "end", "complete", "gaps", "values", "next_query"} | {
        "attempts",
        "waits_ms",
    }
    assert set(expected) <= known
    assert result.limits.quota_reset_ms == 1798416000000
    if "rows" in expected:
        assert rows(result) == expected["rows"]
    if "end" in expected:
        assert (result.next_cursor is None) is expected["end"]
    if "complete" in expected:
        assert result.coverage.complete is expected["complete"]
    if "gaps" in expected:
        assert len(result.coverage.gaps) == expected["gaps"]
    for path, value in expected.get("values", {}).items():
        found = at(result, path)
        assert (format(found, "f") if isinstance(found, Decimal) else found) == value


@pytest.mark.parametrize("path", RETRIES, ids=lambda path: path.stem)
async def test_retry(path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    case: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    request, expected = case["request"], case["expected"]
    left = list(case["responses"])
    waits: list[float] = []

    def handler(sent: httpx.Request) -> httpx.Response:
        answer = left.pop(0)
        return httpx.Response(answer["status"], headers=answer["headers"], content=answer["body"])

    async def sleep(seconds: float) -> None:
        waits.append(seconds * 1000)

    monkeypatch.setattr("quantstratum_flow.http.asyncio.sleep", sleep)
    async with FlowClient(
        "qsk_example_not_a_real_key", transport=httpx.MockTransport(handler)
    ) as flow:
        read = call(flow, request["path"], request["query"])
        if expected["result"] == "error":
            with pytest.raises(ApiError) as caught:
                await read
            assert (caught.value.status, caught.value.code) == (
                expected["status"],
                expected["code"],
            )
        else:
            check(await read, expected)
    assert len(case["responses"]) - len(left) == expected["attempts"]
    assert len(waits) == len(expected["waits_ms"])
    assert all(wait >= least for wait, least in zip(waits, expected["waits_ms"], strict=True))
