"""Runs the shared fixtures. The format is a proposal until Flow publishes its contract."""

import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from quantstratum_flow import ApiError, ApiKey, HttpClient, ProtocolError, RetryPolicy
from quantstratum_flow.numbers import decode_json

CASES = sorted((Path(__file__).parent / "fixtures").rglob("*.json"))


def test_there_are_fixtures() -> None:
    assert CASES


@pytest.mark.parametrize("path", CASES, ids=lambda path: path.stem)
async def test_fixture(path: Path) -> None:
    case: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    wanted, answer, expected = case["request"], case["response"], case["expected"]
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(
            answer["status"], headers=answer["headers"], content=answer["body"].encode()
        )

    async with HttpClient(
        "https://flow.test",
        ApiKey("fixture-key"),
        retry=RetryPolicy(attempts=1),
        transport=httpx.MockTransport(handler),
    ) as http:
        if expected["outcome"] == "result":
            assert await http.get(wanted["path"], wanted["query"]) == decode_json(
                answer["body"].encode()
            )
        elif expected["outcome"] == "protocol_error":
            with pytest.raises(ProtocolError):
                await http.get(wanted["path"], wanted["query"])
        elif expected["outcome"] == "api_error":
            with pytest.raises(ApiError) as caught:
                await http.get(wanted["path"], wanted["query"])
            assert caught.value.status == answer["status"]
            assert caught.value.retryable is expected["retryable"]
            assert caught.value.retry_after_s == expected["retry_after_s"]
        else:
            pytest.fail(f"unknown outcome {expected['outcome']!r}")
    assert len(seen) == 1
    assert seen[0].method == wanted["method"]
    assert seen[0].url.raw_path.partition(b"?")[0].decode() == wanted["path"]
    assert dict(seen[0].url.params) == wanted["query"]
