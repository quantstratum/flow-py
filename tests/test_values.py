from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal, localcontext

import pytest

from quantstratum_flow import (
    MarketKey,
    Page,
    ProtocolError,
    Window,
    format_decimal,
    from_datetime,
    iterate,
    parse_decimal,
    to_datetime,
)
from quantstratum_flow.numbers import decode_json


@pytest.mark.parametrize(
    "text", ["0", "605.90", "-0.0001", "123456789012345678901234567890.123456789"]
)
def test_a_decimal_keeps_every_digit_at_any_context_precision(text: str) -> None:
    with localcontext() as context:
        context.prec = 3
        assert format_decimal(parse_decimal(text, "size")) == text


@pytest.mark.parametrize(
    "value",
    [
        1,
        1.5,
        True,
        None,
        Decimal(1),
        "",
        " 1",
        "1\n",
        "+1",
        "01",
        ".5",
        "1.",
        "1e3",
        "NaN",
        "\u0661",
    ],
)
def test_anything_but_a_plain_decimal_string_is_refused(value: object) -> None:
    with pytest.raises(ProtocolError, match="size"):
        parse_decimal(value, "size")


def test_negative_zero_becomes_zero_and_an_exponent_is_written_out() -> None:
    assert format_decimal(parse_decimal("-0.00", "size")) == "0.00"
    assert format_decimal(Decimal("1E+3")) == "1000"
    with pytest.raises(ValueError, match="finite"):
        format_decimal(Decimal("NaN"))


def test_json_never_gives_a_float() -> None:
    assert decode_json(b'{"a": 0.1, "b": 2}') == {"a": Decimal("0.1"), "b": 2}
    for body in (b"NaN", b"{", b"\xff", b"[" * 200_000):
        with pytest.raises(ProtocolError):
            decode_json(body)


@pytest.mark.parametrize(
    ("key", "segment"),
    [
        ("ETH", "ETH"),
        ("xyz:NVDA", "xyz%3ANVDA"),
        ("spot:HYPE-USDC", "spot%3AHYPE-USDC"),
        ("a/b", "a%2Fb"),
    ],
)
def test_a_market_key_keeps_its_case_and_is_one_segment(key: str, segment: str) -> None:
    assert str(MarketKey(key)) == key
    assert MarketKey(key).path_segment == segment


def test_market_keys_differ_by_case() -> None:
    assert MarketKey("kPEPE") != MarketKey("KPEPE")


@pytest.mark.parametrize("key", ["", " ETH", "E TH", "ETH\n", ".", ".."])
def test_a_broken_market_key_is_refused(key: str) -> None:
    with pytest.raises(ValueError, match="market key"):
        MarketKey(key)


def test_a_window_holds_its_start_and_not_its_end() -> None:
    window = Window(1_000, 2_000)
    assert 1_000 in window
    assert 1_999 in window
    assert 2_000 not in window


@pytest.mark.parametrize(("start", "end"), [(2, 2), (3, 2), (-1, 2), (True, 2), (0, 1.5)])
def test_a_broken_window_is_refused(start: int, end: int) -> None:
    with pytest.raises(ValueError, match="_ms"):
        Window(start, end)


def test_times_are_utc_milliseconds() -> None:
    moment = datetime(2026, 12, 27, 13, 0, 0, 1_999, tzinfo=timezone(timedelta(hours=1)))
    ms = from_datetime(moment)
    assert to_datetime(ms) == datetime(2026, 12, 27, 12, 0, 0, 1_000, tzinfo=UTC)
    with pytest.raises(ValueError, match="zone"):
        from_datetime(moment.replace(tzinfo=None))


async def test_pages_continue_after_an_empty_one() -> None:
    pages = {None: Page([1], "a"), "a": Page[int]([], "b"), "b": Page([2], None)}

    async def fetch(cursor: str | None) -> Page[int]:
        return pages[cursor]

    assert [list(page.items) async for page in iterate(fetch)] == [[1], [], [2]]


async def test_a_repeated_cursor_stops_the_iteration() -> None:
    async def fetch(cursor: str | None) -> Page[int]:
        return Page([1], "same")

    with pytest.raises(ProtocolError, match="cursor"):
        async for _ in iterate(fetch):
            pass
