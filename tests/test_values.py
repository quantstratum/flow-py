from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal, localcontext

import pytest

from quantstratum_flow import ProtocolError, Window, from_datetime, to_datetime
from quantstratum_flow._decode import Fields, decode_json


@pytest.mark.parametrize(
    "text", ["0", "605.90", "-0.0001", "123456789012345678.000000000000000001"]
)
def test_a_decimal_keeps_every_digit_at_any_context_precision(text: str) -> None:
    with localcontext() as context:
        context.prec = 3
        assert format(Fields({"size": text}, "row").decimal("size"), "f") == text


@pytest.mark.parametrize(
    "value",
    [1, 1.5, True, None, "", " 1", "1\n", "+1", "01", ".5", "1.", "1e3", "NaN", "\u0661", "1" * 39],
)
def test_anything_but_a_plain_decimal_string_is_refused(value: object) -> None:
    with pytest.raises(ProtocolError, match=r"row\.size"):
        Fields({"size": value}, "row").decimal("size")


@pytest.mark.parametrize("value", [True, -1, 2**53, "1", None, Decimal("1.0")])
def test_anything_but_a_safe_integer_is_refused(value: object) -> None:
    with pytest.raises(ProtocolError, match="count"):
        Fields({"count": value}, "row").integer("count")


def test_a_missing_field_is_not_null() -> None:
    assert Fields({"mark": None}, "row").decimal_or_none("mark") is None
    with pytest.raises(ProtocolError, match="missing"):
        Fields({}, "row").decimal_or_none("mark")


def test_json_never_gives_a_float() -> None:
    assert decode_json(b'{"a": 0.1, "b": 2}') == {"a": Decimal("0.1"), "b": 2}
    for body in (b"NaN", b"{", b"\xff", b"[" * 200_000):
        with pytest.raises(ProtocolError):
            decode_json(body)


def test_a_window_holds_its_start_and_not_its_end() -> None:
    window = Window(1_000, 2_000)
    assert 1_000 in window
    assert 1_999 in window
    assert 2_000 not in window


def test_times_are_utc_milliseconds() -> None:
    moment = datetime(2026, 12, 27, 13, 0, 0, 1_999, tzinfo=timezone(timedelta(hours=1)))
    ms = from_datetime(moment)
    assert to_datetime(ms) == datetime(2026, 12, 27, 12, 0, 0, 1_000, tzinfo=UTC)
    with pytest.raises(ValueError, match="zone"):
        from_datetime(moment.replace(tzinfo=None))
