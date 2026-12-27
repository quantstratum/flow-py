"""Exact numbers. JSON carries a decimal as a string."""

import json
import re
from decimal import Decimal

from .errors import ProtocolError

_DECIMAL = re.compile(r"-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?")


def parse_decimal(value: object, field: str) -> Decimal:
    """Read a decimal string and keep its scale. A JSON number is refused."""
    if not isinstance(value, str) or _DECIMAL.fullmatch(value) is None:
        raise ProtocolError(f"{field} is not a decimal string: {value!r}")
    number = Decimal(value)
    return number.copy_abs() if number.is_zero() else number


def format_decimal(value: Decimal) -> str:
    """Write a decimal without an exponent or a negative zero."""
    if not isinstance(value, Decimal):
        raise TypeError("value must be a Decimal")
    if not value.is_finite():
        raise ValueError("value must be finite")
    return format(value.copy_abs() if value.is_zero() else value, "f")


def _refuse_constant(name: str) -> object:
    raise ValueError(f"{name} is not JSON")


def decode_json(body: bytes) -> object:
    """Decode JSON. A fraction outside a string becomes a Decimal, never a float."""
    try:
        decoded: object = json.loads(body, parse_float=Decimal, parse_constant=_refuse_constant)
    except (ValueError, RecursionError) as error:
        raise ProtocolError("the answer is not valid JSON") from error
    return decoded
