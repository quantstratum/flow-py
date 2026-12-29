"""Strict reading of JSON. Unknown fields are ignored; a missing or wrong one is an error."""

import json
import re
from decimal import Decimal
from typing import TYPE_CHECKING

from .errors import ProtocolError

if TYPE_CHECKING:
    from collections.abc import Callable

MAX_INTEGER = 2**53 - 1
MAX_DIGITS = 38
_DECIMAL = re.compile(r"-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?")


def _refuse_constant(name: str) -> object:
    raise ValueError(f"{name} is not JSON")


def decode_json(body: bytes) -> object:
    """Decode JSON. A fraction outside a string becomes a Decimal, never a float."""
    try:
        decoded: object = json.loads(body, parse_float=Decimal, parse_constant=_refuse_constant)
    except (ValueError, RecursionError) as error:
        raise ProtocolError("the answer is not valid JSON", retryable=True) from error
    return decoded


class Fields:
    """The fields of one JSON object, with its path for the messages."""

    __slots__ = ("_path", "_values")

    def __init__(self, value: object, path: str) -> None:
        if not isinstance(value, dict):
            raise ProtocolError(f"{path} is not an object")
        self._values: dict[str, object] = value
        self._path = path

    def _get(self, name: str) -> object:
        if name not in self._values:
            raise ProtocolError(f"{self._path}.{name} is missing")
        return self._values[name]

    def _wrong(self, name: str, wanted: str) -> ProtocolError:
        return ProtocolError(f"{self._path}.{name} is not {wanted}")

    def text(self, name: str) -> str:
        value = self._get(name)
        if not isinstance(value, str):
            raise self._wrong(name, "a string")
        return value

    def text_or_none(self, name: str) -> str | None:
        return None if self._get(name) is None else self.text(name)

    def boolean(self, name: str) -> bool:
        value = self._get(name)
        if not isinstance(value, bool):
            raise self._wrong(name, "a boolean")
        return value

    def integer(self, name: str) -> int:
        value = self._get(name)
        if type(value) is not int or not 0 <= value <= MAX_INTEGER:
            raise self._wrong(name, "an integer from 0 to 2^53 - 1")
        return value

    def integer_or_none(self, name: str) -> int | None:
        return None if self._get(name) is None else self.integer(name)

    def decimal(self, name: str) -> Decimal:
        value = self._get(name)
        if (
            not isinstance(value, str)
            or _DECIMAL.fullmatch(value) is None
            or sum(map(str.isdigit, value)) > MAX_DIGITS
        ):
            raise self._wrong(name, f"a decimal string of at most {MAX_DIGITS} digits")
        number = Decimal(value)
        return number.copy_abs() if number.is_zero() else number

    def decimal_or_none(self, name: str) -> Decimal | None:
        return None if self._get(name) is None else self.decimal(name)

    def child(self, name: str) -> "Fields":
        return Fields(self._get(name), f"{self._path}.{name}")

    def child_or_none(self, name: str) -> "Fields | None":
        return None if self._get(name) is None else self.child(name)

    def rows[T](self, name: str, read: "Callable[[Fields], T]") -> tuple[T, ...]:
        value = self._get(name)
        if not isinstance(value, list):
            raise self._wrong(name, "a list")
        path = f"{self._path}.{name}"
        return tuple(read(Fields(row, f"{path}.{index}")) for index, row in enumerate(value))

    def rows_if_there[T](self, name: str, read: "Callable[[Fields], T]") -> tuple[T, ...] | None:
        return self.rows(name, read) if name in self._values else None

    def text_map(self, name: str) -> dict[str, str]:
        fields = self.child(name)
        return {key: fields.text(key) for key in fields._values}

    def raw_map(self, name: str) -> dict[str, object]:
        return self.child(name)._values
