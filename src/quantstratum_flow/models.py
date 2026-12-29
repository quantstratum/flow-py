"""What the service answers.

Text such as a side, a kind or a reason is kept as it came, since new values can be added.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal
from typing import Self

from ._decode import Fields
from .errors import Limits


@dataclass(frozen=True, slots=True)
class Meta:
    """Origin of an answer. `calculation` is None for observed data."""

    request_id: str
    generated_ms: int
    source: str
    calculation: str | None

    @classmethod
    def read(cls, f: Fields) -> Self:
        return cls(
            f.text("request_id"),
            f.integer("generated_ms"),
            f.text("source"),
            f.text_or_none("calculation"),
        )


@dataclass(frozen=True, slots=True)
class Window:
    """The times t with from_ms <= t < to_ms."""

    from_ms: int
    to_ms: int

    def __contains__(self, ms: int) -> bool:
        return self.from_ms <= ms < self.to_ms

    @classmethod
    def read(cls, f: Fields) -> Self:
        return cls(f.integer("from_ms"), f.integer("to_ms"))


@dataclass(frozen=True, slots=True)
class Gap:
    """A part [from_ms, to_ms) of the window without data. It is never a zero."""

    from_ms: int
    to_ms: int
    reason: str

    @classmethod
    def read(cls, f: Fields) -> Self:
        return cls(f.integer("from_ms"), f.integer("to_ms"), f.text("reason"))


@dataclass(frozen=True, slots=True)
class Unexamined:
    """A kind of event that Flow did not look for in the part [from_ms, to_ms) of the window.

    `reason` is such as not_applied or no_level. Other values can be added.
    """

    kind: str
    from_ms: int
    to_ms: int
    reason: str

    @classmethod
    def read(cls, f: Fields) -> Self:
        return cls(f.text("kind"), f.integer("from_ms"), f.integer("to_ms"), f.text("reason"))


@dataclass(frozen=True, slots=True)
class Coverage:
    """What is missing. No rows and complete is a quiet market; no rows and a gap is not known.

    `not_examined` comes only in the events of one market: the kinds that Flow did not look for,
    also when `complete` is true. Empty is that it looked for all. None is that it does not say.
    """

    dataset: str
    complete: bool
    through_ms: int | None
    gaps: tuple[Gap, ...]
    not_examined: tuple[Unexamined, ...] | None = None

    @classmethod
    def read(cls, f: Fields) -> Self:
        return cls(
            f.text("dataset"),
            f.boolean("complete"),
            f.integer_or_none("through_ms"),
            f.rows("gaps", Gap.read),
            f.rows_if_there("not_examined", Unexamined.read),
        )


@dataclass(frozen=True, slots=True)
class Market:
    """One market of the catalog. `dex` is empty for the main list of the venue."""

    market: str
    kind: str
    dex: str
    base: str
    quote: str
    size_decimals: int
    delisted: bool

    @classmethod
    def read(cls, f: Fields) -> Self:
        return cls(
            f.text("market"),
            f.text("kind"),
            f.text("dex"),
            f.text("base"),
            f.text("quote"),
            f.integer("size_decimals"),
            f.boolean("delisted"),
        )


@dataclass(frozen=True, slots=True)
class Trade:
    """One print. `side` is what the venue publishes and does not say who took liquidity."""

    event_ms: int
    received_ms: int
    trade_id: int
    side: str
    price: Decimal
    size: Decimal

    @classmethod
    def read(cls, f: Fields) -> Self:
        return cls(
            f.integer("event_ms"),
            f.integer("received_ms"),
            f.integer("trade_id"),
            f.text("side"),
            f.decimal("price"),
            f.decimal("size"),
        )


@dataclass(frozen=True, slots=True)
class Level:
    """One level of a book. `orders` is None when it was not kept."""

    price: Decimal
    size: Decimal
    orders: int | None

    @classmethod
    def read(cls, f: Fields) -> Self:
        return cls(f.decimal("price"), f.decimal("size"), f.integer_or_none("orders"))


@dataclass(frozen=True, slots=True)
class Book:
    """One recorded book. Two of them do not say what happened in between."""

    event_ms: int
    received_ms: int
    bids: tuple[Level, ...]
    asks: tuple[Level, ...]

    @classmethod
    def read(cls, f: Fields) -> Self:
        return cls(
            f.integer("event_ms"),
            f.integer("received_ms"),
            f.rows("bids", Level.read),
            f.rows("asks", Level.read),
        )


@dataclass(frozen=True, slots=True)
class Context:
    """One sample. A measure that is None has its reason in `unavailable`. A zero was observed."""

    received_ms: int
    mark: Decimal | None
    oracle: Decimal | None
    open_interest: Decimal | None
    funding_hourly: Decimal | None
    volume_24h: Decimal | None
    unavailable: Mapping[str, str]

    @classmethod
    def read(cls, f: Fields) -> Self:
        return cls(
            f.integer("received_ms"),
            f.decimal_or_none("mark"),
            f.decimal_or_none("oracle"),
            f.decimal_or_none("open_interest"),
            f.decimal_or_none("funding_hourly"),
            f.decimal_or_none("volume_24h"),
            f.text_map("unavailable"),
        )


@dataclass(frozen=True, slots=True)
class Candle:
    """One candle [open_ms, close_ms). `partial` says that a part was not recorded."""

    open_ms: int
    close_ms: int
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal
    volume_quote: Decimal
    trades: int
    partial: bool

    @classmethod
    def read(cls, f: Fields) -> Self:
        return cls(
            f.integer("open_ms"),
            f.integer("close_ms"),
            f.decimal("open"),
            f.decimal("high"),
            f.decimal("low"),
            f.decimal("close"),
            f.decimal("volume"),
            f.decimal("volume_quote"),
            f.integer("trades"),
            f.boolean("partial"),
        )


@dataclass(frozen=True, slots=True)
class Funding:
    """One settlement. The rate is a fraction for one hour: 0.0000125 is 0.00125%."""

    event_ms: int
    rate_hourly: Decimal
    premium: Decimal | None

    @classmethod
    def read(cls, f: Fields) -> Self:
        return cls(f.integer("event_ms"), f.decimal("rate_hourly"), f.decimal_or_none("premium"))


@dataclass(frozen=True, slots=True)
class Event:
    """One event found by a rule. Before `known_ms` nobody could know it.

    A value of `metrics` is a decimal or a word, such as buy in reported_side. Use `Decimal` only on
    a measure that you know.
    """

    id: str
    market: str
    kind: str
    rule: str
    state: str
    start_ms: int
    end_ms: int
    known_ms: int
    parameters: Mapping[str, str]
    metrics: Mapping[str, str]

    @classmethod
    def read(cls, f: Fields) -> Self:
        return cls(
            f.text("id"),
            f.text("market"),
            f.text("kind"),
            f.text("rule"),
            f.text("state"),
            f.integer("start_ms"),
            f.integer("end_ms"),
            f.integer("known_ms"),
            f.text_map("parameters"),
            f.text_map("metrics"),
        )


@dataclass(frozen=True, slots=True)
class MarketList:
    """The catalog. `catalog_ms` is the time of the list of the venue."""

    meta: Meta
    catalog_ms: int
    markets: tuple[Market, ...]
    limits: Limits


@dataclass(frozen=True, slots=True)
class CoverageReport:
    """What Flow recorded of one market: trades, book and contexts.

    Candles, funding and events say theirs in their own answer.
    """

    meta: Meta
    market: str
    window: Window
    datasets: tuple[Coverage, ...]
    limits: Limits


@dataclass(frozen=True, slots=True)
class EventAnswer:
    """One event with its origin."""

    meta: Meta
    event: Event
    limits: Limits


@dataclass(frozen=True, slots=True)
class Page[T]:
    """One page of a list. Only `next_cursor` None is the end: a page can have no rows.

    `coverage` is of the whole window in every page. Rows inside a gap are real, but there can
    be more. `market` is None in a list of events. `withheld` is only for events: how many of this
    page a data quality decision holds back.
    """

    meta: Meta
    market: str | None
    window: Window
    coverage: Coverage
    rows: tuple[T, ...]
    next_cursor: str | None
    withheld: int | None
    limits: Limits
