"""Read only client for the QuantStratum Flow data API."""

from .client import BASE_URL, FlowClient, PagedRead
from .errors import (
    ApiError,
    DeadlineExceededError,
    FlowError,
    Limits,
    ProtocolError,
    TransportError,
)
from .http import ApiKey, RetryPolicy
from .models import (
    Book,
    Candle,
    Context,
    Coverage,
    CoverageReport,
    Event,
    EventAnswer,
    Funding,
    Gap,
    Level,
    Market,
    MarketList,
    Meta,
    Page,
    Trade,
    Window,
)
from .times import from_datetime, to_datetime

__all__ = [
    "BASE_URL",
    "ApiError",
    "ApiKey",
    "Book",
    "Candle",
    "Context",
    "Coverage",
    "CoverageReport",
    "DeadlineExceededError",
    "Event",
    "EventAnswer",
    "FlowClient",
    "FlowError",
    "Funding",
    "Gap",
    "Level",
    "Limits",
    "Market",
    "MarketList",
    "Meta",
    "Page",
    "PagedRead",
    "ProtocolError",
    "RetryPolicy",
    "Trade",
    "TransportError",
    "Window",
    "from_datetime",
    "to_datetime",
]
