"""UTC milliseconds and half open windows."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_MILLISECOND = timedelta(milliseconds=1)


def from_datetime(moment: datetime) -> int:
    """Whole UTC milliseconds, rounded down. A datetime without a zone is refused."""
    if moment.utcoffset() is None:
        raise ValueError("the datetime needs a time zone")
    return (moment - _EPOCH) // _MILLISECOND


def to_datetime(ms: int) -> datetime:
    """The UTC datetime of a time in milliseconds."""
    return _EPOCH + ms * _MILLISECOND


@dataclass(frozen=True, slots=True)
class Window:
    """The times t with from_ms <= t < to_ms."""

    from_ms: int
    to_ms: int

    def __post_init__(self) -> None:
        for name, value in (("from_ms", self.from_ms), ("to_ms", self.to_ms)):
            if type(value) is not int or value < 0:
                raise ValueError(f"{name} must be a whole number of milliseconds: {value!r}")
        if self.from_ms >= self.to_ms:
            raise ValueError("from_ms must be before to_ms")

    def __contains__(self, ms: int) -> bool:
        return self.from_ms <= ms < self.to_ms
