"""UTC milliseconds."""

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
