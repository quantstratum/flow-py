"""Errors of the client. No message holds a key."""

from collections.abc import Mapping
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Limits:
    """What the headers say of the limits of the key. None when a header is absent."""

    rate_limit: int | None = None
    rate_remaining: int | None = None
    rate_reset_s: int | None = None
    quota_limit: int | None = None
    quota_remaining: int | None = None
    quota_reset_ms: int | None = None


class FlowError(Exception):
    """Root of every failure raised by this package."""


class TransportError(FlowError):
    """The request got no complete answer."""


class DeadlineExceededError(TransportError):
    """The total time of the call, retries included, ran out."""


class ProtocolError(FlowError):
    """A correct status with an answer that does not follow the contract. Never an empty list."""

    def __init__(self, message: str, *, retryable: bool = False) -> None:
        super().__init__(message)
        self.retryable = retryable


class StreamError(FlowError):
    """The service refused one request of a stream. A new `code` arrives as it came."""

    def __init__(
        self,
        *,
        code: str,
        message: str,
        retryable: bool,
        retry_after_ms: int | None,
        details: Mapping[str, object],
    ) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
        self.retryable = retryable
        self.retry_after_ms = retry_after_ms
        self.details = details


class StreamClosedError(FlowError):
    """The service closed the stream for good: 4401 is a key that is not valid any more."""

    def __init__(self, code: int) -> None:
        super().__init__(f"the service closed the stream with {code}")
        self.code = code


class ApiError(FlowError):
    """The service refused the request or failed.

    `code` is None when the body is not an error of Flow, for example from a proxy. A code that
    this version does not know arrives as it came.
    """

    def __init__(
        self,
        status: int,
        *,
        code: str | None,
        message: str,
        retryable: bool,
        retry_after_ms: int | None,
        details: Mapping[str, object],
        request_id: str | None,
        limits: Limits,
    ) -> None:
        super().__init__(f"{status} {code or 'without a code'}: {message}")
        self.status = status
        self.code = code
        self.message = message
        self.retryable = retryable
        self.retry_after_ms = retry_after_ms
        self.details = details
        self.request_id = request_id
        self.limits = limits
