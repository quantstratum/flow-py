"""Errors of the client. No message holds a key."""


class FlowError(Exception):
    """Root of every failure raised by this package."""


class TransportError(FlowError):
    """The request got no complete answer."""


class DeadlineExceededError(TransportError):
    """The total time of the call, retries included, ran out."""


class ProtocolError(FlowError):
    """The answer does not follow the contract."""


class ApiError(FlowError):
    """The service answered with a status other than 200."""

    def __init__(
        self, status: int, *, retryable: bool, retry_after_s: float | None, body: bytes
    ) -> None:
        super().__init__(f"flow answered with status {status}")
        self.status = status
        self.retryable = retryable
        self.retry_after_s = retry_after_s
        self.body = body
