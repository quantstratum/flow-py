"""HTTP reads with a deadline, bounded retries and a key that is never shown."""

import asyncio
import random
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from types import TracebackType
from typing import Self

import httpx

from ._decode import Fields, decode_json
from .errors import ApiError, DeadlineExceededError, Limits, ProtocolError, TransportError

# Only for an answer that is not an error of Flow. Otherwise its body decides.
_RETRYABLE = frozenset({429, 502, 503, 504})
_LOOPBACK = frozenset({"localhost", "127.0.0.1", "::1"})
_KEY = re.compile(r"[\x21-\x7e]+")


class ApiKey:
    """A key. Its text form is always redacted."""

    __slots__ = ("_secret",)

    def __init__(self, secret: str) -> None:
        if _KEY.fullmatch(secret) is None:
            raise ValueError("the key must be visible ASCII without spaces")
        self._secret = secret

    def __repr__(self) -> str:
        return "ApiKey(redacted)"

    def header(self) -> str:
        """The value of the Authorization header."""
        return f"Bearer {self._secret}"


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """Attempts in total and the bounds of the random wait between them."""

    attempts: int = 4
    base_s: float = 0.5
    cap_s: float = 30.0

    def __post_init__(self) -> None:
        if self.attempts < 1 or self.base_s < 0 or self.cap_s < 0:
            raise ValueError("a retry policy needs one attempt or more and waits of zero or more")

    def wait_s(self, attempt: int) -> float:
        """A random wait after the attempt with this number, counted from 1."""
        return random.uniform(
            min(self.base_s, self.cap_s), min(self.cap_s, self.base_s * 2**attempt)
        )


def _retry_after_ms(value: str | None) -> int | None:
    if value is None:
        return None
    text = value.strip()
    if re.fullmatch(r"[0-9]{1,9}", text):
        return int(text) * 1000
    try:
        moment = parsedate_to_datetime(text)
    except ValueError:
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)
    return max(0, (moment - datetime.now(UTC)) // timedelta(milliseconds=1))


def _limits(headers: httpx.Headers) -> Limits:
    def number(name: str) -> int | None:
        text = headers.get(name, "")
        return int(text) if re.fullmatch(r"[0-9]{1,16}", text) else None

    return Limits(
        rate_limit=number("X-RateLimit-Limit"),
        rate_remaining=number("X-RateLimit-Remaining"),
        rate_reset_s=number("X-RateLimit-Reset"),
        quota_limit=number("X-Quota-Limit"),
        quota_remaining=number("X-Quota-Remaining"),
        quota_reset_ms=number("X-Quota-Reset-Ms"),
    )


def _api_error(status: int, headers: httpx.Headers, body: bytes) -> ApiError:
    header_ms = _retry_after_ms(headers.get("Retry-After"))
    try:
        answer = Fields(decode_json(body), "answer")
        error = answer.child("error")
        body_ms = error.integer_or_none("retry_after_ms")
        return ApiError(
            status,
            code=error.text("code"),
            message=error.text("message"),
            retryable=error.boolean("retryable"),
            retry_after_ms=header_ms if body_ms is None else body_ms,
            details=error.raw_map("details"),
            request_id=answer.text("request_id"),
            limits=_limits(headers),
        )
    except ProtocolError:
        return ApiError(
            status,
            code=None,
            message="the answer is not an error of Flow",
            retryable=status in _RETRYABLE,
            retry_after_ms=header_ms,
            details={},
            request_id=headers.get("X-Request-Id"),
            limits=_limits(headers),
        )


@dataclass(frozen=True, slots=True)
class Answer:
    """A correct answer, decoded but not read yet."""

    body: object
    limits: Limits


class HttpClient:
    """GET requests to one base address. Cancel the task to cancel a read."""

    def __init__(
        self,
        base_url: str,
        key: ApiKey,
        *,
        deadline_s: float = 60.0,
        retry: RetryPolicy | None = None,
        max_body_bytes: int = 32 * 1024 * 1024,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        url = httpx.URL(base_url)
        if url.scheme != "https" and not (url.scheme == "http" and url.host in _LOOPBACK):
            raise ValueError("the base address must use https")
        if url.userinfo or url.query or url.fragment:
            raise ValueError("the base address must have no user, query or fragment")
        if deadline_s <= 0 or max_body_bytes <= 0:
            raise ValueError("the deadline and the size limit must be positive")
        self._deadline_s = deadline_s
        self._retry = retry or RetryPolicy()
        self._max_body_bytes = max_body_bytes
        # A redirect is not followed: the key must not reach another host.
        self._client = httpx.AsyncClient(
            base_url=url,
            headers={"Authorization": key.header(), "Accept": "application/json"},
            timeout=deadline_s,
            follow_redirects=False,
            transport=transport,
        )

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        kind: type[BaseException] | None,
        error: BaseException | None,
        trace: TracebackType | None,
    ) -> None:
        await self.close()

    async def close(self) -> None:
        """Close the connections."""
        await self._client.aclose()

    async def get(self, path: str, params: Mapping[str, str] | None = None) -> Answer:
        """Read one JSON answer. The deadline covers every attempt and wait."""
        if not path.startswith("/") or path.startswith("//") or "?" in path or "#" in path:
            raise ValueError("the path must start with one slash and have no query")
        try:
            async with asyncio.timeout(self._deadline_s):
                return await self._attempts(path, params)
        except TimeoutError as error:
            raise DeadlineExceededError(f"no answer within {self._deadline_s} s") from error

    async def _attempts(self, path: str, params: Mapping[str, str] | None) -> Answer:
        loop = asyncio.get_running_loop()
        end = loop.time() + self._deadline_s
        attempt = 1
        while True:
            failure: ApiError | ProtocolError | TransportError
            try:
                return await self._once(path, params)
            except (ApiError, ProtocolError) as error:
                if not error.retryable:
                    raise
                failure = error
            except TransportError as error:
                failure = error
            if attempt >= self._retry.attempts:
                raise failure
            wait = self._retry.wait_s(attempt)
            if isinstance(failure, ApiError) and failure.retry_after_ms is not None:
                wait = failure.retry_after_ms / 1000
            # The caller learns the real reason now instead of a deadline later.
            if loop.time() + wait >= end:
                raise failure
            await asyncio.sleep(wait)
            attempt += 1

    async def _once(self, path: str, params: Mapping[str, str] | None) -> Answer:
        try:
            async with self._client.stream("GET", path, params=params) as response:
                body = bytearray()
                async for chunk in response.aiter_bytes():
                    body += chunk
                    if len(body) > self._max_body_bytes:
                        raise ProtocolError(f"the answer exceeds {self._max_body_bytes} bytes")
        except httpx.DecodingError as error:
            raise ProtocolError("the answer has a broken content encoding") from error
        except httpx.RequestError as error:
            raise TransportError(f"the request failed: {type(error).__name__}") from error
        if response.status_code != 200:
            raise _api_error(response.status_code, response.headers, bytes(body))
        return Answer(decode_json(bytes(body)), _limits(response.headers))
