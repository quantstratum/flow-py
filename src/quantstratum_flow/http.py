"""HTTP reads with a deadline, bounded retries and a key that is never shown."""

import asyncio
import random
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from types import TracebackType
from typing import Self

import httpx

from .errors import ApiError, DeadlineExceededError, ProtocolError, TransportError
from .numbers import decode_json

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

    attempts: int = 3
    base_s: float = 0.25
    cap_s: float = 5.0

    def __post_init__(self) -> None:
        if self.attempts < 1 or self.base_s < 0 or self.cap_s < 0:
            raise ValueError("a retry policy needs one attempt or more and waits of zero or more")

    def wait_s(self, attempt: int) -> float:
        """A random wait after the attempt with this number, counted from 1."""
        return random.uniform(0, min(self.cap_s, self.base_s * 2 ** (attempt - 1)))


def _retry_after(value: str | None) -> float | None:
    if value is None:
        return None
    text = value.strip()
    if re.fullmatch(r"[0-9]{1,9}", text):
        return float(text)
    try:
        moment = parsedate_to_datetime(text)
    except ValueError:
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)
    return max(0.0, (moment - datetime.now(UTC)).total_seconds())


class HttpClient:
    """GET requests to one base address. Cancel the task to cancel a read."""

    def __init__(
        self,
        base_url: str,
        key: ApiKey,
        *,
        deadline_s: float = 30.0,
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

    async def get(self, path: str, params: Mapping[str, str] | None = None) -> object:
        """Read one JSON answer. The deadline covers every attempt and wait."""
        if not path.startswith("/") or path.startswith("//") or "?" in path or "#" in path:
            raise ValueError("the path must start with one slash and have no query")
        try:
            async with asyncio.timeout(self._deadline_s):
                return await self._attempts(path, params)
        except TimeoutError as error:
            raise DeadlineExceededError(f"no answer within {self._deadline_s} s") from error

    async def _attempts(self, path: str, params: Mapping[str, str] | None) -> object:
        loop = asyncio.get_running_loop()
        end = loop.time() + self._deadline_s
        attempt = 1
        while True:
            failure: ApiError | TransportError
            try:
                return await self._once(path, params)
            except ApiError as error:
                if not error.retryable:
                    raise
                failure = error
            except TransportError as error:
                failure = error
            if attempt >= self._retry.attempts:
                raise failure
            wait = self._retry.wait_s(attempt)
            if isinstance(failure, ApiError) and failure.retry_after_s is not None:
                wait = max(wait, failure.retry_after_s)
            # The caller learns the real reason now instead of a deadline later.
            if loop.time() + wait >= end:
                raise failure
            await asyncio.sleep(wait)
            attempt += 1

    async def _once(self, path: str, params: Mapping[str, str] | None) -> object:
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
            raise ApiError(
                response.status_code,
                retryable=response.status_code in _RETRYABLE,
                retry_after_s=_retry_after(response.headers.get("Retry-After")),
                body=bytes(body),
            )
        return decode_json(bytes(body))
