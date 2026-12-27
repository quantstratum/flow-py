"""Iteration over pages with an opaque cursor."""

from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from dataclasses import dataclass

from .errors import ProtocolError


@dataclass(frozen=True, slots=True)
class Page[T]:
    """One page. The last one has no next cursor. An empty page can have one."""

    items: Sequence[T]
    next_cursor: str | None


async def iterate[T](fetch: Callable[[str | None], Awaitable[Page[T]]]) -> AsyncIterator[Page[T]]:
    """Yield whole pages, so that the caller can read what each one says of its coverage."""
    seen: set[str] = set()
    cursor: str | None = None
    while True:
        page = await fetch(cursor)
        yield page
        cursor = page.next_cursor
        if cursor is None:
            return
        if cursor in seen:
            raise ProtocolError("the service repeated a cursor")
        seen.add(cursor)
