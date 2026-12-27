"""Market keys such as ETH, xyz:NVDA and spot:HYPE-USDC."""

from dataclasses import dataclass
from urllib.parse import quote


@dataclass(frozen=True, slots=True)
class MarketKey:
    """A key exactly as the catalog gives it. The case matters and is never changed."""

    value: str

    def __post_init__(self) -> None:
        if (
            not self.value
            or self.value in {".", ".."}
            or not self.value.isprintable()
            or any(character.isspace() for character in self.value)
        ):
            raise ValueError(f"not a market key: {self.value!r}")

    def __str__(self) -> str:
        return self.value

    @property
    def path_segment(self) -> str:
        """The key encoded as one segment of a path."""
        return quote(self.value, safe="")
