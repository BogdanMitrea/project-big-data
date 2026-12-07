"""Source abstraction: anything that yields canonical market events."""
from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Iterator


class MarketEventSource(ABC):
    name: str

    @abstractmethod
    def events(self) -> Iterator[dict]:
        """Yield canonical market events (see schemas/market_event.schema.json)."""
