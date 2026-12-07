"""Historical replay: turns normalized historical bars into canonical market events.

Replay speed (publication rate) and event time are independent: ``event_timestamp`` is the
original observation time; ``ingestion_timestamp`` is stamped when the event is emitted.
This is SIMULATED replay of historical data, not live exchange activity.
"""
from __future__ import annotations

from typing import Iterator

import pandas as pd

from market_pipeline.common.time_utils import to_iso, utc_now
from market_pipeline.sources.base import MarketEventSource

SOURCE_NAME = "historical_replay"
# The synthetic sample gets its own source name and id prefix so it can never be confused with real bars.
SYNTHETIC = {"source_name": "synthetic_replay", "id_prefix": "synth"}
EVENT_TYPE = "price_bar"


def event_id_for(symbol: str, timestamp: pd.Timestamp, prefix: str = "hist") -> str:
    """Stable id per source observation: identical across replays of the same dataset."""
    return f"{prefix}-{symbol}-{timestamp.strftime('%Y%m%dT%H%M%SZ')}"


class ReplaySource(MarketEventSource):
    name = SOURCE_NAME

    def __init__(self, df: pd.DataFrame, symbols: list[str] | None = None, max_events: int | None = None,
                 source_name: str = SOURCE_NAME, id_prefix: str = "hist"):
        self.source_name, self.id_prefix = source_name, id_prefix
        if symbols:
            df = df[df["symbol"].isin([s.upper() for s in symbols])]
        # Deterministic order: event time, then symbol.
        self._df = df.sort_values(["timestamp", "symbol"], kind="mergesort").reset_index(drop=True)
        if max_events is not None:
            self._df = self._df.head(max_events)

    def __len__(self) -> int:
        return len(self._df)

    def events(self) -> Iterator[dict]:
        for row in self._df.itertuples(index=False):
            ts = pd.Timestamp(row.timestamp)
            yield {
                "event_id": event_id_for(row.symbol, ts, self.id_prefix),
                "symbol": row.symbol,
                "event_timestamp": to_iso(ts.to_pydatetime()),
                "ingestion_timestamp": to_iso(utc_now()),
                "source": self.source_name,
                "event_type": EVENT_TYPE,
                "price": float(row.close),
                "volume": float(row.volume),
                "open": float(row.open),
                "high": float(row.high),
                "low": float(row.low),
            }
