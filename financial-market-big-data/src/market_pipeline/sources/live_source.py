"""Delayed "live" source: polls Yahoo Finance (via yfinance) for recent 1-minute bars.

Honesty notes
  * Yahoo intraday data is DELAYED (typically ~15 minutes) and unofficial; it can be rate-limited
    or change without notice. Events are labelled source="yahoo_intraday_delayed".
  * Outside US trading hours no new bars appear; the optional backfill replays the most recent
    bars of the last session so a demo still has data.
  * 1-minute bars are a different interval than the daily replay, so they are published to a
    separate topic and processed by a separate streaming instance (own state, own Redis DB).
"""
from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone
from typing import Callable, Iterator

import pandas as pd

from market_pipeline.common.logging import get_logger
from market_pipeline.common.time_utils import to_iso, utc_now
from market_pipeline.sources.base import MarketEventSource

log = get_logger(__name__)

SOURCE_NAME = "yahoo_intraday_delayed"
BAR_SECONDS = 60

Fetcher = Callable[[list[str], str], pd.DataFrame]


def yfinance_fetch(symbols: list[str], period: str) -> pd.DataFrame:
    """Return long-format 1m bars: timestamp(UTC), symbol, open, high, low, close, volume."""
    import yfinance as yf

    raw = yf.download(symbols, period=period, interval="1m", group_by="ticker", progress=False,
                      threads=False, auto_adjust=True)
    return to_long(raw, symbols)


def to_long(raw: pd.DataFrame, symbols: list[str]) -> pd.DataFrame:
    cols = ["timestamp", "symbol", "open", "high", "low", "close", "volume"]
    if raw is None or raw.empty:
        return pd.DataFrame(columns=cols)
    frames = []
    for sym in symbols:
        if isinstance(raw.columns, pd.MultiIndex):
            if sym not in raw.columns.get_level_values(0):
                continue
            part = raw[sym]
        else:
            part = raw
        part = part.rename(columns=str.lower).dropna(subset=["close"])
        if part.empty:
            continue
        idx = pd.DatetimeIndex(part.index)
        idx = idx.tz_localize("UTC") if idx.tz is None else idx.tz_convert("UTC")
        frames.append(pd.DataFrame({"timestamp": idx, "symbol": sym.upper(), "open": part["open"].values,
                                    "high": part["high"].values, "low": part["low"].values,
                                    "close": part["close"].values, "volume": part["volume"].values}))
    return pd.concat(frames, ignore_index=True)[cols] if frames else pd.DataFrame(columns=cols)


def bar_to_event(row, ingestion: datetime) -> dict:
    ts = pd.Timestamp(row.timestamp)
    return {
        "event_id": f"yf1m-{row.symbol}-{ts.strftime('%Y%m%dT%H%M%SZ')}",
        "symbol": row.symbol,
        "event_timestamp": to_iso(ts.to_pydatetime()),
        "ingestion_timestamp": to_iso(ingestion),
        "source": SOURCE_NAME,
        "event_type": "price_bar",
        "price": float(row.close),
        "volume": float(row.volume),
        "open": float(row.open), "high": float(row.high), "low": float(row.low),
    }


class LiveYahooSource(MarketEventSource):
    name = SOURCE_NAME

    def __init__(self, symbols: list[str], poll_seconds: float = 60.0, backfill_bars: int = 0,
                 fetcher: Fetcher = yfinance_fetch, clock: Callable[[], datetime] = utc_now,
                 sleep: Callable[[float], None] = time.sleep):
        self.symbols = [s.upper() for s in symbols]
        self.poll_seconds = poll_seconds
        self.backfill_bars = backfill_bars
        self._fetch, self._clock, self._sleep = fetcher, clock, sleep
        self._last_seen: dict[str, pd.Timestamp] = {}
        self._first = True

    def poll_once(self) -> list[dict]:
        """Fetch and return only new, complete bars (sorted by time, then symbol)."""
        period = "5d" if self._first and self.backfill_bars else "1d"
        try:
            df = self._fetch(self.symbols, period)
        except Exception as exc:  # provider failure must not kill the feed
            log.error("yahoo fetch failed", extra={"error": str(exc)})
            return []
        now = self._clock()
        if df.empty:
            # yfinance reports failures (e.g. rate limiting) by returning an empty frame, not by raising;
            # keep the start-up backfill for the next poll instead of consuming it.
            return []
        # a bar is complete once its minute has elapsed; drop invalid rows
        df = df[(df["timestamp"] + pd.Timedelta(seconds=BAR_SECONDS) <= pd.Timestamp(now))]
        df = df[(df["close"] > 0) & (df["volume"] >= 0)]
        out = []
        for sym, g in df.sort_values("timestamp").groupby("symbol"):
            if self._first and self.backfill_bars:
                g = g.tail(self.backfill_bars)
            elif self._first:
                g = g.tail(0)  # no backfill: only bars that appear from now on
                if len(df[df.symbol == sym]):
                    self._last_seen[sym] = df[df.symbol == sym]["timestamp"].max()
            last = self._last_seen.get(sym)
            if last is not None:
                g = g[g["timestamp"] > last]
            if len(g):
                self._last_seen[sym] = g["timestamp"].max()
                out += [bar_to_event(r, now) for r in g.itertuples(index=False)]
        self._first = False
        out.sort(key=lambda e: (e["event_timestamp"], e["symbol"]))
        return out

    def events(self) -> Iterator[dict]:
        while True:
            started = time.monotonic()
            batch = self.poll_once()
            log.info("live poll", extra={"new_bars": len(batch)})
            yield from batch
            self._sleep(max(0.0, self.poll_seconds - (time.monotonic() - started)))
