"""Historical OHLCV data: download (yfinance), normalize, validate, persist, load.

Normalized frame columns: timestamp (UTC, tz-aware), symbol, open, high, low, close, volume.
Daily bars are stamped at 21:00 UTC (after the US close) so event time is deterministic and
independent of the machine's timezone. Non-trading days (weekends/holidays) have no rows;
they are never filled with zero or forward-filled prices.
"""
from __future__ import annotations

import os
import time
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path
from typing import Callable

import numpy as np
import pandas as pd

from market_pipeline.common.logging import get_logger

log = get_logger(__name__)

COLUMNS = ["timestamp", "symbol", "open", "high", "low", "close", "volume"]
BAR_CLOSE_HOUR_UTC = 21


@dataclass
class ValidationReport:
    input_rows: int = 0
    output_rows: int = 0
    reasons: dict[str, int] = field(default_factory=dict)

    def add(self, reason: str, n: int) -> None:
        if n:
            self.reasons[reason] = self.reasons.get(reason, 0) + int(n)

    @property
    def dropped(self) -> int:
        return self.input_rows - self.output_rows


def normalize(raw: pd.DataFrame, symbol: str | None = None) -> pd.DataFrame:
    """Map provider-specific columns (yfinance: Date/Open/Adj Close...) to the canonical names."""
    df = raw.copy()
    if isinstance(df.columns, pd.MultiIndex):  # yfinance may return (field, ticker) columns
        df.columns = [c[0] for c in df.columns]
    if not isinstance(df.index, pd.RangeIndex):
        df = df.reset_index()
    df.columns = [str(c).strip().lower().replace(" ", "_") for c in df.columns]
    rename = {"date": "timestamp", "datetime": "timestamp", "ticker": "symbol", "adj_close": "adj_close"}
    df = df.rename(columns=rename)
    if symbol is not None and "symbol" not in df.columns:
        df["symbol"] = symbol
    missing = [c for c in COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"Provider data is missing required fields: {missing}")
    ts = pd.to_datetime(df["timestamp"], errors="coerce", utc=True) if df["timestamp"].dt.tz is not None \
        else pd.to_datetime(df["timestamp"], errors="coerce")
    if ts.dt.tz is None:
        ts = ts.dt.tz_localize("UTC")
    # Daily bars carry midnight; move to the bar close so ordering/event-time is well defined.
    midnight = ts.dt.normalize() == ts
    ts = ts.where(~midnight, ts + pd.Timedelta(hours=BAR_CLOSE_HOUR_UTC))
    df["timestamp"] = ts.dt.tz_convert("UTC")
    df["symbol"] = df["symbol"].astype("string").str.strip().str.upper()
    for c in ("open", "high", "low", "close", "volume"):
        df[c] = pd.to_numeric(df[c], errors="coerce")
    return df[COLUMNS]


def validate(df: pd.DataFrame) -> tuple[pd.DataFrame, ValidationReport]:
    """Drop and count invalid rows (bad timestamp/symbol, non-positive prices, negative volume, duplicates)."""
    rep = ValidationReport(input_rows=len(df))
    ok = pd.Series(True, index=df.index)

    def reject(mask: pd.Series, reason: str) -> None:
        nonlocal ok
        m = mask & ok
        rep.add(reason, int(m.sum()))
        if m.any():
            log.warning("dropping invalid rows", extra={"reason": reason, "count": int(m.sum())})
        ok &= ~mask

    reject(df["timestamp"].isna(), "invalid_timestamp")
    reject(df["symbol"].isna() | (df["symbol"].fillna("") == ""), "empty_symbol")
    for c in ("open", "high", "low", "close"):
        reject(df[c].isna() | ~np.isfinite(df[c].astype(float)) | (df[c] <= 0), f"invalid_{c}")
    reject(df["volume"].isna() | ~np.isfinite(df["volume"].astype(float)) | (df["volume"] < 0), "invalid_volume")
    reject(df["high"] < df["low"], "high_below_low")
    clean = df[ok]
    dup = clean.duplicated(subset=["symbol", "timestamp"], keep="first")
    rep.add("duplicate", int(dup.sum()))
    if dup.any():
        log.warning("dropping duplicate rows", extra={"count": int(dup.sum())})
    clean = clean[~dup].sort_values(["timestamp", "symbol"], kind="mergesort").reset_index(drop=True)
    rep.output_rows = len(clean)
    return clean, rep


def save_dataset(df: pd.DataFrame, path: Path) -> None:
    """Write via a temporary file and an atomic rename, so a reader (a replay) never sees a half-written file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    df.to_parquet(tmp, index=False)
    os.replace(tmp, path)


def load_dataset(path: Path, symbols: list[str] | None = None) -> pd.DataFrame:
    if not path.exists():
        raise FileNotFoundError(
            f"Historical dataset not found at {path}. Run scripts/download_historical_data.py "
            "(online, once) or scripts/generate_test_data.py (offline sample)."
        )
    df = pd.read_parquet(path)
    if symbols:
        df = df[df["symbol"].isin([s.upper() for s in symbols])]
    return df.sort_values(["timestamp", "symbol"], kind="mergesort").reset_index(drop=True)


def fetch_daily(symbol: str, start: date, end: date, attempts: int = 3, retry_seconds: float = 2.0) -> pd.DataFrame:
    """Daily OHLCV for one symbol from Yahoo Finance (yfinance), start inclusive, end exclusive.
    Returns an empty frame (canonical columns) when Yahoo has nothing for the range."""
    import yfinance as yf  # imported lazily so offline runs never need the network stack

    for attempt in range(attempts):
        raw = yf.download(symbol, start=start.isoformat(), end=end.isoformat(), interval="1d",
                          auto_adjust=True, progress=False, threads=False)
        if raw is None or raw.empty:
            return pd.DataFrame(columns=COLUMNS)
        try:
            return normalize(raw, symbol=symbol)
        except ValueError:  # Yahoo sometimes answers the first request with a malformed frame: ask again
            if attempt == attempts - 1:
                raise
            log.warning("malformed Yahoo response, retrying", extra={"symbol": symbol, "attempt": attempt + 1})
            time.sleep(retry_seconds)
    raise AssertionError("unreachable")


def download_yfinance(symbols: list[str], years: int, end: date | None = None) -> pd.DataFrame:
    """Download daily OHLCV from Yahoo Finance via yfinance (no account/API key needed)."""
    end = end or date.today()
    start = end - timedelta(days=int(365.25 * years))
    frames = []
    for sym in symbols:
        df = fetch_daily(sym, start, end)
        if df.empty:
            log.error("no data returned for symbol", extra={"symbol": sym})
            continue
        frames.append(df)
    if not frames:
        raise RuntimeError("Download returned no data for any symbol (offline or provider unavailable).")
    return pd.concat(frames, ignore_index=True)


# ---- daily top-up ------------------------------------------------------------------------------------------
OVERLAP_DAYS = 10          # re-fetch this many days before the last saved bar, to compare prices
PRICE_TOLERANCE = 0.01     # saved and fresh closes may differ by 1% before the history counts as restated
COMPLETE_AFTER = pd.Timedelta(hours=1)  # a bar stamped 21:00 UTC is final from 22:00 UTC (after the US close)

Fetch = Callable[[str, date, date], pd.DataFrame]


@dataclass
class TopUp:
    data: pd.DataFrame                                  # the whole dataset after the top-up
    publish: pd.DataFrame                               # rows to send through the pipeline
    new_rows: int = 0                                   # bars for trading days not saved before
    restated: list[str] = field(default_factory=list)   # symbols whose whole history was downloaded again


def top_up(existing: pd.DataFrame, symbols: list[str], fetch: Fetch, now: pd.Timestamp, years: int) -> TopUp:
    """Add the trading days that closed since the dataset was saved.

    Per symbol, fetch from a few days before its last saved bar up to today and keep only complete bars.
    Yahoo's prices are split- and dividend-adjusted *as of the download day*. If the overlapping days no
    longer match the saved closes (a split or dividend happened since), the symbol's whole history is
    downloaded again and republished, so returns never jump across the old and new price scales. The batch
    job keeps the newest copy of each event, so the republished prices replace the old ones."""
    now = pd.Timestamp(now).tz_convert("UTC")
    end = (now + pd.Timedelta(days=1)).date()

    def complete(df: pd.DataFrame) -> pd.DataFrame:
        if df.empty:
            return pd.DataFrame(columns=COLUMNS)
        df, _ = validate(df)
        return df[df["timestamp"] + COMPLETE_AFTER <= now]

    keep = [existing[~existing["symbol"].isin(symbols)]]
    publish, restated, new_rows = [], [], 0
    for sym in symbols:
        old = existing[existing["symbol"] == sym]
        last = old["timestamp"].max() if not old.empty else None
        if last is not None:
            recent = complete(fetch(sym, (last - pd.Timedelta(days=OVERLAP_DAYS)).date(), end))
            both = old.merge(recent, on="timestamp", suffixes=("_old", ""))
            drift = ((both["close"] - both["close_old"]).abs() / both["close_old"]).max() if not both.empty else 0.0
            if drift <= PRICE_TOLERANCE:
                fresh = recent[recent["timestamp"] > last]
                keep += [old, fresh]
                publish.append(fresh)
                new_rows += len(fresh)
                continue
            log.warning("saved prices no longer match Yahoo; downloading the full history again",
                        extra={"symbol": sym, "max_close_difference": round(float(drift), 4)})
        full = complete(fetch(sym, now.date() - timedelta(days=int(365.25 * years)), end))
        if full.empty:  # Yahoo unreachable for this symbol: keep what we have
            keep.append(old)
            continue
        keep.append(full)
        publish.append(full)
        restated.append(sym)
        new_rows += int((full["timestamp"] > last).sum()) if last is not None else len(full)
    data, _ = validate(pd.concat([k for k in keep if not k.empty], ignore_index=True))
    pub = pd.concat([p for p in publish if not p.empty], ignore_index=True) if any(not p.empty for p in publish) \
        else pd.DataFrame(columns=COLUMNS)
    return TopUp(data=data, publish=pub, new_rows=new_rows, restated=restated)


def generate_sample(symbols: list[str], days: int = 260, seed: int = 42,
                    start: date = date(2024, 1, 2)) -> pd.DataFrame:
    """Deterministic synthetic business-day OHLCV (seeded geometric random walk).

    Symbols share a market factor so correlations are non-trivial. SYNTHETIC: not real prices.
    """
    rng = np.random.default_rng(seed)
    dates = pd.bdate_range(start=start, periods=days)
    market = rng.normal(0.0003, 0.008, size=days)
    frames = []
    for i, sym in enumerate(sorted(symbols)):
        idio = rng.normal(0.0002, 0.012, size=days)
        beta = 0.5 + 0.1 * (i % 6)
        rets = beta * market + idio
        close = 100.0 * (1 + i * 0.3) * np.cumprod(1 + rets)
        open_ = np.concatenate([[close[0]], close[:-1]]) * (1 + rng.normal(0, 0.002, size=days))
        high = np.maximum(open_, close) * (1 + np.abs(rng.normal(0, 0.003, size=days)))
        low = np.minimum(open_, close) * (1 - np.abs(rng.normal(0, 0.003, size=days)))
        volume = rng.lognormal(mean=15.0, sigma=0.35, size=days).round()
        frames.append(pd.DataFrame({"timestamp": dates, "symbol": sym, "open": open_.round(4),
                                    "high": high.round(4), "low": low.round(4),
                                    "close": close.round(4), "volume": volume}))
    return normalize(pd.concat(frames, ignore_index=True))
