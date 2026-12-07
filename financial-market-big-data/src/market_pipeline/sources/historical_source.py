"""Historical OHLCV data: download (yfinance), normalize, validate, persist, load.

Normalized frame columns: timestamp (UTC, tz-aware), symbol, open, high, low, close, volume.
Daily bars are stamped at 21:00 UTC (after the US close) so event time is deterministic and
independent of the machine's timezone. Non-trading days (weekends/holidays) have no rows;
they are never filled with zero or forward-filled prices.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path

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
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(path, index=False)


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


def download_yfinance(symbols: list[str], years: int, end: date | None = None) -> pd.DataFrame:
    """Download daily OHLCV from Yahoo Finance via yfinance (no account/API key needed)."""
    import yfinance as yf  # imported lazily so offline runs never need the network stack

    end = end or date.today()
    start = end - timedelta(days=int(365.25 * years))
    frames = []
    for sym in symbols:
        raw = yf.download(sym, start=start.isoformat(), end=end.isoformat(), interval="1d",
                          auto_adjust=True, progress=False, threads=False)
        if raw is None or raw.empty:
            log.error("no data returned for symbol", extra={"symbol": sym})
            continue
        frames.append(normalize(raw, symbol=sym))
    if not frames:
        raise RuntimeError("Download returned no data for any symbol (offline or provider unavailable).")
    return pd.concat(frames, ignore_index=True)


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
