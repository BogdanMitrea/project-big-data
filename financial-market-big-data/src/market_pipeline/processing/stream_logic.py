"""Pure-Python streaming logic (no Spark import) so it is unit-testable without a JVM.

Per symbol we keep a small state that Spark checkpoints (applyInPandasWithState):
  * the current event-time tumbling window accumulators (first/last price, volume, count)
  * the volume baseline: previous N bars of the SAME symbol (equivalent interval)
  * last_event_ts: events at or before it are treated as duplicates/late and ignored,
    which makes reprocessing after a restart (at-least-once) and re-replays idempotent.

Definitions (plan section 8):
  window_price_change_pct = (last_price - first_price) / first_price   (NULL if first_price <= 0)
  volume_anomaly          = bar_volume > multiplier * mean(baseline)   once len(baseline) >= min_baseline
"""
from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class StreamConfig:
    window_seconds: int = 604800
    multiplier: float = 3.0
    baseline_events: int = 20
    min_baseline: int = 10


@dataclass
class SymbolState:
    window_start: int = -1            # epoch seconds, -1 = no window yet
    first_price: float = 0.0
    last_price: float = 0.0
    window_volume: float = 0.0
    event_count: int = 0
    window_anomaly: bool = False
    baseline: list = field(default_factory=list)
    last_event_ts: float = -1.0
    late_or_duplicate: int = 0
    total_events: int = 0

    def to_tuple(self) -> tuple:
        return (self.window_start, self.first_price, self.last_price, self.window_volume, self.event_count,
                self.window_anomaly, list(self.baseline), self.last_event_ts, self.late_or_duplicate, self.total_events)

    @classmethod
    def from_tuple(cls, t: tuple) -> "SymbolState":
        return cls(int(t[0]), float(t[1]), float(t[2]), float(t[3]), int(t[4]), bool(t[5]), list(t[6]),
                   float(t[7]), int(t[8]), int(t[9]))


STATE_DDL = ("window_start long, first_price double, last_price double, window_volume double, event_count long, "
             "window_anomaly boolean, baseline array<double>, last_event_ts double, late_or_duplicate long, "
             "total_events long")


def volume_anomaly(volume: float, baseline: list[float], cfg: StreamConfig) -> tuple[bool, float | None]:
    """Return (is_anomaly, baseline_mean). Never flags without enough baseline or with a zero mean."""
    if len(baseline) < cfg.min_baseline:
        return False, None
    mean = sum(baseline) / len(baseline)
    if mean <= 0:
        return False, mean
    return volume > cfg.multiplier * mean, mean


def apply_event(state: SymbolState, ts: float, price: float, volume: float, cfg: StreamConfig) -> dict | None:
    """Fold one event (ordered per symbol) into the state. Returns the per-event result, or None if ignored."""
    if ts <= state.last_event_ts:
        state.late_or_duplicate += 1
        return None
    wstart = int(ts // cfg.window_seconds) * cfg.window_seconds
    if wstart != state.window_start:  # new event-time window: reset accumulators (baseline persists)
        state.window_start = wstart
        state.first_price = price
        state.window_volume = 0.0
        state.event_count = 0
        state.window_anomaly = False
    anomaly, mean = volume_anomaly(volume, state.baseline, cfg)
    state.baseline = (state.baseline + [volume])[-cfg.baseline_events:]
    state.last_price = price
    state.window_volume += volume
    state.event_count += 1
    state.window_anomaly = state.window_anomaly or anomaly
    state.last_event_ts = ts
    state.total_events += 1
    change = (price - state.first_price) / state.first_price if state.first_price > 0 else None
    return {
        "window_start_epoch": state.window_start, "window_end_epoch": state.window_start + cfg.window_seconds,
        "latest_price": price, "window_price_change_pct": change, "window_volume": state.window_volume,
        "event_count": state.event_count, "anomaly_detected": state.window_anomaly,
        "bar_volume": volume, "bar_anomaly": anomaly, "baseline_mean_volume": mean, "event_ts_epoch": ts,
    }
