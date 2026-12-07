import pytest

from market_pipeline.processing.stream_logic import StreamConfig, SymbolState, apply_event, volume_anomaly

DAY = 86400
CFG = StreamConfig(window_seconds=5 * DAY, multiplier=3.0, baseline_events=4, min_baseline=3)


def run(events, cfg=CFG, state=None):
    state = state or SymbolState()
    return state, [apply_event(state, ts, p, v, cfg) for ts, p, v in events]


def test_window_price_change_and_volume_accumulate():
    s, out = run([(0, 100, 10), (DAY, 110, 20), (2 * DAY, 99, 30)])
    last = out[-1]
    assert last["window_price_change_pct"] == pytest.approx((99 - 100) / 100)
    assert last["window_volume"] == 60 and last["event_count"] == 3 and last["latest_price"] == 99
    assert out[0]["window_price_change_pct"] == 0.0


def test_window_rolls_over_in_event_time():
    s, out = run([(0, 100, 10), (4 * DAY, 120, 10), (5 * DAY, 50, 7)])  # third event is in the next window
    assert out[1]["window_start_epoch"] == 0 and out[2]["window_start_epoch"] == 5 * DAY
    assert out[2]["event_count"] == 1 and out[2]["window_volume"] == 7 and out[2]["window_price_change_pct"] == 0.0


def test_anomaly_needs_baseline_then_flags_spike():
    evs = [(i * DAY, 100, 100) for i in range(4)] + [(4 * DAY, 100, 1000)]
    s, out = run(evs)
    assert [o["bar_anomaly"] for o in out[:3]] == [False, False, False]   # baseline < min_baseline
    assert out[3]["bar_anomaly"] is False                                  # 100 vs mean 100
    assert out[4]["bar_anomaly"] is True and out[4]["baseline_mean_volume"] == 100
    assert out[4]["anomaly_detected"] is True


def test_anomaly_threshold_is_strict_and_configurable():
    assert volume_anomaly(300, [100] * 4, CFG) == (False, 100)   # exactly 3x is not > 3x
    assert volume_anomaly(301, [100] * 4, CFG)[0] is True
    assert volume_anomaly(150, [100] * 4, StreamConfig(multiplier=1.4, baseline_events=4, min_baseline=3))[0] is True


def test_zero_baseline_never_flags():
    assert volume_anomaly(10, [0, 0, 0, 0], CFG) == (False, 0.0)


def test_duplicates_and_late_events_ignored_idempotent():
    s, out = run([(DAY, 100, 10), (DAY, 100, 10), (0, 90, 5), (2 * DAY, 101, 20)])
    assert out[1] is None and out[2] is None
    assert s.event_count == 2 and s.window_volume == 30 and s.late_or_duplicate == 2
    # replaying the exact same stream through the same state changes nothing
    snap = s.to_tuple()
    for ts, p, v in [(DAY, 100, 10), (2 * DAY, 101, 20)]:
        assert apply_event(s, ts, p, v, CFG) is None
    assert s.window_volume == 30 and s.total_events == 2 and s.to_tuple()[:8] == snap[:8]


def test_baseline_is_bounded_and_state_roundtrips():
    s, _ = run([(i * DAY, 100, float(i + 1)) for i in range(10)])
    assert s.baseline == [7.0, 8.0, 9.0, 10.0]
    assert SymbolState.from_tuple(s.to_tuple()) == s


def test_zero_first_price_gives_null_change():
    s = SymbolState()
    out = apply_event(s, 0, 0.0, 1, CFG)  # invalid prices are filtered upstream; guard anyway
    assert out["window_price_change_pct"] is None
