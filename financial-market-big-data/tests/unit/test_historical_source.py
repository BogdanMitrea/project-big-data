import pandas as pd
import pytest

from market_pipeline.sources.historical_source import (
    COLUMNS, generate_sample, load_dataset, normalize, save_dataset, top_up, validate,
)


def yf_like():
    idx = pd.DatetimeIndex(pd.to_datetime(["2024-01-02", "2024-01-03", "2024-01-04"]), name="Date")
    return pd.DataFrame({"Open": [10.0, 11, 12], "High": [11.0, 12, 13], "Low": [9.0, 10, 11],
                         "Close": [10.5, 11.5, 12.5], "Volume": [100, 200, 300]}, index=idx)


def test_normalize_provider_columns():
    df = normalize(yf_like(), symbol="aapl")
    assert list(df.columns) == COLUMNS
    assert (df.symbol == "AAPL").all()
    assert str(df.timestamp.dt.tz) == "UTC"
    assert df.timestamp.iloc[0] == pd.Timestamp("2024-01-02 21:00", tz="UTC")


def test_normalize_multiindex_columns():
    raw = yf_like()
    raw.columns = pd.MultiIndex.from_product([raw.columns, ["AAPL"]])
    assert len(normalize(raw, symbol="AAPL")) == 3


def test_normalize_missing_fields_raises():
    with pytest.raises(ValueError, match="missing required"):
        normalize(yf_like().drop(columns=["Volume"]), symbol="X")


def test_validate_drops_and_reports_invalid():
    df = normalize(yf_like(), symbol="AAPL")
    bad = df.iloc[[0]].copy()
    bad2 = df.iloc[[1]].copy(); bad2["close"] = -1.0
    bad3 = df.iloc[[2]].copy(); bad3["volume"] = float("nan")
    bad4 = df.iloc[[2]].copy(); bad4["high"] = 1.0  # high < low
    out, rep = validate(pd.concat([df, bad, bad2, bad3, bad4], ignore_index=True))
    assert len(out) == 3
    assert rep.reasons["duplicate"] == 1
    assert rep.reasons["invalid_close"] == 1
    assert rep.reasons["invalid_volume"] == 1
    assert rep.reasons["high_below_low"] == 1
    assert rep.dropped == rep.input_rows - 3


def test_sample_is_deterministic_and_valid():
    a = generate_sample(["AAPL", "MSFT"], days=30, seed=1)
    b = generate_sample(["AAPL", "MSFT"], days=30, seed=1)
    pd.testing.assert_frame_equal(a, b)
    out, rep = validate(a)
    assert rep.dropped == 0 and len(out) == 60
    assert not out.timestamp.dt.dayofweek.isin([5, 6]).any()  # no weekend rows


def test_roundtrip_offline_reuse(tmp_path):
    df, _ = validate(generate_sample(["AAPL", "MSFT"], days=10))
    p = tmp_path / "d.parquet"
    save_dataset(df, p)
    back = load_dataset(p, symbols=["aapl"])
    assert set(back.symbol) == {"AAPL"} and len(back) == 10


def test_load_missing_dataset_message(tmp_path):
    with pytest.raises(FileNotFoundError, match="generate_test_data"):
        load_dataset(tmp_path / "nope.parquet")


# ---- daily top-up -------------------------------------------------------------------------------------------
def bars(symbol, days, close=100.0, scale=1.0):
    ts = pd.to_datetime(days).tz_localize("UTC") + pd.Timedelta(hours=21)
    c = [(close + i) * scale for i in range(len(days))]
    return pd.DataFrame({"timestamp": ts, "symbol": symbol, "open": c, "high": [x + 1 for x in c],
                         "low": [x - 1 for x in c], "close": c, "volume": 1000.0})[COLUMNS]


DAYS = ["2026-12-07", "2026-12-08", "2026-12-09", "2026-12-10", "2026-12-11", "2026-12-14"]


def yahoo(scale=1.0, until=None):
    """Fake fetch: Yahoo has the days in DAYS up to `until` (prices optionally rescaled, as after a split)."""
    calls = []

    def fetch(sym, start, end):
        calls.append((sym, start, end))
        df = bars(sym, [d for d in DAYS if until is None or d <= until], scale=scale)
        d = df["timestamp"].dt.date
        return df[(d >= start) & (d < end)].reset_index(drop=True)
    fetch.calls = calls
    return fetch


def test_top_up_adds_only_new_complete_days():
    saved = bars("AAPL", DAYS[:3])
    now = pd.Timestamp("2026-12-14 21:30", tz="UTC")  # today's bar (21:00 UTC) is not final until 22:00
    r = top_up(saved, ["AAPL"], yahoo(), now, years=5)
    assert r.new_rows == 2 and r.restated == []
    assert [t.date().isoformat() for t in r.publish["timestamp"]] == ["2026-12-10", "2026-12-11"]
    assert len(r.data) == 5 and r.data["timestamp"].is_monotonic_increasing
    assert r.data.iloc[:3].reset_index(drop=True).equals(saved)  # saved bars untouched


def test_top_up_up_to_date_publishes_nothing():
    saved = bars("AAPL", DAYS[:5])
    r = top_up(saved, ["AAPL"], yahoo(until="2026-12-11"), pd.Timestamp("2026-12-13 12:00", tz="UTC"), years=5)
    assert r.publish.empty and r.new_rows == 0 and len(r.data) == 5


def test_top_up_restates_a_symbol_whose_saved_prices_changed():
    saved = pd.concat([bars("AAPL", DAYS[:3]), bars("MSFT", DAYS[:3])], ignore_index=True)
    fetch_split = yahoo(scale=0.25)  # a 4:1 split since the download: Yahoo now shows all old prices / 4

    def fetch(sym, start, end):
        return fetch_split(sym, start, end) if sym == "AAPL" else yahoo()(sym, start, end)
    r = top_up(saved, ["AAPL", "MSFT"], fetch, pd.Timestamp("2026-12-12 00:00", tz="UTC"), years=5)
    assert r.restated == ["AAPL"]
    aapl = r.data[r.data.symbol == "AAPL"]
    assert len(aapl) == 5 and aapl["close"].iloc[0] == 25.0  # whole history on the new price scale
    assert (r.publish.symbol == "AAPL").sum() == 5  # republished, so the batch job uses the new prices
    assert (r.publish.symbol == "MSFT").sum() == 2 and r.new_rows == 4


def test_top_up_keeps_saved_data_when_yahoo_returns_nothing():
    saved = bars("AAPL", DAYS[:3])
    r = top_up(saved, ["AAPL"], lambda *a: pd.DataFrame(columns=COLUMNS), pd.Timestamp("2026-12-12", tz="UTC"), 5)
    assert r.publish.empty and len(r.data) == 3


def test_save_dataset_leaves_no_temporary_file(tmp_path):
    p = tmp_path / "d.parquet"
    save_dataset(bars("AAPL", DAYS[:2]), p)
    save_dataset(bars("AAPL", DAYS[:3]), p)
    assert len(load_dataset(p)) == 3 and [f.name for f in tmp_path.iterdir()] == ["d.parquet"]
