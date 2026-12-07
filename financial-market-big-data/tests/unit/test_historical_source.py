import pandas as pd
import pytest

from market_pipeline.sources.historical_source import (
    COLUMNS, generate_sample, load_dataset, normalize, save_dataset, validate,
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
