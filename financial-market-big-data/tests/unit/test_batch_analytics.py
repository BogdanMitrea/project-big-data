"""Spark analytics vs independently computed expected values (plain Python / numpy).
Needs pyspark + Java: run inside the Spark image (see README: `make test-spark`)."""
import math
import statistics
from datetime import datetime, timezone

import numpy as np
import pytest

pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402

from market_pipeline.processing.analytics import compute_all  # noqa: E402

A = [100.0, 110.0, 99.0, 108.9, 107.0, 120.0, 90.0, 95.0]
B = [50.0, 51.0, 49.0, 52.0, 53.0, 50.0, 48.0, 55.0]


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[2]").appName("test").config("spark.sql.shuffle.partitions", "2")
         .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false").getOrCreate())
    yield s
    s.stop()


def ev(i, sym, day, price, vol=1000.0, offset=0):
    ts = datetime(2024, 1, day, 21, tzinfo=timezone.utc)
    return (f"{sym}-{i}", sym, ts, ts, float(price), float(vol), offset)


def build(spark):
    rows = []
    days = [2, 3, 4, 5, 8, 9, 10, 11]  # skips weekend 6,7 -> no row, no forward-fill
    for i, d in enumerate(days):
        rows.append(ev(i, "AAA", d, A[i], 1000 + i))
        rows.append(ev(i, "BBB", d, B[i], 500.0))
    rows.append(ev(0, "AAA", 2, A[0], 1000, offset=99))      # duplicate event_id (at-least-once archive)
    rows.append(ev(100, "AAA", 12, -5.0))                     # invalid price -> excluded
    rows.append(ev(101, "AAA", 15, 0.0))                      # zero price -> excluded
    return spark.createDataFrame(rows, "event_id string, symbol string, event_timestamp timestamp, "
                                       "ingestion_timestamp timestamp, price double, volume double, _kafka_offset long")


def returns(p):
    return [(p[i] - p[i - 1]) / p[i - 1] for i in range(1, len(p))]


def test_daily_returns_and_dedupe_and_invalid_exclusion(spark):
    out = compute_all(build(spark), 4, 2)
    rows = out["daily_metrics"].filter("symbol='AAA'").orderBy("trade_date").collect()
    assert len(rows) == 8  # duplicate and invalid/zero prices excluded; weekend not filled
    assert rows[0]["daily_return"] is None
    for got, exp in zip([r["daily_return"] for r in rows[1:]], returns(A)):
        assert got == pytest.approx(exp, rel=1e-12)
    assert rows[0]["volume"] == 1000  # duplicate not double counted


def test_rolling_volatility_window_and_min_periods(spark):
    rows = compute_all(build(spark), 4, 3)["daily_metrics"].filter("symbol='AAA'").orderBy("trade_date").collect()
    r = returns(A)
    vol = [x["rolling_volatility"] for x in rows]
    assert vol[:3] == [None, None, None]            # fewer than 3 returns available
    # day index 3 -> returns r[0:3]; index 7 -> last 4 returns r[3:7]
    assert vol[3] == pytest.approx(statistics.stdev(r[0:3]), rel=1e-9)
    assert vol[7] == pytest.approx(statistics.stdev(r[3:7]), rel=1e-9)


def test_max_drawdown(spark):
    out = compute_all(build(spark), 4, 2)
    expected = min(p / max(A[: i + 1]) - 1 for i, p in enumerate(A))  # 90/120 - 1 = -0.25
    assert expected == pytest.approx(-0.25)
    s = out["risk_summary"].filter("symbol='AAA'").first()
    assert s["max_drawdown"] == pytest.approx(expected, rel=1e-12)
    assert s["total_return"] == pytest.approx(95 / 100 - 1)
    assert s["n_returns"] == 7


def test_pairwise_correlation(spark):
    out = compute_all(build(spark), 4, 2)
    c = out["correlations"]
    c.cache()
    # min_overlap default 20 -> NULL for 7 observations
    assert c.first()["correlation"] is None and c.first()["n_obs"] == 7
    from market_pipeline.processing.analytics import add_daily_returns, daily_bars, dedupe_events, pairwise_correlations
    daily = add_daily_returns(daily_bars(dedupe_events(build(spark))))
    got = pairwise_correlations(daily, min_overlap=5).first()
    exp = np.corrcoef(returns(A), returns(B))[0, 1]
    assert (got["symbol_a"], got["symbol_b"]) == ("AAA", "BBB")
    assert got["correlation"] == pytest.approx(exp, rel=1e-9) and not math.isnan(got["correlation"])


def test_zero_previous_close_gives_null_not_inf(spark):
    df = spark.createDataFrame(
        [ev(0, "ZZZ", 2, 10.0), ev(1, "ZZZ", 3, 11.0)],
        "event_id string, symbol string, event_timestamp timestamp, ingestion_timestamp timestamp, "
        "price double, volume double, _kafka_offset long")
    rows = compute_all(df, 3, 2)["daily_metrics"].orderBy("trade_date").collect()
    assert rows[0]["daily_return"] is None and rows[1]["daily_return"] == pytest.approx(0.1)


def test_batch_job_only_reads_requested_sources(spark, tmp_path):
    """Synthetic events in the archive must not leak into real analytics."""
    from market_pipeline.config.settings import load_settings
    from market_pipeline.processing.batch_job import run_batch
    rows = [("hist-A-1", "A", "historical_replay", 10.0), ("hist-A-2", "A", "historical_replay", 11.0),
            ("synth-A-1", "A", "synthetic_replay", 999.0)]
    from datetime import datetime, timezone
    df = spark.createDataFrame([(i, s, datetime(2024, 1, 2 + n % 2, 21, tzinfo=timezone.utc), src, p, 1.0)
                                for n, (i, s, src, p) in enumerate(rows)],
                               "event_id string, symbol string, event_timestamp timestamp, source string, price double, volume double")
    df.write.parquet(str(tmp_path / "in"))
    m = run_batch(load_settings(), f"file://{tmp_path}/in", f"file://{tmp_path}/out", run_id="t", update_pointer=False)
    assert m["input_rows"] == 2 and m["sources"] == ["historical_replay"]
    assert m["outputs"]["daily_metrics"] == 2


def test_dedupe_newest_ingestion_wins_over_low_offset():
    """Offsets restart when a topic is recreated: an old copy with a low offset must not beat a newer one."""
    from market_pipeline.processing.analytics import dedupe_events
    # own session: an earlier test in this module runs run_batch(), which stops the shared one
    spark = (SparkSession.builder.master("local[1]").appName("test-dedupe")
             .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false").getOrCreate())
    ts = datetime(2024, 1, 2, 21, tzinfo=timezone.utc)
    old = datetime(2026, 10, 1, tzinfo=timezone.utc)
    new = datetime(2026, 12, 1, tzinfo=timezone.utc)
    rows = [("NVDA-1", "NVDA", ts, old, 279.0, 5.0, 3),      # stale copy, low offset (old topic incarnation)
            ("NVDA-1", "NVDA", ts, new, 48.0, 411.0, 5000),  # newest copy
            ("NVDA-1", "NVDA", ts, new, 48.0, 411.0, 5001)]  # same copy delivered twice: earliest offset kept
    df = spark.createDataFrame(rows, "event_id string, symbol string, event_timestamp timestamp, "
                                     "ingestion_timestamp timestamp, price double, volume double, _kafka_offset long")
    out = dedupe_events(df).collect()
    assert len(out) == 1 and out[0]["price"] == 48.0 and out[0]["_kafka_offset"] == 5000


def test_fundamentals_metrics_growth_margin_roe_and_latest_pe():
    from market_pipeline.processing.analytics import fundamentals_metrics
    spark = (SparkSession.builder.master("local[1]").appName("test-fund")
             .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false").getOrCreate())
    cols = ("symbol string, company_name string, company_id string, fiscal_year long, period_end string, "
            "event_timestamp string, revenue double, net_income double, total_assets double, equity double, "
            "eps_diluted double")
    fund = spark.createDataFrame([
        ("AAA", "A", "CIK1", 2023, "2023-12-31", "2024-02-01T00:00:00Z", 100.0, 10.0, 500.0, 50.0, 1.0),
        ("AAA", "A", "CIK1", 2024, "2024-12-31", "2025-02-01T00:00:00Z", 120.0, 18.0, 600.0, 60.0, 2.0),
        ("AAA", "A", "CIK1", 2024, "2024-12-31", "2024-12-01T00:00:00Z", 999.0, 1.0, 1.0, 1.0, 9.0),  # older filing
        ("BBB", "B", "CIK2", 2024, "2024-12-31", "2025-02-01T00:00:00Z", 0.0, -5.0, 10.0, -1.0, -0.5),
    ], cols)
    daily = spark.createDataFrame([("AAA", datetime(2025, 3, 3).date(), 40.0), ("AAA", datetime(2025, 3, 4).date(), 50.0),
                                   ("BBB", datetime(2025, 3, 4).date(), 7.0)],
                                  "symbol string, trade_date date, close double")
    rows = {(r["symbol"], r["fiscal_year"]): r for r in fundamentals_metrics(fund, daily).collect()}
    assert len(rows) == 3
    a24, a23, b = rows[("AAA", 2024)], rows[("AAA", 2023)], rows[("BBB", 2024)]
    assert a24["revenue"] == 120.0                                  # newest filing kept
    assert math.isclose(a24["revenue_growth"], 0.2) and a23["revenue_growth"] is None
    assert math.isclose(a24["net_margin"], 0.15) and math.isclose(a24["roe"], 0.3)
    assert a24["is_latest"] and not a23["is_latest"]
    assert a24["last_close"] == 50.0 and math.isclose(a24["pe_ratio"], 25.0) and a23["pe_ratio"] is None
    assert b["net_margin"] is None and b["roe"] is None and b["pe_ratio"] is None  # non-positive guards
