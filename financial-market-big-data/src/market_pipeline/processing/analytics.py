"""Batch analytics on Spark DataFrames. Definitions follow section 8 of the plan.

Conventions
  * Input: canonical raw events (symbol, event_timestamp, price, volume, event_id, _kafka_offset?).
  * Daily bar: close = last valid price of the (UTC) day, volume = sum of volumes.
  * Non-trading days/market closures simply have no row: returns are between consecutive
    *observed* bars (no forward-fill, no zero prices).
  * Missing/non-positive prices are excluded before any return calculation.
  * A zero/missing previous close yields a NULL return (never inf/NaN).
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

TRADING_DAYS = 252


def dedupe_events(df: DataFrame) -> DataFrame:
    """Archive is at-least-once: keep one row per event_id.

    The most recently ingested copy wins, so a corrected re-publication of an event supersedes an older one; Kafka
    offsets only break ties, because they restart at 0 whenever a topic is recreated and are not comparable
    across topic incarnations."""
    order = []
    if "ingestion_timestamp" in df.columns:
        order.append(F.col("ingestion_timestamp").desc_nulls_last())
    if "_kafka_offset" in df.columns:
        order.append(F.col("_kafka_offset").asc_nulls_last())
    order = order or [F.lit(1)]
    w = Window.partitionBy("event_id").orderBy(*order)
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def daily_bars(events: DataFrame) -> DataFrame:
    valid = events.filter(F.col("price").isNotNull() & (F.col("price") > 0) & F.col("symbol").isNotNull()
                          & (F.coalesce(F.col("volume"), F.lit(0.0)) >= 0))
    valid = valid.withColumn("trade_date", F.to_date(F.col("event_timestamp")))
    return (valid.groupBy("symbol", "trade_date")
            .agg(F.max_by("price", "event_timestamp").alias("close"),
                 F.sum(F.coalesce("volume", F.lit(0.0))).alias("volume"),
                 F.count("*").alias("n_events")))


def add_daily_returns(bars: DataFrame) -> DataFrame:
    w = Window.partitionBy("symbol").orderBy("trade_date")
    prev = F.lag("close").over(w)
    return (bars.withColumn("prev_close", prev)
            .withColumn("daily_return",
                        F.when(F.col("prev_close") > 0, (F.col("close") - F.col("prev_close")) / F.col("prev_close"))))


def add_rolling_volatility(df: DataFrame, window: int, min_periods: int) -> DataFrame:
    """Sample standard deviation of daily returns over the last `window` observations.

    NULL until at least `min_periods` non-null returns are available in the window.
    """
    if min_periods < 2 or min_periods > window:
        raise ValueError("require 2 <= min_periods <= window")
    w = Window.partitionBy("symbol").orderBy("trade_date").rowsBetween(-(window - 1), 0)
    return (df.withColumn("_n", F.count("daily_return").over(w))
            .withColumn("rolling_volatility", F.when(F.col("_n") >= min_periods, F.stddev_samp("daily_return").over(w)))
            .drop("_n"))


def add_drawdown(df: DataFrame) -> DataFrame:
    """drawdown_t = close_t / running_max_close_t - 1 (<= 0)."""
    w = Window.partitionBy("symbol").orderBy("trade_date").rowsBetween(Window.unboundedPreceding, 0)
    return (df.withColumn("running_max_close", F.max("close").over(w))
            .withColumn("drawdown", F.col("close") / F.col("running_max_close") - 1.0))


def risk_summary(df: DataFrame) -> DataFrame:
    first_last = Window.partitionBy("symbol").orderBy("trade_date").rowsBetween(
        Window.unboundedPreceding, Window.unboundedFollowing)
    base = (df.withColumn("_first_close", F.first("close").over(first_last))
            .withColumn("_last_close", F.last("close").over(first_last)))
    return (base.groupBy("symbol")
            .agg(F.min("trade_date").alias("start_date"), F.max("trade_date").alias("end_date"),
                 F.count("close").alias("n_days"), F.count("daily_return").alias("n_returns"),
                 F.avg("daily_return").alias("mean_daily_return"),
                 F.stddev_samp("daily_return").alias("daily_volatility"),
                 F.min("drawdown").alias("max_drawdown"),
                 F.first("_first_close").alias("first_close"), F.first("_last_close").alias("last_close"))
            .withColumn("total_return", F.col("last_close") / F.col("first_close") - 1.0)
            .withColumn("annualized_volatility", F.col("daily_volatility") * F.sqrt(F.lit(float(TRADING_DAYS)))))


def pairwise_correlations(df: DataFrame, min_overlap: int = 20) -> DataFrame:
    """Pearson correlation of daily returns for each unordered symbol pair on shared dates."""
    r = df.filter(F.col("daily_return").isNotNull()).select("symbol", "trade_date", "daily_return")
    a, b = r.alias("a"), r.alias("b")
    joined = a.join(b, (F.col("a.trade_date") == F.col("b.trade_date")) & (F.col("a.symbol") < F.col("b.symbol")))
    out = (joined.groupBy(F.col("a.symbol").alias("symbol_a"), F.col("b.symbol").alias("symbol_b"))
           .agg(F.corr("a.daily_return", "b.daily_return").alias("correlation"), F.count("*").alias("n_obs")))
    return out.withColumn("correlation", F.when(F.col("n_obs") >= min_overlap, F.col("correlation")))


def compute_all(events: DataFrame, vol_window: int, vol_min_periods: int, corr_min_overlap: int = 20) -> dict[str, DataFrame]:
    bars = daily_bars(dedupe_events(events))
    daily = add_drawdown(add_rolling_volatility(add_daily_returns(bars), vol_window, vol_min_periods))
    return {
        "daily_metrics": daily.select("symbol", "trade_date", "close", "volume", "n_events", "daily_return",
                                      "rolling_volatility", "running_max_close", "drawdown"),
        "risk_summary": risk_summary(daily),
        "correlations": pairwise_correlations(daily, corr_min_overlap),
    }


def fundamentals_metrics(fund: DataFrame, daily: DataFrame) -> DataFrame:
    """Join SEC EDGAR annual fundamentals with the price history (batch layer only).

    Per company and fiscal year: revenue, net income, assets, equity, diluted EPS, plus
      revenue_growth = revenue / previous fiscal year's revenue - 1   (NULL without a previous positive revenue)
      net_margin     = net_income / revenue                           (NULL if revenue <= 0)
      roe            = net_income / equity                            (NULL if equity <= 0)
    and, for the latest fiscal year only, the valuation at the latest close in the price data:
      pe_ratio       = last_close / eps_diluted                       (NULL if EPS <= 0)
    P/E is not computed for older years: prices are split-adjusted but older EPS figures may not be.
    """
    latest_filing = Window.partitionBy("symbol", "period_end").orderBy(F.col("event_timestamp").desc())
    f = (fund.withColumn("_rn", F.row_number().over(latest_filing)).filter("_rn = 1").drop("_rn")
         .withColumn("period_end", F.to_date("period_end")))
    by_year = Window.partitionBy("symbol").orderBy("period_end")
    newest = Window.partitionBy("symbol").orderBy(F.col("period_end").desc())
    prev_rev = F.lag("revenue").over(by_year)
    f = (f.withColumn("revenue_growth", F.when(prev_rev > 0, F.col("revenue") / prev_rev - 1.0))
         .withColumn("net_margin", F.when(F.col("revenue") > 0, F.col("net_income") / F.col("revenue")))
         .withColumn("roe", F.when(F.col("equity") > 0, F.col("net_income") / F.col("equity")))
         .withColumn("is_latest", F.row_number().over(newest) == 1))
    last = (daily.groupBy("symbol").agg(F.max_by("close", "trade_date").alias("last_close"),
                                        F.max("trade_date").alias("last_close_date")))
    f = f.join(last, "symbol", "left")
    f = f.withColumn("pe_ratio", F.when(F.col("is_latest") & (F.col("eps_diluted") > 0),
                                        F.col("last_close") / F.col("eps_diluted")))
    return f.select("symbol", "company_name", "company_id", "fiscal_year", "period_end",
                    F.col("event_timestamp").alias("filed"), "revenue", "net_income", "total_assets", "equity",
                    "eps_diluted", "revenue_growth", "net_margin", "roe", "is_latest", "last_close",
                    "last_close_date", "pe_ratio")
