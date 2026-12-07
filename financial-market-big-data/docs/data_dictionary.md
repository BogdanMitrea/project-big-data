# Data dictionary

All timestamps are UTC ISO-8601 (`…Z`). Schemas live in `schemas/*.schema.json`.

## Market event (Kafka `market-events`, key = `symbol`)
| Field | Type | Notes |
|---|---|---|
| event_id | string | `hist-{SYMBOL}-{YYYYMMDDTHHMMSSZ}` (replay), `synth-…` (synthetic sample) or `yf1m-{SYMBOL}-{…}` (live); stable for the same observation |
| symbol | string | upper-case ticker, non-empty |
| event_timestamp | timestamp | original observation time (daily bars: 21:00 UTC) |
| ingestion_timestamp | timestamp | when the producer emitted it (not the original time) |
| source | string | `historical_replay` (real daily bars, replayed: **simulated stream**), `synthetic_replay` (generated sample) or `yahoo_intraday_delayed` (real 1-minute bars, ~15 min delayed) |
| event_type | string | `price_bar` = an OHLCV bar, not an exchange trade |
| price | number > 0 | close of the bar |
| volume | number ≥ 0 | bar volume |
| open, high, low | number > 0 | optional, kept for the archive |

## Raw archive (`raw/event_date=YYYY-MM-DD/*.parquet`)
Event fields above + `event_date`, `_kafka_partition`, `_kafka_offset`, `_archived_at`.

## Company fundamentals (`reference/company_fundamentals/fundamentals.parquet`, schema `schemas/company_event.schema.json`)
One row per company and fiscal year, from SEC EDGAR 10-K filings (USD): event_id (`sec-<SYMBOL>-FY-<period_end>`), company_id
(CIK), symbol, company_name, event_timestamp (filing date of the latest 10-K reporting the period), source=`sec_edgar`,
event_type=`annual_report`, fiscal_period (`FY2026`), fiscal_year, period_end, revenue, net_income, total_assets, equity,
eps_diluted. Local copy: `data/input/company_fundamentals.parquet`. SPY (ETF) has no filings.

## Batch outputs (`processed/dataset=<name>/run_id=<id>/`)
- `daily_metrics`: symbol, trade_date, close, volume, n_events, daily_return, rolling_volatility, running_max_close, drawdown
- `risk_summary`: symbol, start_date, end_date, n_days, n_returns, mean_daily_return, daily_volatility, annualized_volatility (×√252), max_drawdown, first_close, last_close, total_return
- `correlations`: symbol_a < symbol_b, correlation, n_obs
- `fundamentals` (only when company data is loaded): symbol, company_name, company_id, fiscal_year, period_end, filed, revenue, net_income, total_assets, equity, eps_diluted, revenue_growth (vs previous fiscal year), net_margin (net income / revenue), roe (net income / equity), is_latest, last_close, last_close_date, pe_ratio (last close / diluted EPS, latest fiscal year only)
- `processed/_latest.json`: manifest of the newest complete run (input rows, distinct ids, durations, parameters)

## Redis keys
DB 0 holds the replay results, DB 1 the delayed-live results (same key layout in both).

| Key | Type | Content |
|---|---|---|
| `market:metrics:{SYMBOL}` | string (JSON) | processed metrics (`schemas/market_metrics.schema.json` + `latest_event_timestamp`), TTL 24 h |
| `market:latest:{SYMBOL}` | string (JSON) | latest price/volume/event time, TTL 24 h |
| `market:series:{SYMBOL}` | zset | last 600 bars, score = event epoch |
| `market:alerts:recent` | zset | last 200 volume anomalies |
| `market:symbols` | set | known symbols |
| `pipeline:health` | hash | heartbeat (10 s, TTL 300 s), last batch stats, invalid_messages |
| `pipeline:counters` | hash | cumulative sink counters (`results_written`) |
