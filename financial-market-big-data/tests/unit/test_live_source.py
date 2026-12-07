from datetime import datetime, timedelta, timezone

import pandas as pd

from market_pipeline.ingestion.event_validator import validate_event
from market_pipeline.sources.live_source import LiveYahooSource, to_long

T0 = datetime(2026, 10, 12, 14, 0, tzinfo=timezone.utc)


def bars(sym, start, n, vol=100.0):
    ts = [pd.Timestamp(start) + pd.Timedelta(minutes=i) for i in range(n)]
    return pd.DataFrame({"timestamp": ts, "symbol": sym, "open": 10.0, "high": 11.0, "low": 9.0,
                         "close": [10.0 + i for i in range(n)], "volume": vol})


class FakeYahoo:
    def __init__(self):
        self.frames, self.calls, self.fail = [], [], False

    def __call__(self, symbols, period):
        self.calls.append(period)
        if self.fail:
            raise ConnectionError("rate limited")
        return pd.concat(self.frames, ignore_index=True) if self.frames else pd.DataFrame(
            columns=["timestamp", "symbol", "open", "high", "low", "close", "volume"])


def src(fake, now, backfill=3):
    clock = {"now": now}
    s = LiveYahooSource(["aapl", "msft"], poll_seconds=0, backfill_bars=backfill, fetcher=fake,
                        clock=lambda: clock["now"], sleep=lambda _: None)
    return s, clock


def test_backfill_then_only_new_complete_bars():
    fake = FakeYahoo()
    fake.frames = [bars("AAPL", T0, 10), bars("MSFT", T0, 10)]
    s, clock = src(fake, T0 + timedelta(minutes=10))           # bar 14:09 is complete exactly at 14:10
    first = s.poll_once()
    assert fake.calls == ["5d"]
    assert len(first) == 6 and {e["symbol"] for e in first} == {"AAPL", "MSFT"}   # last 3 bars each
    assert all(validate_event(e) == [] for e in first)
    assert first[0]["source"] == "yahoo_intraday_delayed" and first[-1]["event_timestamp"] == "2026-10-12T14:09:00Z"

    assert s.poll_once() == []                                  # nothing new -> nothing re-emitted
    fake.frames = [bars("AAPL", T0, 13), bars("MSFT", T0, 13)]  # 3 more bars, last one still forming
    clock["now"] = T0 + timedelta(minutes=12, seconds=30)
    new = s.poll_once()
    assert fake.calls[-1] == "1d"
    assert [e["event_timestamp"] for e in new if e["symbol"] == "AAPL"] == ["2026-10-12T14:10:00Z", "2026-10-12T14:11:00Z"]


def test_no_backfill_emits_only_bars_after_start():
    fake = FakeYahoo()
    fake.frames = [bars("AAPL", T0, 5)]
    s, clock = src(fake, T0 + timedelta(minutes=5), backfill=0)
    assert s.poll_once() == []
    fake.frames = [bars("AAPL", T0, 6)]
    clock["now"] = T0 + timedelta(minutes=6)
    assert [e["event_id"] for e in s.poll_once()] == ["yf1m-AAPL-20261012T140500Z"]


def test_event_ids_stable_and_event_time_distinct_from_ingestion():
    fake = FakeYahoo()
    fake.frames = [bars("AAPL", T0, 2)]
    e = src(fake, T0 + timedelta(minutes=20))[0].poll_once()[0]
    assert e["event_id"] == "yf1m-AAPL-20261012T140000Z"
    assert e["event_timestamp"] == "2026-10-12T14:00:00Z" and e["ingestion_timestamp"] == "2026-10-12T14:20:00Z"


def test_provider_failure_returns_empty_and_recovers():
    fake = FakeYahoo()
    fake.fail = True
    s, clock = src(fake, T0 + timedelta(minutes=5))
    assert s.poll_once() == []
    fake.fail = False
    fake.frames = [bars("AAPL", T0, 4)]
    out = s.poll_once()
    assert fake.calls == ["5d", "5d"]  # a failed first poll does not consume the backfill
    assert len(out) == 3                # backfill = last 3 bars of the 4 available


def test_invalid_rows_dropped():
    fake = FakeYahoo()
    b = bars("AAPL", T0, 3)
    b.loc[1, "close"] = 0.0
    fake.frames = [b]
    out = src(fake, T0 + timedelta(minutes=10))[0].poll_once()
    assert [e["price"] for e in out] == [10.0, 12.0]


def test_to_long_handles_yfinance_multiindex():
    idx = pd.DatetimeIndex(["2026-10-12 13:30", "2026-10-12 13:31"], tz="UTC", name="Datetime")
    cols = pd.MultiIndex.from_product([["AAPL", "MSFT"], ["Open", "High", "Low", "Close", "Volume"]])
    raw = pd.DataFrame(1.0, index=idx, columns=cols)
    raw[("MSFT", "Close")] = float("nan")                    # MSFT has no data -> dropped
    out = to_long(raw, ["AAPL", "MSFT"])
    assert list(out.symbol) == ["AAPL", "AAPL"] and str(out.timestamp.dt.tz) == "UTC"


def test_empty_first_response_keeps_backfill():
    fake = FakeYahoo()                         # yfinance signals rate limiting with an EMPTY frame
    s, clock = src(fake, T0 + timedelta(minutes=5))
    assert s.poll_once() == []
    fake.frames = [bars("AAPL", T0, 5)]
    assert len(s.poll_once()) == 3 and fake.calls == ["5d", "5d"]
