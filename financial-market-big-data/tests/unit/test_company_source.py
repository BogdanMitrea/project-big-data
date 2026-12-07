"""SEC EDGAR source: normalization of companyfacts JSON, download orchestration, validation and offline fallback."""
from dataclasses import replace

import pandas as pd

from market_pipeline.config.settings import load_settings
from market_pipeline.ingestion.company_loader import fetch_and_cache, load_to_lake, validate_records
from market_pipeline.sources.company_source import download_company_fundamentals, normalize_company_facts


def fact(start, end, val, filed, form="10-K"):
    f = {"end": end, "val": val, "filed": filed, "form": form}
    if start:
        f["start"] = start
    return f


FACTS = {
    "entityName": "Example Corp",
    "facts": {"us-gaap": {
        # newer concept covers FY2023-24; the old one only FY2022 -> merged by priority
        "RevenueFromContractWithCustomerExcludingAssessedTax": {"units": {"USD": [
            fact("2023-01-01", "2023-12-31", 120.0, "2024-02-01"),
            fact("2024-01-01", "2024-12-31", 150.0, "2025-02-01"),
            fact("2024-10-01", "2024-12-31", 40.0, "2025-02-01"),          # quarter inside a 10-K: ignored
            fact("2024-01-01", "2024-12-31", 151.0, "2024-08-01", "10-Q"),  # not a 10-K: ignored
        ]}},
        "Revenues": {"units": {"USD": [fact("2022-01-01", "2022-12-31", 100.0, "2023-02-01"),
                                       fact("2023-01-01", "2023-12-31", 999.0, "2024-02-01")]}},  # lower priority
        "NetIncomeLoss": {"units": {"USD": [
            fact("2022-01-01", "2022-12-31", 10.0, "2023-02-01"),
            fact("2023-01-01", "2023-12-31", 12.0, "2024-02-01"),
            fact("2023-01-01", "2023-12-31", 13.0, "2025-02-01"),          # restated later: newest filing wins
            fact("2024-01-01", "2024-12-31", 20.0, "2025-02-01"),
        ]}},
        "Assets": {"units": {"USD": [fact(None, "2024-12-31", 500.0, "2025-02-01")]}},
        "StockholdersEquity": {"units": {"USD": [fact(None, "2024-12-31", 80.0, "2025-02-01")]}},
        "EarningsPerShareDiluted": {"units": {"USD/shares": [fact("2024-01-01", "2024-12-31", 2.5, "2025-02-01")]}},
    }},
}


def test_normalize_one_record_per_fiscal_year():
    rows = {r["fiscal_period"]: r for r in normalize_company_facts("EXM", 42, FACTS)}
    assert list(rows) == ["FY2022", "FY2023", "FY2024"]
    assert rows["FY2022"]["revenue"] == 100.0                 # from the lower-priority concept
    assert rows["FY2023"]["revenue"] == 120.0                 # higher-priority concept wins
    assert rows["FY2023"]["net_income"] == 13.0               # restatement wins
    r = rows["FY2024"]
    assert (r["revenue"], r["net_income"], r["total_assets"], r["equity"], r["eps_diluted"]) == (150.0, 20.0, 500.0, 80.0, 2.5)
    assert r["company_id"] == "CIK0000000042" and r["source"] == "sec_edgar" and r["event_id"] == "sec-EXM-FY-2024-12-31"
    assert rows["FY2022"]["total_assets"] is None


def test_download_skips_etf_and_survives_one_failure():
    def fetcher(url, ua):
        assert ua == "test-agent x@example.org"
        if "CIK0000320193" in url:
            return FACTS
        raise OSError("boom")
    df, rep = download_company_fundamentals(["AAPL", "MSFT", "SPY"], "test-agent x@example.org", years=2,
                                            fetcher=fetcher, sleep=lambda s: None)
    assert rep["skipped"] == ["SPY"] and "MSFT" in rep["failed"] and rep["companies"] == 1
    assert list(df["fiscal_year"]) == [2023, 2024]  # last 2 years only
    assert set(df["symbol"]) == {"AAPL"}


def test_validate_records_drops_bad_rows():
    df = pd.DataFrame(normalize_company_facts("EXM", 42, FACTS))
    df.loc[0, "symbol"] = ""
    ok, dropped = validate_records(df)
    assert dropped == 1 and len(ok) == 2


def _settings(tmp_path):
    s = load_settings()
    return replace(s, company=replace(s.company, fundamentals_path=tmp_path / "f.parquet"),
                   data=replace(s.data, symbols=["AAPL"]))


def test_fetch_and_cache_falls_back_to_local_copy(tmp_path):
    s = _settings(tmp_path)
    df, rep = fetch_and_cache(s, fetcher=lambda url, ua: FACTS)
    assert rep["origin"] == "sec_api" and len(df) == 3 and s.company.fundamentals_path.exists()

    def offline(url, ua):
        raise OSError("no network")
    df2, rep2 = fetch_and_cache(s, fetcher=offline)
    assert rep2["origin"] == "local_cache" and len(df2) == 3


def test_load_to_lake_writes_parquet(tmp_path):
    written = {}

    class Store:
        def write_parquet(self, key, table):
            written[key] = table.num_rows
    s = _settings(tmp_path)
    rep = load_to_lake(s, store=Store(), fetcher=lambda url, ua: FACTS)
    assert written == {s.company.lake_key: 3} and rep["records"] == 3
