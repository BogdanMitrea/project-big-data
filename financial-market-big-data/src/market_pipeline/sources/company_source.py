"""SEC EDGAR company fundamentals (third data source: a different provider, API and data type than the price bars).

Data: the SEC "companyfacts" XBRL API (https://data.sec.gov/api/xbrl/companyfacts/CIK##########.json), public and free,
no account. SEC fair-access rules require a descriptive User-Agent with a contact and at most 10 requests/second; set
SEC_USER_AGENT to your own "name contact@domain" (see .env.example).

What we keep: annual figures from 10-K filings (fiscal years), one record per company and fiscal year:
revenue, net income, total assets, stockholders' equity and diluted EPS. A 10-K also repeats the previous years'
numbers; for each period we keep the most recently filed value, so later restatements (e.g. after a stock split)
win. ETFs (SPY) have no company filings and are skipped.
"""
from __future__ import annotations

import gzip
import json
import time
import urllib.request
from datetime import date
from typing import Callable

import pandas as pd

from market_pipeline.common.logging import get_logger

log = get_logger(__name__)

SOURCE_NAME = "sec_edgar"
API = "https://data.sec.gov/api/xbrl/companyfacts/CIK{cik:010d}.json"
TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"
# Central Index Keys of the default symbols (looked up from TICKERS_URL for any other symbol).
CIKS = {"AAPL": 320193, "MSFT": 789019, "GOOGL": 1652044, "AMZN": 1018724, "NVDA": 1045810, "META": 1326801,
        "TSLA": 1318605, "JPM": 19617, "XOM": 34088}
NO_FILINGS = {"SPY"}  # ETF: no 10-K

# XBRL concepts per field, in priority order (companies tag the same figure differently).
CONCEPTS = {
    "revenue": ["RevenueFromContractWithCustomerExcludingAssessedTax", "Revenues", "SalesRevenueNet",
                "RevenuesNetOfInterestExpense", "RevenueFromContractWithCustomerIncludingAssessedTax"],
    "net_income": ["NetIncomeLoss", "ProfitLoss"],
    "total_assets": ["Assets"],
    "equity": ["StockholdersEquity",
               "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest"],
    "eps_diluted": ["EarningsPerShareDiluted"],
}
FLOW = {"revenue", "net_income", "eps_diluted"}  # duration facts: must cover about one year
COLUMNS = ["event_id", "company_id", "symbol", "company_name", "event_timestamp", "source", "event_type",
           "fiscal_period", "fiscal_year", "period_end", "revenue", "net_income", "total_assets", "equity",
           "eps_diluted"]

Fetcher = Callable[[str, str], dict]


def http_get_json(url: str, user_agent: str) -> dict:
    req = urllib.request.Request(url, headers={"User-Agent": user_agent, "Accept-Encoding": "gzip"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        raw = resp.read()
        if resp.headers.get("Content-Encoding") == "gzip":
            raw = gzip.decompress(raw)
    return json.loads(raw)


def _annual_values(facts: dict, concepts: list[str], flow: bool) -> dict[str, tuple[float, str, int]]:
    """{period_end: (value, filed, fiscal_year)} from 10-K facts, first concept that has the period wins."""
    out: dict[str, tuple[float, str, int]] = {}
    gaap = facts.get("facts", {}).get("us-gaap", {})
    for concept in concepts:
        units = gaap.get(concept, {}).get("units", {})
        for unit_rows in units.values():
            found: dict[str, tuple[float, str, int]] = {}
            for f in unit_rows:
                if not str(f.get("form", "")).startswith("10-K") or "end" not in f or f.get("val") is None:
                    continue
                if flow:
                    if "start" not in f:
                        continue
                    days = (date.fromisoformat(f["end"]) - date.fromisoformat(f["start"])).days
                    if not 350 <= days <= 380:  # full fiscal year only (10-Ks also contain quarters)
                        continue
                prev = found.get(f["end"])
                if prev is None or f.get("filed", "") > prev[1]:  # latest filing wins (restatements)
                    found[f["end"]] = (float(f["val"]), f.get("filed", ""), int(f["end"][:4]))
            for end, v in found.items():
                out.setdefault(end, v)
    return out


def normalize_company_facts(symbol: str, cik: int, facts: dict) -> list[dict]:
    """One record per fiscal year (period end), matching schemas/company_event.schema.json."""
    per_field = {name: _annual_values(facts, concepts, name in FLOW) for name, concepts in CONCEPTS.items()}
    # fiscal years are defined by the income statement (revenue / net income periods)
    ends = sorted(set(per_field["revenue"]) | set(per_field["net_income"]))
    name = facts.get("entityName", symbol)
    rows = []
    for end in ends:
        filed = max(v[1] for f in per_field.values() if (v := f.get(end)))
        fy = int(end[:4])
        rows.append({
            "event_id": f"sec-{symbol}-FY-{end}", "company_id": f"CIK{cik:010d}", "symbol": symbol,
            "company_name": name, "event_timestamp": f"{filed}T00:00:00Z" if filed else f"{end}T00:00:00Z",
            "source": SOURCE_NAME, "event_type": "annual_report", "fiscal_period": f"FY{fy}", "fiscal_year": fy,
            "period_end": end,
            **{k: (per_field[k][end][0] if end in per_field[k] else None) for k in CONCEPTS},
        })
    return rows


def lookup_ciks(symbols: list[str], user_agent: str, fetcher: Fetcher = http_get_json) -> dict[str, int]:
    ciks = {s: CIKS[s] for s in symbols if s in CIKS}
    missing = [s for s in symbols if s not in ciks and s not in NO_FILINGS]
    if missing:
        try:
            table = fetcher(TICKERS_URL, user_agent)
            by_ticker = {row["ticker"].upper(): int(row["cik_str"]) for row in table.values()}
            ciks.update({s: by_ticker[s] for s in missing if s in by_ticker})
        except Exception as exc:
            log.warning("SEC ticker lookup failed", extra={"error": str(exc), "symbols": missing})
    return ciks


def download_company_fundamentals(symbols: list[str], user_agent: str, years: int = 6,
                                  fetcher: Fetcher = http_get_json,
                                  sleep: Callable[[float], None] = time.sleep) -> tuple[pd.DataFrame, dict]:
    """Fetch and normalize. Returns (DataFrame of the last `years` fiscal years per company, report)."""
    report = {"companies": 0, "skipped": [], "failed": {}}
    rows: list[dict] = []
    ciks = lookup_ciks([s.upper() for s in symbols], user_agent, fetcher)
    for sym in [s.upper() for s in symbols]:
        if sym not in ciks:
            report["skipped"].append(sym)
            continue
        try:
            facts = fetcher(API.format(cik=ciks[sym]), user_agent)
        except Exception as exc:  # one company failing must not lose the others
            report["failed"][sym] = str(exc)
            continue
        recs = sorted(normalize_company_facts(sym, ciks[sym], facts), key=lambda r: r["period_end"])[-years:]
        rows += recs
        report["companies"] += 1
        sleep(0.15)  # stay well under SEC's 10 requests/second
    df = pd.DataFrame(rows, columns=COLUMNS)
    report["records"] = len(df)
    return df, report
