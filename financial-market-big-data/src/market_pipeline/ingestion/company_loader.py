"""Load SEC EDGAR fundamentals into the data lake.

Fundamentals change once a year per company, so they skip Kafka (built for continuous event streams) and go straight
to batch storage, like any reference dataset in a Lambda architecture:

    SEC EDGAR API -> validate (schemas/company_event.schema.json) -> local cache (Parquet) -> MinIO reference/

If SEC cannot be reached, the last local download is used, so the batch job still has fundamentals offline.
"""
from __future__ import annotations

import math

import pandas as pd
import pyarrow as pa

from market_pipeline.common.logging import get_logger
from market_pipeline.config.settings import Settings
from market_pipeline.ingestion.event_validator import validate_event
from market_pipeline.sources.company_source import COLUMNS, download_company_fundamentals, http_get_json

log = get_logger(__name__)


def validate_records(df: pd.DataFrame) -> tuple[pd.DataFrame, int]:
    """Drop records that fail the company_event schema. Returns (valid rows, number dropped)."""
    keep = []
    for rec in df.to_dict("records"):
        clean = {k: (v.item() if hasattr(v, "item") else v) for k, v in rec.items()}  # numpy -> Python types
        clean = {k: (None if isinstance(v, float) and not math.isfinite(v) else v) for k, v in clean.items()}
        if isinstance(clean.get("fiscal_year"), float):
            clean["fiscal_year"] = int(clean["fiscal_year"])
        errs = validate_event(clean, schema="company_event")
        if errs:
            log.warning("invalid company record dropped", extra={"event_id": rec.get("event_id"), "errors": errs})
        keep.append(not errs)
    return df[keep].reset_index(drop=True), len(keep) - sum(keep)


def fetch_and_cache(settings: Settings, fetcher=http_get_json) -> tuple[pd.DataFrame, dict]:
    """Download from SEC and refresh the local cache; fall back to the cache if the download fails."""
    c = settings.company
    symbols = settings.data.symbols
    try:
        df, report = download_company_fundamentals(symbols, c.user_agent, c.years, fetcher=fetcher)
    except Exception as exc:  # network failure: keep working from the cache
        df, report = pd.DataFrame(columns=COLUMNS), {"failed": {"*": str(exc)}, "companies": 0}
    df, report["invalid"] = validate_records(df)
    if len(df):
        c.fundamentals_path.parent.mkdir(parents=True, exist_ok=True)
        df.to_parquet(c.fundamentals_path, index=False)
        report["origin"] = "sec_api"
    elif c.fundamentals_path.exists():
        df = pd.read_parquet(c.fundamentals_path)
        report["origin"] = "local_cache"
    else:
        report["origin"] = "none"
    report["records"] = len(df)
    return df, report


def load_to_lake(settings: Settings, store=None, fetcher=http_get_json) -> dict:
    """fetch_and_cache + write the dataset to MinIO (replaces the previous copy). Returns a report."""
    df, report = fetch_and_cache(settings, fetcher)
    if df.empty:
        raise RuntimeError("No company data: SEC EDGAR could not be reached and there is no local copy yet. "
                           f"Details: {report.get('failed')}")
    if store is None:
        from market_pipeline.storage.object_store import ObjectStore
        store = ObjectStore.from_settings(settings)
    store.write_parquet(settings.company.lake_key, pa.Table.from_pandas(df, preserve_index=False))
    report["lake_key"] = settings.company.lake_key
    log.info("company fundamentals loaded", extra=report)
    return report
