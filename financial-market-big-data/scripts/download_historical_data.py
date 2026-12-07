#!/usr/bin/env python3
"""Download daily OHLCV once via yfinance (no account needed), validate, save as Parquet.

If the download fails, any existing local dataset is left untouched and the pipeline keeps
working offline using it (or the synthetic sample).
"""
import argparse
import json
import sys

from market_pipeline.common.logging import configure_logging
from market_pipeline.config.settings import load_settings
from market_pipeline.sources.historical_source import download_yfinance, save_dataset, validate


def main() -> int:
    configure_logging()
    s = load_settings()
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--symbols", default=",".join(s.data.symbols))
    ap.add_argument("--years", type=int, default=s.data.history_years)
    ap.add_argument("--out", default=str(s.data.historical_path))
    a = ap.parse_args()
    from pathlib import Path
    try:
        raw = download_yfinance([x.strip().upper() for x in a.symbols.split(",")], a.years)
    except Exception as exc:  # network/provider failure must not destroy existing data
        print(f"download failed: {exc}\nExisting dataset (if any) is unchanged.", file=sys.stderr)
        return 1
    df, rep = validate(raw)
    save_dataset(df, Path(a.out))
    print(json.dumps({"out": a.out, "rows": rep.output_rows, "dropped": rep.dropped, "reasons": rep.reasons}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
