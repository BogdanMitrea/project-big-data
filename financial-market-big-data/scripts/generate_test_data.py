#!/usr/bin/env python3
"""Generate the deterministic SYNTHETIC offline sample dataset (no network)."""
import argparse
import sys

from market_pipeline.common.logging import configure_logging
from market_pipeline.config.settings import load_settings
from market_pipeline.sources.historical_source import generate_sample, save_dataset, validate


def main() -> int:
    configure_logging()
    s = load_settings()
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--days", type=int, default=260)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--out", default=str(s.data.sample_path))
    a = ap.parse_args()
    df, rep = validate(generate_sample(s.data.symbols, days=a.days, seed=a.seed))
    from pathlib import Path
    save_dataset(df, Path(a.out))
    print(f"wrote {rep.output_rows} synthetic rows ({df.symbol.nunique()} symbols) to {a.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
