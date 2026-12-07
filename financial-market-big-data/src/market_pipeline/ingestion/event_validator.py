"""Validation of canonical market events against schemas/market_event.schema.json."""
from __future__ import annotations

import json
import math
from functools import lru_cache
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator

from market_pipeline.common.logging import get_logger
from market_pipeline.common.metrics import Counters
from market_pipeline.config.settings import project_root

log = get_logger(__name__)


@lru_cache(maxsize=None)
def _validator(schema_name: str) -> Draft202012Validator:
    path = project_root() / "schemas" / f"{schema_name}.schema.json"
    return Draft202012Validator(json.loads(Path(path).read_text(encoding="utf-8")))


def validate_event(event: dict[str, Any], schema: str = "market_event") -> list[str]:
    """Return a list of human-readable errors; empty list means the event is valid."""
    errors = [f"{'/'.join(map(str, e.path)) or '<root>'}: {e.message}" for e in _validator(schema).iter_errors(event)]
    # JSON Schema accepts NaN/Infinity as numbers in Python; reject them explicitly.
    for key in ("price", "volume"):
        v = event.get(key)
        if isinstance(v, float) and not math.isfinite(v):
            errors.append(f"{key}: must be finite")
    if isinstance(event.get("price"), bool) or isinstance(event.get("volume"), bool):
        errors.append("price/volume: booleans are not numbers")
    return errors


class DuplicateDetector:
    """Detects repeated event_id values within a bounded memory window (per-process)."""

    def __init__(self, max_size: int = 1_000_000):
        self._seen: dict[str, None] = {}
        self._max = max_size

    def is_duplicate(self, event_id: str) -> bool:
        if event_id in self._seen:
            return True
        self._seen[event_id] = None
        if len(self._seen) > self._max:
            self._seen.pop(next(iter(self._seen)))
        return False


def filter_valid(events, counters: Counters | None = None, detector: DuplicateDetector | None = None):
    """Yield valid, non-duplicate events; log and count everything else."""
    counters = counters if counters is not None else Counters()
    for ev in events:
        errs = validate_event(ev)
        if errs:
            counters.incr("invalid")
            log.warning("invalid event dropped", extra={"event_id": ev.get("event_id"), "errors": errs})
            continue
        if detector and detector.is_duplicate(ev["event_id"]):
            counters.incr("duplicate")
            log.warning("duplicate event dropped", extra={"event_id": ev["event_id"]})
            continue
        counters.incr("valid")
        yield ev
