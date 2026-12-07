from datetime import datetime, timezone

from market_pipeline.sources.historical_source import generate_sample, validate
from market_pipeline.sources.replay_source import ReplaySource
from market_pipeline.storage.raw_archiver import build_tables, object_key


def test_build_tables_partitions_by_event_date_and_keeps_ohlc():
    evs = list(ReplaySource(validate(generate_sample(["AAPL", "MSFT"], days=4))[0]).events())
    triples = [(e, 0, i) for i, e in enumerate(evs)]
    tables = build_tables(triples, datetime(2026, 1, 1, tzinfo=timezone.utc))
    assert len(tables) == 4 and sum(t.num_rows for t in tables.values()) == 8
    t = next(iter(tables.values()))
    assert {"open", "high", "low", "_kafka_offset", "_archived_at", "event_date"} <= set(t.column_names)
    assert set(t.column("event_date").to_pylist()) == {next(iter(tables))}


def test_object_key_is_offset_based_not_overwritten_by_new_replays():
    assert object_key("2024-01-02", 1, 10, 19) == "raw/event_date=2024-01-02/part-p1-10-19.parquet"
    assert object_key("2024-01-02", 1, 20, 29) != object_key("2024-01-02", 1, 10, 19)


def test_object_key_includes_session_so_restarted_offsets_never_collide():
    # after a topic is recreated, offsets restart at 0: a different archiver session must not reuse old keys
    a = object_key("2024-01-02", 0, 0, 19, session="20261012T000000Z")
    b = object_key("2024-01-02", 0, 0, 19, session="20261029T000000Z")
    assert a != b and a == "raw/event_date=2024-01-02/part-20261012T000000Z-p0-0-19.parquet"
