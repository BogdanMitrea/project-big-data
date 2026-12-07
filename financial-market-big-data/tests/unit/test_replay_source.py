from market_pipeline.ingestion.event_validator import validate_event
from market_pipeline.sources.historical_source import generate_sample, validate
from market_pipeline.sources.replay_source import SYNTHETIC, ReplaySource


def df():
    return validate(generate_sample(["AAPL", "MSFT", "SPY"], days=20))[0]


def test_events_are_canonical_and_sorted():
    evs = list(ReplaySource(df()).events())
    assert len(evs) == 60
    assert all(validate_event(e) == [] for e in evs)
    keys = [(e["event_timestamp"], e["symbol"]) for e in evs]
    assert keys == sorted(keys)
    assert all(e["source"] == "historical_replay" for e in evs)


def test_event_ids_stable_and_unique_across_replays():
    a = [e["event_id"] for e in ReplaySource(df()).events()]
    b = [e["event_id"] for e in ReplaySource(df().sample(frac=1, random_state=3)).events()]  # shuffled input
    assert a == b and len(set(a)) == len(a)


def test_symbol_filter_and_max_events():
    src = ReplaySource(df(), symbols=["aapl"], max_events=5)
    evs = list(src.events())
    assert len(evs) == 5 and {e["symbol"] for e in evs} == {"AAPL"}


def test_event_time_distinct_from_ingestion_time():
    e = next(ReplaySource(df()).events())
    assert e["event_timestamp"] < e["ingestion_timestamp"]  # 2024 observation, ingested "now"


def test_synthetic_identity_never_collides_with_real_ids():
    real = {e["event_id"] for e in ReplaySource(df()).events()}
    synth = list(ReplaySource(df(), **SYNTHETIC).events())
    assert real.isdisjoint({e["event_id"] for e in synth})
    assert {e["source"] for e in synth} == {"synthetic_replay"} and synth[0]["event_id"].startswith("synth-")
