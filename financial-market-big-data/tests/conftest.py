"""Shared test setup: load .env (local, gitignored) so integration tests reach host-mapped services."""
import os
import socket
from pathlib import Path

import pytest

_env = Path(__file__).resolve().parents[1] / ".env"
if _env.exists():
    for line in _env.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            os.environ.setdefault(k, v)


def _reachable(host: str, port: int) -> bool:
    try:
        with socket.create_connection((host, port), timeout=1):
            return True
    except OSError:
        return False


@pytest.fixture(scope="session")
def require_kafka():
    from market_pipeline.config.settings import load_settings
    host, port = load_settings().kafka.bootstrap_servers.split(":")
    if not _reachable(host, int(port)):
        pytest.skip("Kafka not reachable (docker compose up -d kafka)")


@pytest.fixture(scope="session")
def require_minio():
    from urllib.parse import urlparse
    from market_pipeline.config.settings import load_settings
    u = urlparse(load_settings().minio.endpoint)
    if not _reachable(u.hostname, u.port or 9000):
        pytest.skip("MinIO not reachable (docker compose up -d minio)")


@pytest.fixture(scope="session")
def require_redis():
    from market_pipeline.config.settings import load_settings
    s = load_settings().redis
    if not _reachable(s.host, s.port):
        pytest.skip("Redis not reachable (docker compose up -d redis)")
