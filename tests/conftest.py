import os

import pytest


def _service_available(host: str, port: int) -> bool:
    import socket

    try:
        with socket.create_connection((host, port), timeout=1):
            return True
    except OSError:
        return False


@pytest.fixture
def redis_url() -> str:
    return os.getenv("REDIS_URL", "redis://localhost:6379/0")


@pytest.fixture
def database_url() -> str:
    return os.getenv(
        "DATABASE_URL",
        "postgresql://telemetry:telemetry@localhost:5432/telemetry",
    )


@pytest.fixture
def skip_without_redis(redis_url: str):
    if not _service_available("localhost", 6379):
        pytest.skip("Redis not available on localhost:6379")


@pytest.fixture
def skip_without_db(database_url: str):
    if not _service_available("localhost", 5432):
        pytest.skip("TimescaleDB not available on localhost:5432")
