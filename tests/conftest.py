import os

import pytest


def _service_available(host: str, port: int) -> bool:
    import socket

    try:
        with socket.create_connection((host, port), timeout=1):
            return True
    except OSError:
        return False


@pytest.fixture(scope="session")
def redis_available() -> bool:
    return _service_available("localhost", 6379)


@pytest.fixture(scope="session")
def db_available() -> bool:
    return _service_available("localhost", 5432)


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
def skip_without_redis(redis_available: bool):
    if not redis_available:
        pytest.skip("Redis not available on localhost:6379")


@pytest.fixture
def skip_without_db(db_available: bool):
    if not db_available:
        pytest.skip("TimescaleDB not available on localhost:5432")


@pytest.fixture(autouse=True)
def clear_settings_cache():
    from common.config import get_settings

    get_settings.cache_clear()
    yield
    get_settings.cache_clear()
