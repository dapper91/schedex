from typing import Optional

import pytest
import redis.asyncio as raio

from tests.types import AsyncFixture


@pytest.fixture(scope="session")
def redis_url(pytestconfig: pytest.Config) -> str:
    url: Optional[str] = pytestconfig.getoption("--redis-url", default=None, skip=True)
    if url is None:
        raise pytest.UsageError("--redis-url is required")

    return url


@pytest.fixture
async def redis_client(redis_url: str) -> AsyncFixture[raio.Redis]:
    async with raio.Redis.from_url(redis_url) as client:
        yield client
