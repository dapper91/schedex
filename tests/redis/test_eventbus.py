import asyncio
import datetime as dt
import uuid

import pytest
import redis.asyncio as raio
from redis.exceptions import ConnectionError as RedisConnectionError

from schedex.contrib.redis import RedisEventReceiver, RedisEventSender
from schedex.eventbus import Event, EventKind

pytestmark = pytest.mark.redis


@pytest.mark.no_leaks
@pytest.mark.timeout(1.0)
async def test_event_bus(redis_client: raio.Redis):
    sender = RedisEventSender(redis_client)
    receiver = RedisEventReceiver(redis_client)

    expected_events = [
        Event(id=uuid.uuid4().hex, timestamp=dt.datetime.now(tz=dt.timezone.utc), kind=EventKind.JobReady),
        Event(id=uuid.uuid4().hex, timestamp=dt.datetime.now(tz=dt.timezone.utc), kind=EventKind.TaskReady),
    ]
    async with receiver.connect() as event_source:
        for event in expected_events:
            await sender.send(event)

        for expected_event in expected_events:
            actual_event = await anext(event_source)
            assert actual_event == expected_event


@pytest.mark.timeout(10.0)
async def test_event_bus_survives_cancelled_reads(redis_client: raio.Redis):
    sender = RedisEventSender(redis_client)
    receiver = RedisEventReceiver(redis_client)

    expected_event = Event(id=uuid.uuid4().hex, timestamp=dt.datetime.now(tz=dt.timezone.utc), kind=EventKind.TaskReady)

    async with receiver.connect() as event_source:
        # consumer timeouts cancel blocked reads killing the underlying message stream;
        # the source must restore the stream instead of finishing the iteration
        for _ in range(3):
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(anext(event_source), timeout=0.1)

        await sender.send(expected_event)

        actual_event = await asyncio.wait_for(anext(event_source), timeout=5)
        assert actual_event == expected_event


@pytest.mark.timeout(10.0)
async def test_event_bus_channel_isolation(redis_client: raio.Redis):
    receiver = RedisEventReceiver(redis_client, channel="test_events_a")
    sender = RedisEventSender(redis_client, channel="test_events_a")
    other_sender = RedisEventSender(redis_client, channel="test_events_b")

    expected_event = Event(id=uuid.uuid4().hex, timestamp=dt.datetime.now(tz=dt.timezone.utc), kind=EventKind.JobReady)

    async with receiver.connect() as event_source:
        await other_sender.send(Event(kind=EventKind.TaskReady))

        with pytest.raises(TimeoutError):
            await asyncio.wait_for(anext(event_source), timeout=0.5)

        await sender.send(expected_event)

        actual_event = await asyncio.wait_for(anext(event_source), timeout=5)
        assert actual_event == expected_event


@pytest.mark.timeout(5.0)
async def test_event_receiver_connect_failure():
    client = raio.Redis.from_url("redis://localhost:1/0")
    try:
        receiver = RedisEventReceiver(client)

        with pytest.raises(RedisConnectionError):
            async with receiver.connect():
                pass
    finally:
        await client.aclose()
