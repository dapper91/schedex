import contextlib as cl
import logging
from types import TracebackType
from typing import AsyncGenerator, AsyncIterator, Optional, Self

from redis.asyncio import Redis
from redis.asyncio.client import PubSub
from redis.exceptions import RedisError

from schedex import Event, EventReceiver, EventSender

logger = logging.getLogger(__name__)


class RedisEventSender(EventSender):
    """
    Redis event sender.

    :param client: redis async client
    :param channel: channel to publish events to
    """

    def __init__(self, client: Redis, channel: str = "schedex_events") -> None:
        self._client = client
        self._channel = channel

    async def send(self, event: Event) -> None:
        await self._client.publish(self._channel, event.serialize())
        logger.debug("sent event: %s", event)


class EventSource(AsyncIterator[Event]):
    """
    Redis event source.

    :param pubsub: pubsub instance subscribed to the events channel
    """

    def __init__(self, pubsub: PubSub):
        self._pubsub = pubsub
        self._messages = pubsub.listen()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: Optional[type[BaseException]],
        exc_value: Optional[BaseException],
        traceback: Optional[TracebackType],
    ) -> Optional[bool]:
        await self._pubsub.aclose()
        return False

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> Event:
        while True:
            try:
                message = await anext(self._messages)
            except StopAsyncIteration:
                # the message stream dies when a blocked read is cancelled (e.g. by
                # a consumer timeout); restore the stream while the subscription holds
                if not self._pubsub.subscribed:
                    raise

                self._messages = self._pubsub.listen()
                continue

            if (data := message.get("data")) is None:
                continue

            event = Event.deserialize(data)
            logger.debug("received event: %s", event)

            return event


class RedisEventReceiver(EventReceiver):
    """
    Redis event receiver.

    The receiver relies on the redis-py retry layer to restore the subscription
    after a temporary connection loss. If the connection can't be restored the
    error is raised to the consumer which is responsible for reconnecting
    (e.g. the executor error guard does that).

    :param client: redis async client
    :param channel: channel to subscribe events on
    """

    def __init__(self, client: Redis, channel: str = "schedex_events") -> None:
        self._client = client
        self._channel = channel

    @cl.asynccontextmanager
    async def connect(self) -> AsyncGenerator[AsyncIterator[Event], None]:
        logger.info("connecting to event source ...")

        pubsub = self._client.pubsub(ignore_subscribe_messages=True)
        try:
            await pubsub.subscribe(self._channel)
        except BaseException:
            # release the connection acquired by the failed subscription
            with cl.suppress(RedisError):
                await pubsub.aclose()
            raise

        try:
            async with EventSource(pubsub) as source:
                logger.info("event source configured")
                yield source
        finally:
            logger.info("event source connection closed")
