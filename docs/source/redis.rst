Redis
-----

``schedex`` provides built-in Redis support through the redis_ library. The Redis extension implements
the event bus component using the Redis pub/sub mechanism, allowing scheduler and executor instances
to communicate across the scheduler cluster.

Unlike the MongoDB backend, Redis does not implement storage, scheduling, or locking, so it can be combined
with any storage backend such as the SQLAlchemy extension. Note that Redis pub/sub messages are not persisted
and are delivered only to instances subscribed at the moment of publishing, so events may be lost during
node restarts or network issues.

.. _redis: https://redis.io/

.. literalinclude:: ../examples/redis.py