Eventbus
--------

Event Sender
____________

An event sender is a component responsible for publishing events that describe actions or changes occurring
within a scheduler instance or across the scheduler cluster. It provides an interface for emitting events
to the configured event transport, making execution-related information available to other components or
external consumers. Events may represent job creation, updates, cancellation, task execution, completion,
failure, and other significant lifecycle changes.

Event Receiver
______________

An event receiver is a component responsible for consuming and processing events published by event senders.
It provides an interface for subscribing to event streams and receiving notifications about actions and changes
occurring within a scheduler instance or across the cluster. Event receivers allow applications to react
to scheduler activity, implement custom monitoring and logging, trigger additional workflows,
or integrate the library with external systems.

.. important::
    Event bus **doesn't guarantee event delivery** so that some of them may be lost
    during network issues or node failures or restarts.

The library provides the following built-in event bus implementations:

- **in-memory**: an in-process event bus intended for single-node applications and testing;
- **PostgreSQL**: an event bus built on top of the LISTEN/NOTIFY mechanism (psycopg_ backend);
- **MongoDB**: an event bus built on top of the change streams mechanism (pymongo_ backend);
- **Redis**: an event bus built on top of the pub/sub mechanism (redis_ backend).

A custom event bus implementation may be provided through the EventSender and EventReceiver interfaces.

The following example demonstrates an event bus implementation via PostgreSQL LISTEN / NOTIFY mechanism.

.. literalinclude:: ../examples/sqlalchemy.py

The event bus can also be built on top of the Redis pub/sub mechanism as shown below. Note that the storage
backend stays the same: Redis is used only for inter-node notifications.

.. literalinclude:: ../examples/redis.py

.. _psycopg: https://www.psycopg.org/psycopg3/docs/
.. _pymongo: https://pymongo.readthedocs.io/en/stable/index.html
.. _redis: https://redis.io/
