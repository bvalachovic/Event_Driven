"""Fan-out from one Kafka consumer to many browser tabs.

A service has exactly one consumer, but it may have any number of open pages.
The consumer updates state and then calls `publish()`; each connected browser
has its own asyncio.Queue and its own SSE response reading from it.

Channels keep the fan-out targeted. The notifier uses the user id as the
channel, so Person 2's bell update is not pushed down Person 1's stream.
App C has nothing to partition on and uses a single channel for everyone.
"""

from __future__ import annotations

import asyncio
import logging

log = logging.getLogger("hub")


class Hub:
    def __init__(self) -> None:
        self._subscribers: dict[str, set[asyncio.Queue[str]]] = {}

    def subscribe(self, channel: str) -> asyncio.Queue[str]:
        queue: asyncio.Queue[str] = asyncio.Queue()
        self._subscribers.setdefault(channel, set()).add(queue)
        log.info("subscriber joined %r (%d now)", channel, len(self._subscribers[channel]))
        return queue

    def unsubscribe(self, channel: str, queue: asyncio.Queue[str]) -> None:
        subscribers = self._subscribers.get(channel)
        if not subscribers:
            return
        subscribers.discard(queue)
        if not subscribers:
            del self._subscribers[channel]
        log.info("subscriber left %r", channel)

    def publish(self, channel: str, payload: str) -> None:
        """Hand the payload to every listener on this channel.

        Non-blocking on purpose: this is called from the Kafka consumer loop,
        and a slow or stuck browser must never be able to stall the consumer.
        """
        for queue in self._subscribers.get(channel, ()):
            queue.put_nowait(payload)
