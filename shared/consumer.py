"""A Kafka consumer that rebuilds its state by replaying the topic.

Both the notifier and App C use this. Read it once and you have read both of
them -- the only things that differ between the two services are the group id
they pass in and the state they build from the events.

The central idea: **the topic is the source of truth.** Neither consumer has a
database. They hold their state in memory, which means a restart wipes it, and
that is fine, because on startup they read the topic from offset 0 and
reconstruct it. This is why the retention on `tasks` is set to -1 (keep
forever): the moment Kafka deletes old messages, this stops working.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Awaitable, Callable

from aiokafka import AIOKafkaConsumer
from aiokafka.abc import ConsumerRebalanceListener

from shared.events import KAFKA_BOOTSTRAP_SERVERS, TOPIC, Event, decode


class _ReplayFromStart(ConsumerRebalanceListener):
    """Rewinds to offset 0 whenever partitions are assigned to us.

    Normally a consumer group *remembers* where it got to, so a restarting
    consumer picks up where it left off. That is what you want for a service
    that writes to a database. It is exactly what we do NOT want here: our
    state lives in memory and vanished when the process did, so resuming from
    the last committed offset would leave the bell permanently wrong.

    So we do two things: turn off offset commits entirely (see below), and
    seek back to the beginning every time we are assigned partitions. The
    group id still matters -- it is what makes Kafka deliver every message to
    the notifier *and* to App C independently, rather than splitting the
    messages between them.
    """

    def __init__(self, consumer: AIOKafkaConsumer, on_reset, log: logging.Logger):
        self._consumer = consumer
        self._on_reset = on_reset
        self._log = log

    async def on_partitions_revoked(self, revoked):
        if revoked:
            self._log.info("partitions revoked: %s", sorted(str(p) for p in revoked))

    async def on_partitions_assigned(self, assigned):
        self._log.info("partitions assigned: %s", sorted(str(p) for p in assigned))
        # Throw away whatever we had built. We are about to rebuild it from
        # scratch, and keeping the old state would double-count everything.
        self._on_reset()
        if assigned:
            await self._consumer.seek_to_beginning(*assigned)
            self._log.info("rewound to offset 0 -- replaying history")


class ReplayingConsumer:
    """Subscribes to `tasks`, replays it from the start, then follows it live.

    `on_event` is awaited once per decoded event, in partition order. It is
    given the event plus the partition and offset it came from, because seeing
    those numbers in the logs is half the point of this exercise.
    """

    def __init__(
        self,
        group_id: str,
        on_event: Callable[[Event, int, int], Awaitable[None]],
        on_reset: Callable[[], None],
        logger: logging.Logger | None = None,
    ):
        self.group_id = group_id
        self._on_event = on_event
        self._on_reset = on_reset
        self._log = logger or logging.getLogger(group_id)
        self._consumer: AIOKafkaConsumer | None = None
        self._task: asyncio.Task | None = None

    async def start(self) -> None:
        self._consumer = AIOKafkaConsumer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            group_id=self.group_id,
            # Each consumer group gets its own copy of every message. The
            # notifier reading an event does not consume it away from App C.
            #
            # No commits: we never want to resume from a saved position, and
            # committing would only create the illusion that we could.
            enable_auto_commit=False,
            # Only used if we somehow have no position at all; the rebalance
            # listener above is what actually guarantees a full replay.
            auto_offset_reset="earliest",
        )

        # The broker may still be coming up. Retry rather than crash-loop.
        for attempt in range(1, 31):
            try:
                await self._consumer.start()
                break
            except Exception as exc:
                self._log.warning("kafka not ready (attempt %d): %s", attempt, exc)
                await asyncio.sleep(2)
        else:
            raise RuntimeError(f"could not reach Kafka at {KAFKA_BOOTSTRAP_SERVERS}")

        self._consumer.subscribe(
            [TOPIC],
            listener=_ReplayFromStart(self._consumer, self._on_reset, self._log),
        )
        self._log.info("consumer group %r subscribed to %r", self.group_id, TOPIC)
        self._task = asyncio.create_task(self._run(), name=f"consume-{self.group_id}")

    async def _run(self) -> None:
        assert self._consumer is not None
        try:
            async for msg in self._consumer:
                event = decode(msg.value)
                if event is None:
                    # Unreadable message. Log it and move on; blocking here
                    # would stop the consumer forever on one bad byte.
                    self._log.warning(
                        "skipping undecodable message at %s[%d] offset %d",
                        msg.topic, msg.partition, msg.offset,
                    )
                    continue
                try:
                    await self._on_event(event, msg.partition, msg.offset)
                except Exception:
                    self._log.exception(
                        "handler failed for %s at partition %d offset %d",
                        event.event_type, msg.partition, msg.offset,
                    )
        except asyncio.CancelledError:
            raise
        except Exception:
            self._log.exception("consumer loop died")

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        if self._consumer:
            await self._consumer.stop()
        self._log.info("consumer group %r stopped", self.group_id)
