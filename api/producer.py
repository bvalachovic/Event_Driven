"""The system's one and only Kafka producer.

Nothing else publishes. App A and App B call this service over HTTP; browsers
never see Kafka at all. That is what makes the API the single writer of truth
for the `tasks` topic -- and what lets any number of consumers be added later
without the API being told about them.
"""

from __future__ import annotations

import asyncio
import logging

from aiokafka import AIOKafkaProducer

from shared.events import KAFKA_BOOTSTRAP_SERVERS, TOPIC, Event, encode, key_for, pretty

log = logging.getLogger("api.producer")


class EventProducer:
    def __init__(self) -> None:
        self._producer: AIOKafkaProducer | None = None

    async def start(self) -> None:
        self._producer = AIOKafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            # Wait for the broker to acknowledge the write before returning.
            # With acks=0 or 1 a publish could be reported as succeeded and
            # then be lost; "all" is the setting you want for events that
            # other services rebuild their state from.
            acks="all",
            enable_idempotence=True,
        )
        for attempt in range(1, 31):
            try:
                await self._producer.start()
                log.info("producer connected to %s", KAFKA_BOOTSTRAP_SERVERS)
                return
            except Exception as exc:
                log.warning("kafka not ready (attempt %d): %s", attempt, exc)
                await asyncio.sleep(2)
        raise RuntimeError(f"could not reach Kafka at {KAFKA_BOOTSTRAP_SERVERS}")

    async def stop(self) -> None:
        if self._producer:
            await self._producer.stop()

    async def publish(self, event: Event, task_id: str) -> None:
        """Publish one event, keyed by task_id.

        The key decides the partition. All events for one task share a key, so
        they share a partition, so they are delivered in the order they were
        written. Across different tasks there is no ordering guarantee, and
        none is needed.
        """
        assert self._producer is not None, "producer not started"
        metadata = await self._producer.send_and_wait(
            TOPIC, key=key_for(task_id), value=encode(event)
        )
        log.info(
            "published %-15s partition=%d offset=%d key=%s %s",
            event.event_type, metadata.partition, metadata.offset, task_id, pretty(event),
        )
