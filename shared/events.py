"""The contract between the producer (the API) and every consumer.

This module is the single place that defines what an event looks like. The API
imports it to publish; the notifier and App C import it to interpret. Nothing
else in the system knows the wire format.

Two ideas are worth pausing on:

1. The *envelope*. Every message has the same outer shape -- an id, a type, a
   timestamp, and a `data` payload whose shape depends on the type. Consumers
   can read the envelope of any message, even one carrying a payload they have
   never seen, which is what makes point 2 possible.

2. *Ignore what you don't recognise.* A consumer that skips unknown
   `event_type` values keeps working when a new event type is added to the
   topic. That is what lets App C appear in Phase 2 without anyone touching
   the notifier, and what would let a `task.seen` event be added later without
   touching either of them.
"""

from __future__ import annotations

import json
import os
import uuid
from datetime import datetime, timezone
from typing import Any

from pydantic import BaseModel, Field

# --- Kafka settings ---------------------------------------------------------

# One topic for the whole system. Every event about a task goes here.
TOPIC = "tasks"

# Inside Docker Compose this resolves to the broker container. Override with
# localhost:29092 when running a service directly on your host.
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

# --- Event types ------------------------------------------------------------

TASK_ASSIGNED = "task.assigned"
TASK_COMPLETED = "task.completed"


def now_iso() -> str:
    """UTC, ISO-8601, with a trailing Z. Timestamps in events should never be
    local time -- the producer and the consumer may not share a timezone."""
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


# --- Payloads ---------------------------------------------------------------


class TaskAssignedData(BaseModel):
    task_id: str
    name: str
    assignee: str
    assigned_by: str
    created_at: str


class TaskCompletedData(BaseModel):
    task_id: str
    completed_by: str
    completed_at: str


# --- Envelope ---------------------------------------------------------------


class Event(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    event_type: str
    occurred_at: str = Field(default_factory=now_iso)
    # Left as a plain dict rather than a union of payload models. A consumer
    # must be able to parse the envelope of an event type it does not know,
    # and a strict union here would reject those messages outright.
    data: dict[str, Any]


def make_event(event_type: str, data: BaseModel) -> Event:
    return Event(event_type=event_type, data=data.model_dump())


def encode(event: Event) -> bytes:
    """Events travel as UTF-8 JSON. A real system would likely use Avro or
    Protobuf with a schema registry; JSON is chosen here so you can read the
    messages with your eyes in the Kafka UI."""
    return event.model_dump_json().encode("utf-8")


def decode(raw: bytes) -> Event | None:
    """Return the event, or None if the message is unreadable.

    A consumer must never die on one bad message: the offset would never
    advance and the consumer would be stuck on it forever. Skipping is the
    right move for a demo. A real system would route it to a dead-letter topic.
    """
    try:
        return Event.model_validate_json(raw)
    except Exception:
        return None


def key_for(task_id: str) -> bytes:
    """Kafka partitions by message key. Using task_id as the key guarantees
    that `task.assigned` and `task.completed` for the same task land on the
    same partition, and Kafka only guarantees ordering *within* a partition.
    Without this, a consumer could see a task completed before it was assigned.
    """
    return task_id.encode("utf-8")


def pretty(event: Event) -> str:
    """Compact one-line form for logs."""
    return json.dumps({"type": event.event_type, "data": event.data}, separators=(",", ":"))
