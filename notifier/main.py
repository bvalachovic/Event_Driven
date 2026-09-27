"""The notifier: consumer group "notifier", and the bell's SSE stream.

It does not know that App B exists as a codebase, and App B does not know that
Kafka exists. The contract between them is one HTML fragment over one stream.

Note what this service never does: it never calls the API, and it never reads
tasks.json. Everything it knows, it learned from the topic.
"""

from __future__ import annotations

import logging
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from sse_starlette.sse import EventSourceResponse, ServerSentEvent

from notifier.state import BellState
from shared.bell import render_bell
from shared.consumer import ReplayingConsumer
from shared.events import Event, pretty
from shared.hub import Hub

logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(name)-18s  %(message)s")
log = logging.getLogger("notifier")

ALLOWED_ORIGIN = os.getenv("ALLOWED_ORIGIN", "http://localhost:8002")

state = BellState()
hub = Hub()


async def handle_event(event: Event, partition: int, offset: int) -> None:
    """One event in; zero or more bell redraws out.

    The partition and offset are logged on every message. Watching them is how
    you see replay happen: restart this service and the same offsets scroll
    past again from 0.
    """
    touched_users = state.apply(event)
    log.info(
        "consumed %-15s partition=%d offset=%d -> %s %s",
        event.event_type,
        partition,
        offset,
        {u: state.count_for(u) for u in sorted(touched_users)} or "(ignored)",
        pretty(event),
    )
    for user_id in touched_users:
        hub.publish(user_id, render_bell(state.count_for(user_id)))


consumer = ReplayingConsumer(
    group_id="notifier",
    on_event=handle_event,
    on_reset=state.reset,
    logger=log,
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await consumer.start()
    yield
    await consumer.stop()


app = FastAPI(title="Notifier", lifespan=lifespan)

# App B is served from a different port, which makes it a different origin, so
# the browser needs permission before it will open this stream. htmx sends its
# own HX-* request headers, which makes this a preflighted request -- hence
# allowing all headers rather than just the simple ones.
app.add_middleware(
    CORSMiddleware,
    allow_origins=[ALLOWED_ORIGIN],
    allow_methods=["GET"],
    allow_headers=["*"],
)


@app.get("/health")
async def health():
    return {"status": "ok", "open_tasks": {u: len(t) for u, t in state.open_tasks_by_user.items()}}


@app.get("/stream")
async def stream(request: Request, user: str = Query(...)):
    """One long-lived response per open tab.

    Subscribing happens *before* the first fragment is sent. If an event lands
    in that gap it queues up behind the initial render instead of being lost.
    """
    queue = hub.subscribe(user)

    async def fragments():
        try:
            # Send the current state straight away, so a page that loads long
            # after the last event still shows the right bell.
            yield ServerSentEvent(data=render_bell(state.count_for(user)))
            while True:
                yield ServerSentEvent(data=await queue.get())
        finally:
            hub.unsubscribe(user, queue)

    # No `event:` name on these messages. In htmx 4, an *unnamed* SSE message
    # is swapped into the connecting element's target; a *named* one is only
    # dispatched as a DOM event and swaps nothing. Naming these would silently
    # do nothing.
    return EventSourceResponse(fragments())
