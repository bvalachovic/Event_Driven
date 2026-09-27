"""Phase 2. App C: a live board of every open task.

Added to a running system without a single line changing in the API, App A,
App B, or the notifier. It was given no new endpoint to call and no
registration step -- it subscribed to a topic that was already there, with its
own group id, and replayed it from offset 0 to catch up on everything that had
happened before it existed.

It also serves its own SSE stream from its own origin, so unlike the notifier
it needs no CORS configuration at all.
"""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from sse_starlette.sse import EventSourceResponse, ServerSentEvent

from app_c.state import BoardState
from shared.consumer import ReplayingConsumer
from shared.events import Event, pretty
from shared.hub import Hub
from shared.users import display_name

logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(name)-18s  %(message)s")
log = logging.getLogger("app_c")

# Everyone sees the same board, so a single channel is enough.
CHANNEL = "board"

state = BoardState()
hub = Hub()

templates = Jinja2Templates(directory="app_c/templates")
templates.env.globals["display_name"] = display_name


def render_board() -> str:
    """The table body as one line of HTML, ready to go down the stream."""
    html = templates.env.get_template("_board.html").render(tasks=state.rows())
    # Single line, for the same SSE framing reason as the bell fragment.
    return " ".join(html.split())


async def handle_event(event: Event, partition: int, offset: int) -> None:
    changed = state.apply(event)
    log.info(
        "consumed %-15s partition=%d offset=%d -> %d open %s",
        event.event_type, partition, offset, len(state.open_tasks), pretty(event),
    )
    if changed:
        hub.publish(CHANNEL, render_board())


consumer = ReplayingConsumer(
    group_id="task-board",  # A different group from the notifier's, which is
    on_event=handle_event,  # what makes Kafka deliver every message to both.
    on_reset=state.reset,
    logger=log,
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await consumer.start()
    yield
    await consumer.stop()


app = FastAPI(title="App C -- open tasks board", lifespan=lifespan)
app.mount("/static", StaticFiles(directory="static"), name="static")


@app.get("/health")
async def health():
    return {"status": "ok", "open_tasks": len(state.open_tasks)}


@app.get("/", response_class=HTMLResponse)
async def index(request: Request):
    return templates.TemplateResponse(
        request, "index.html", {"request": request, "tasks": state.rows()}
    )


@app.get("/stream")
async def stream():
    queue = hub.subscribe(CHANNEL)

    async def fragments():
        try:
            yield ServerSentEvent(data=render_board())
            while True:
                yield ServerSentEvent(data=await queue.get())
        finally:
            hub.unsubscribe(CHANNEL, queue)

    return EventSourceResponse(fragments())
