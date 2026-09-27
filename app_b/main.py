"""App B: the nav bar with the bell. Viewed as Person 2.

Two very different paths meet on this page:

  * Request/response. The task panel and the "Mark done" button call this
    backend, which calls the API. Ordinary, synchronous, initiated by a click.

  * Event-driven. The bell itself is never touched by this service after the
    first render. It is driven entirely by the notifier's SSE stream, which is
    driven by the topic.

That split is the whole lesson. Marking a task done does not update the bell.
The *event* that results from marking it done updates the bell -- which is why
the bell also updates when Person 1 assigns something from App A, with nobody
touching this page at all.
"""

from __future__ import annotations

import logging
import os

import httpx
from fastapi import FastAPI, Request, Response
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

from shared.bell import render_bell
from shared.users import display_name

logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(name)-18s  %(message)s")
log = logging.getLogger("app_b")

API_BASE_URL = os.getenv("API_BASE_URL", "http://localhost:8000")
CURRENT_USER = os.getenv("CURRENT_USER", "person2")
# The URL the *browser* connects to, not the one this container would use.
NOTIFIER_PUBLIC_URL = os.getenv("NOTIFIER_PUBLIC_URL", "http://localhost:8003")

app = FastAPI(title="App B -- bell")
app.mount("/static", StaticFiles(directory="static"), name="static")
templates = Jinja2Templates(directory="app_b/templates")


@app.get("/", response_class=HTMLResponse)
async def index(request: Request):
    return templates.TemplateResponse(
        request,
        "index.html",
        {
            "request": request,
            "current_user": CURRENT_USER,
            "current_user_name": display_name(CURRENT_USER),
            "stream_url": f"{NOTIFIER_PUBLIC_URL}/stream?user={CURRENT_USER}",
            # A placeholder bell for the moment before the stream connects.
            # Rendered from the same template the notifier uses, so it cannot
            # drift out of sync with what arrives over SSE. It shows zero
            # rather than a guess -- the notifier is the authority on the
            # count, and its first message overwrites this within a moment.
            "initial_bell": render_bell(0),
        },
    )


@app.get("/tasks-panel", response_class=HTMLResponse)
async def tasks_panel(request: Request):
    """The dropdown contents, fetched when the popover opens."""
    try:
        async with httpx.AsyncClient(base_url=API_BASE_URL, timeout=10) as client:
            response = await client.get(
                "/tasks", params={"assignee": CURRENT_USER, "status": "open"}
            )
            response.raise_for_status()
            tasks = response.json()
    except httpx.HTTPError as exc:
        log.warning("could not load tasks: %s", exc)
        return templates.TemplateResponse(
            request, "_panel.html", {"request": request, "tasks": [], "error": str(exc)}
        )

    tasks.sort(key=lambda t: t["created_at"])
    return templates.TemplateResponse(
        request, "_panel.html", {"request": request, "tasks": tasks, "error": None}
    )


@app.post("/tasks/{task_id}/complete")
async def complete(task_id: str):
    """Tell the API the task is done, then get out of the way.

    On success this returns an empty 200. The button's hx-swap="delete"
    removes the list item, and that is all App B does. The badge is left
    alone on purpose -- the notifier will push a new bell when it sees the
    `task.completed` event come back around through Kafka.
    """
    try:
        async with httpx.AsyncClient(base_url=API_BASE_URL, timeout=10) as client:
            response = await client.post(
                f"/tasks/{task_id}/complete", json={"completed_by": CURRENT_USER}
            )
    except httpx.HTTPError as exc:
        log.warning("complete failed: %s", exc)
        return HTMLResponse(f'<li class="task"><span class="msg msg--error">{exc}</span></li>', status_code=502)

    if response.status_code == 200:
        log.info("completed task %s", task_id)
        return Response(status_code=200)

    if response.status_code == 409:
        # Already done -- somebody else got there first. Removing the row is
        # still the right outcome, so treat it as success.
        log.info("task %s was already done", task_id)
        return Response(status_code=200)

    return HTMLResponse(
        f'<li class="task"><span class="msg msg--error">Could not complete task ({response.status_code}).</span></li>',
        status_code=502,
    )
