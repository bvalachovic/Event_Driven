"""App A: assign a task. Viewed as Person 1.

This is a backend-for-frontend. The browser posts to *this* service, and this
service calls the API with httpx. Two reasons that is worth the extra hop:
the API stays pure JSON with no CORS configuration, and the browser never
needs to know the API exists.

App A knows nothing about bells, boards, or Kafka. It fills in a form.
"""

from __future__ import annotations

import logging
import os

import httpx
from fastapi import FastAPI, Form, Request
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

from shared.users import USERS, display_name

logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(name)-18s  %(message)s")
log = logging.getLogger("app_a")

API_BASE_URL = os.getenv("API_BASE_URL", "http://localhost:8000")
CURRENT_USER = os.getenv("CURRENT_USER", "person1")

app = FastAPI(title="App A -- assign a task")
app.mount("/static", StaticFiles(directory="static"), name="static")
templates = Jinja2Templates(directory="app_a/templates")


def _base_context(request: Request) -> dict:
    return {
        "request": request,
        "users": USERS,
        "current_user": CURRENT_USER,
        "current_user_name": display_name(CURRENT_USER),
    }


@app.get("/", response_class=HTMLResponse)
async def index(request: Request):
    return templates.TemplateResponse(
        request, "index.html", {**_base_context(request), "message": None, "error": None}
    )


@app.post("/submit", response_class=HTMLResponse)
async def submit(request: Request, name: str = Form(default=""), assignee: str = Form(...)):
    """Forward the form to the API, then re-render the whole form region.

    Re-rendering the region rather than just a message is how the text input
    gets cleared: the server sends back a fresh, empty form. No JavaScript.
    """
    message: str | None = None
    error: str | None = None

    if not name.strip():
        error = "Give the task a name."
    else:
        try:
            async with httpx.AsyncClient(base_url=API_BASE_URL, timeout=10) as client:
                response = await client.post(
                    "/tasks",
                    json={"name": name.strip(), "assignee": assignee, "assigned_by": CURRENT_USER},
                )
            if response.status_code == 201:
                message = f"Task assigned to {display_name(assignee)}."
                log.info("assigned %r to %s", name.strip(), assignee)
            else:
                error = _api_error(response)
        except httpx.HTTPError as exc:
            error = f"Could not reach the API: {exc}"

    return templates.TemplateResponse(
        request,
        "_form.html",
        {**_base_context(request), "message": message, "error": error},
    )


def _api_error(response: httpx.Response) -> str:
    try:
        detail = response.json().get("detail")
    except Exception:
        detail = None
    if isinstance(detail, list) and detail:  # pydantic validation errors
        detail = detail[0].get("msg")
    return str(detail or f"API returned {response.status_code}")
