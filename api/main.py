"""App 3: the API. JSON in, JSON out, no HTML.

It owns tasks.json and it is the only thing that publishes to Kafka. Notice
what is *not* here: no mention of the notifier, of App B's bell, or of App C's
board. The API's job ends the moment the event is on the topic. Consumers are
Kafka's problem, and adding one is not a change to this file.
"""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, field_validator

from api.producer import EventProducer
from api.store import TaskAlreadyDone, TaskNotFound, TaskStore
from shared.events import (
    TASK_ASSIGNED,
    TASK_COMPLETED,
    TaskAssignedData,
    TaskCompletedData,
    make_event,
)
from shared.users import is_known_user

logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(name)-18s  %(message)s")
log = logging.getLogger("api")

store = TaskStore()
producer = EventProducer()


@asynccontextmanager
async def lifespan(app: FastAPI):
    await producer.start()
    yield
    await producer.stop()


app = FastAPI(title="EDA demo API", lifespan=lifespan)


# --- request bodies ---------------------------------------------------------


class CreateTask(BaseModel):
    name: str
    assignee: str
    assigned_by: str

    @field_validator("name")
    @classmethod
    def name_not_blank(cls, v: str) -> str:
        v = v.strip()
        if not v:
            raise ValueError("name must not be empty")
        return v


class CompleteTask(BaseModel):
    completed_by: str


# --- endpoints --------------------------------------------------------------


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/tasks")
async def list_tasks(
    assignee: str | None = Query(default=None),
    status: str | None = Query(default=None),
):
    return await store.list_tasks(assignee=assignee, status=status)


@app.post("/tasks", status_code=201)
async def create_task(body: CreateTask):
    if not is_known_user(body.assignee):
        raise HTTPException(status_code=400, detail=f"unknown assignee {body.assignee!r}")
    if not is_known_user(body.assigned_by):
        raise HTTPException(status_code=400, detail=f"unknown user {body.assigned_by!r}")

    task = await store.add_task(body.name, body.assignee, body.assigned_by)

    # -------------------------------------------------------------------
    # LEARNING NOTE: the dual write.
    #
    # Two systems are being changed here -- tasks.json above, and the Kafka
    # topic below -- and there is no transaction spanning them. If this
    # process dies in between, the task exists in the file but no event was
    # ever published, so the bell never lights up and App C never sees it.
    # The file and the topic now disagree, permanently and silently.
    #
    # The standard fix is the *transactional outbox*: write the row and the
    # pending event in one local transaction, and have a separate relay
    # publish from the outbox table and mark it sent. Kafka Connect's Debezium
    # is the usual off-the-shelf version.
    #
    # Deliberately not fixed here. Leaving the bug visible is the point -- see
    # "Out of scope and possible future phases" in the plan.
    # -------------------------------------------------------------------
    event = make_event(
        TASK_ASSIGNED,
        TaskAssignedData(
            task_id=task["task_id"],
            name=task["name"],
            assignee=task["assignee"],
            assigned_by=task["assigned_by"],
            created_at=task["created_at"],
        ),
    )
    await producer.publish(event, task["task_id"])
    return task


@app.post("/tasks/{task_id}/complete")
async def complete_task(task_id: str, body: CompleteTask):
    try:
        task = await store.complete_task(task_id, body.completed_by)
    except TaskNotFound:
        raise HTTPException(status_code=404, detail="task not found")
    except TaskAlreadyDone:
        raise HTTPException(status_code=409, detail="task is already done")

    # Same dual-write gap as above.
    event = make_event(
        TASK_COMPLETED,
        TaskCompletedData(
            task_id=task["task_id"],
            completed_by=task["completed_by"],
            completed_at=task["completed_at"],
        ),
    )
    await producer.publish(event, task["task_id"])
    return task
