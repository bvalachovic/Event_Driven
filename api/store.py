"""tasks.json, read and written under one lock.

This is the API's own database, and it is deliberately the least interesting
part of the project. It exists so the API has state of its own to own; the
things worth studying are in shared/consumer.py and notifier/state.py.

Everything goes through a single asyncio.Lock. FastAPI handles requests
concurrently, so two simultaneous POSTs could otherwise both read the file,
both append to their own copy, and the second write would silently erase the
first. One lock around the whole read-modify-write closes that.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from pathlib import Path
from typing import Any

from shared.events import now_iso

DATA_FILE = Path(__file__).parent / "data" / "tasks.json"

Task = dict[str, Any]


class TaskAlreadyDone(Exception):
    pass


class TaskNotFound(Exception):
    pass


class TaskStore:
    def __init__(self, path: Path = DATA_FILE):
        self.path = path
        self._lock = asyncio.Lock()

    # --- file plumbing ------------------------------------------------------

    def _read(self) -> list[Task]:
        if not self.path.exists():
            return []
        text = self.path.read_text(encoding="utf-8").strip()
        if not text:
            return []
        return json.loads(text)

    def _write(self, tasks: list[Task]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        # Write to a temp file and replace, so a crash mid-write cannot leave
        # behind a half-written, unparseable tasks.json.
        tmp = self.path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(tasks, indent=2), encoding="utf-8")
        tmp.replace(self.path)

    # --- operations ---------------------------------------------------------

    async def list_tasks(self, assignee: str | None = None, status: str | None = None) -> list[Task]:
        async with self._lock:
            tasks = self._read()
        if assignee:
            tasks = [t for t in tasks if t["assignee"] == assignee]
        if status:
            tasks = [t for t in tasks if t["status"] == status]
        return tasks

    async def add_task(self, name: str, assignee: str, assigned_by: str) -> Task:
        task: Task = {
            "task_id": str(uuid.uuid4()),
            "name": name,
            "assignee": assignee,
            "assigned_by": assigned_by,
            "status": "open",
            "created_at": now_iso(),
            "completed_at": None,
            "completed_by": None,
        }
        async with self._lock:
            tasks = self._read()
            tasks.append(task)
            self._write(tasks)
        return task

    async def complete_task(self, task_id: str, completed_by: str) -> Task:
        """Mark a task done. Raises TaskNotFound or TaskAlreadyDone.

        Finding the task and writing the change happen inside the same lock, so
        two clicks on "Mark done" at the same moment cannot both succeed -- the
        second one sees status == "done" and raises.
        """
        async with self._lock:
            tasks = self._read()
            for task in tasks:
                if task["task_id"] != task_id:
                    continue
                if task["status"] == "done":
                    raise TaskAlreadyDone(task_id)
                task["status"] = "done"
                task["completed_at"] = now_iso()
                task["completed_by"] = completed_by
                self._write(tasks)
                return task
            raise TaskNotFound(task_id)
