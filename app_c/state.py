"""What App C knows: every open task, across all users.

Compare this with notifier/state.py. Same topic, same events, entirely
different state -- a set of ids per user there, an ordered table of task
details here. Neither consumer has any idea the other exists, and neither had
to be told that the other was being added.

That is the payoff of publishing events rather than calling services. The API
does not send a notification to the notifier and a row to the board. It says
"a task was assigned" once, and anyone who cares decides for themselves what
that means to them.
"""

from __future__ import annotations

from typing import Any

from shared.events import TASK_ASSIGNED, TASK_COMPLETED, Event


class BoardState:
    def __init__(self) -> None:
        # Insertion-ordered by default in Python 3.7+, and we replay in
        # offset order, so the board naturally lists tasks oldest first.
        self.open_tasks: dict[str, dict[str, Any]] = {}

    def reset(self) -> None:
        self.open_tasks.clear()

    def rows(self) -> list[dict[str, Any]]:
        return list(self.open_tasks.values())

    def apply(self, event: Event) -> bool:
        """Fold one event in. Returns True if the board changed.

        Both branches are idempotent: assigning writes the same dict entry
        twice, completing deletes an id that may already be gone. Replaying
        the topic from the start therefore always lands on the same board.
        """
        if event.event_type == TASK_ASSIGNED:
            task_id = event.data.get("task_id")
            if not task_id:
                return False
            row = {
                "task_id": task_id,
                "name": event.data.get("name", "(unnamed)"),
                "assignee": event.data.get("assignee", "unknown"),
                "created_at": event.data.get("created_at", ""),
            }
            changed = self.open_tasks.get(task_id) != row
            self.open_tasks[task_id] = row
            return changed

        if event.event_type == TASK_COMPLETED:
            task_id = event.data.get("task_id")
            if not task_id:
                return False
            return self.open_tasks.pop(task_id, None) is not None

        # Unknown event type -- ignore it, exactly as the notifier does.
        return False
