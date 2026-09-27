"""What the notifier knows: which tasks are open, per user.

The whole state is one dict of sets, and the badge number is the size of a set.

**Why a set and not a counter.** A counter would be the obvious choice --
increment on assigned, decrement on completed. It is also wrong. Kafka
guarantees at-least-once delivery, and this consumer replays the topic from
offset 0 on every restart, so it *will* see the same event more than once.
A counter would drift upward every time. Adding a task id to a set twice
leaves the set unchanged, so the count is a function of the history rather
than of how many times the history was read. That property is called
idempotency, and replay depends on it completely.
"""

from __future__ import annotations

from shared.events import TASK_ASSIGNED, TASK_COMPLETED, Event


class BellState:
    def __init__(self) -> None:
        # user_id -> set of open task ids
        self.open_tasks_by_user: dict[str, set[str]] = {}

    def reset(self) -> None:
        """Called before a replay, so history is not counted twice."""
        self.open_tasks_by_user.clear()

    def count_for(self, user_id: str) -> int:
        return len(self.open_tasks_by_user.get(user_id, ()))

    def apply(self, event: Event) -> set[str]:
        """Fold one event into the state. Returns the users whose count may
        have changed, so the caller knows whose bell to redraw."""

        if event.event_type == TASK_ASSIGNED:
            assignee = event.data.get("assignee")
            task_id = event.data.get("task_id")
            if not assignee or not task_id:
                return set()
            self.open_tasks_by_user.setdefault(assignee, set()).add(task_id)
            return {assignee}

        if event.event_type == TASK_COMPLETED:
            task_id = event.data.get("task_id")
            if not task_id:
                return set()
            # `task.completed` does not carry the assignee -- only who clicked
            # the button, which is not necessarily the same person. Rather
            # than guess, discard the id from every user's set. Discarding
            # from a set it was never in is a no-op, so this is safe and
            # stays idempotent.
            touched = set()
            for user_id, task_ids in self.open_tasks_by_user.items():
                if task_id in task_ids:
                    task_ids.discard(task_id)
                    touched.add(user_id)
            return touched

        # Any other event_type: ignore it. This is the line that lets new
        # event types be added to the topic without breaking the notifier.
        return set()
