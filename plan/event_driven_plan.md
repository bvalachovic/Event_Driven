# Event-Driven Architecture Learning App — Build Plan

## Purpose

A deliberately small project for learning event-driven architecture (EDA) with Kafka. Keep everything as simple as possible: the goal is to see events flow between decoupled services, not to build production software.

Core scenario: **Person 1** assigns a task to **Person 2** in App A. Person 2's bell icon in App B lights up gold with a count badge. Person 2 marks the task done, and the bell updates. In Phase 2, App C shows a live board of open tasks that updates from the same events without any changes to existing services.

## Guidance for the implementing agent

- Favor clarity over cleverness. This is a teaching codebase; readable code and comments explaining *why* (especially around Kafka concepts) matter more than abstraction.
- Build in the order given under "Build order." Get each step running end to end before moving on.
- Do not add auth, a real database, ORMs, or frontend build tooling. No npm, no bundlers.
- htmx 4 is still in development. Before writing htmx markup, check the current docs at https://four.htmx.org, especially the `hx-sse` extension page. Do not rely on htmx 2 SSE syntax (`sse-connect`, `sse-swap`); it has changed.
- When something here conflicts with current library docs, follow the docs and leave a comment noting the deviation.

## Architecture

```
 App A (form)                                      App B (nav + bell)
   │  POST                                            ▲ SSE (bell fragment)
   ▼                                                  │
 App 3: API ──publish──▶ Kafka topic "tasks" ──▶ Notifier (group: notifier)
   ▲  (tasks.json)                     │
   │  POST complete                    └──────▶ App C board (group: task-board)   [Phase 2]
 App B (Mark done)                                    │ SSE (list fragment)
                                                      ▼
                                                  App C page
```

Key principles:

- **App 3 (the API) is the only Kafka producer.** Browsers never talk to Kafka.
- **The API does not know who consumes its events.** The notifier and App C are added without touching the API.
- **Each consumer uses its own consumer group**, so each receives every event independently.
- **Consumers keep their state in memory and rebuild it by replaying the topic from the beginning on startup.** The topic is the source of truth for derived state.

## Stack

- Python 3.12
- FastAPI + uvicorn for every service
- `aiokafka` for Kafka producers/consumers (async, fits FastAPI)
- `sse-starlette` for Server-Sent Events endpoints
- Jinja2 for HTML templates and fragments
- `httpx` for server-to-server calls from UI backends to the API
- `pydantic` for request and event models
- htmx 4 (loaded from CDN, e.g. `htmx.org@next`) plus its `hx-sse` extension
- Docker Compose for everything, with Kafka in single-node KRaft mode (no ZooKeeper)
- Optional: a Kafka web UI container (e.g. kafbat/kafka-ui) to inspect topics and messages while learning

## Services and ports

| Service   | Role                                              | Port |
|-----------|---------------------------------------------------|------|
| kafka     | Single-node broker                                | 9092 internal, 29092 host |
| api       | App 3: JSON API, `tasks.json`, Kafka producer     | 8000 |
| app-a     | Task assignment form (UI + thin backend)          | 8001 |
| app-b     | Nav bar with bell, dropdown, "Mark done"          | 8002 |
| notifier  | Kafka consumer, serves bell SSE stream            | 8003 |
| app-c     | Phase 2: open tasks board, own consumer + SSE     | 8004 |

## Repository layout

```
eda-demo/
  docker-compose.yml
  README.md
  shared/
    events.py          # topic name, event envelope + payload models, kafka settings
    users.py           # hardcoded users: person1, person2
  api/                 # App 3
    main.py
    store.py           # tasks.json read/write with an asyncio.Lock
    producer.py
    data/tasks.json
  app_a/
    main.py
    templates/
  app_b/
    main.py
    templates/
  notifier/
    main.py
    consumer.py
    templates/bell.html
  app_c/               # Phase 2
    main.py
    consumer.py
    templates/
```

Each service gets its own small `requirements.txt` and `Dockerfile`, or share one base image. Keep it simple.

## Users

Hardcode two users in `shared/users.py`:

- `person1`: display name "Person 1" (uses App A)
- `person2`: display name "Person 2" (uses App B)

App B is always viewed as `person2` (configurable with an env var).

## Kafka

- One topic: `tasks`. 3 partitions, replication factor 1.
- Message key: `task_id`. This keeps all events for one task in order on one partition.
- Set topic retention to unlimited (`retention.ms = -1`) so replay always works.
- Create the topic explicitly at startup (an init container or a small script) rather than relying on auto-create.

Starting-point Compose environment for the official `apache/kafka` image (verify against current image docs):

```yaml
kafka:
  image: apache/kafka:latest
  ports: ["29092:29092"]
  environment:
    KAFKA_NODE_ID: 1
    KAFKA_PROCESS_ROLES: broker,controller
    KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093,EXTERNAL://0.0.0.0:29092
    KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092,EXTERNAL://localhost:29092
    KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,EXTERNAL:PLAINTEXT
    KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
    KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
    KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
    KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
    KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
    KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
    KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
    KAFKA_LOG_RETENTION_MS: -1
```

Services inside Compose connect to `kafka:9092`. Tools on the host connect to `localhost:29092`.

## Events

All events use a common envelope, defined once in `shared/events.py`:

```json
{
  "event_id": "uuid4",
  "event_type": "task.assigned",
  "occurred_at": "2026-09-23T14:05:00Z",
  "data": { }
}
```

### `task.assigned`

```json
{ "task_id": "uuid4", "name": "Review Q3 report", "assignee": "person2", "assigned_by": "person1", "created_at": "ISO-8601" }
```

### `task.completed`

```json
{ "task_id": "uuid4", "completed_by": "person2", "completed_at": "ISO-8601" }
```

Consumers must ignore unknown `event_type` values. This lets new event types be added later without breaking anything.

## App 3: API (port 8000)

A JSON API with no HTML. It owns `tasks.json`.

### Task record in `tasks.json`

```json
{
  "task_id": "uuid4",
  "name": "Review Q3 report",
  "assignee": "person2",
  "assigned_by": "person1",
  "status": "open",
  "created_at": "ISO-8601",
  "completed_at": null,
  "completed_by": null
}
```

`status` is `"open"` or `"done"`. Store the file as a JSON array. Guard all reads and writes with a single `asyncio.Lock`.

### Endpoints

- `POST /tasks` with body `{ "name", "assignee", "assigned_by" }`.
  1. Validate that `name` is non-empty and `assignee` is a known user.
  2. Append the task to `tasks.json`.
  3. Publish `task.assigned`.
  4. Return `201` with the task.
- `GET /tasks?assignee=person2&status=open` returns a filtered list. Both params are optional.
- `POST /tasks/{task_id}/complete` with body `{ "completed_by" }`.
  1. Return `404` if the task doesn't exist, or `409` if it's already done.
  2. Set `status: "done"` and the completion fields.
  3. Publish `task.completed`.
  4. Return `200` with the task.
- `GET /health`

### Learning note: the dual write

The API writes the file and then publishes to Kafka. If it crashes between the two steps, they disagree. This is the classic "dual write" problem, and its standard fix is the transactional outbox pattern. Do not solve it here. Leave a clear comment in the code explaining the gap, as a future exercise.

## App A: assign a task (port 8001)

- A single page: heading "Assign a task", a text input for the task name, a select for the assignee (defaults to Person 2), and a submit button. The page is viewed as Person 1.
- The form posts with `hx-post` to App A's **own** backend (`POST /submit`). That backend calls the API with `httpx`. This avoids CORS, keeps the API purely JSON, and is a simple backend-for-frontend.
- On success, swap in a confirmation message ("Task assigned to Person 2") and reset the form. On error, show the message inline.

## App B: bell and mark done (port 8002)

- A simple nav bar: app name on the left, bell icon on the right.
- **Bell states:**
  - Zero open tasks: a gray bell with no badge.
  - One or more open tasks: a bright gold/yellow bell with a small count badge overlaying its top-right corner.
- **Live updates:** A container around the bell uses htmx 4's `hx-sse:connect` pointed at the notifier's stream (`http://localhost:8003/stream?user=person2`). Each SSE message carries the complete bell fragment (button, icon, badge), which replaces the container's contents. Always send the whole fragment; there is no `sse-swap` equivalent in htmx 4 to rely on.
- **Dropdown:** Clicking the bell opens a panel listing Person 2's open tasks. The native Popover API (`popover` and `popovertarget`) is preferred, so no JS is needed for open/close. Keep the popover element **outside** the SSE-swapped container, so a bell update doesn't destroy the open panel.
  - When the panel opens, it loads its list with `hx-get` from App B's backend (`GET /tasks-panel`), which calls the API's `GET /tasks?assignee=person2&status=open` and renders list items.
  - Each item shows the task name and a "Mark done" button. The button uses `hx-post` to App B's backend (`POST /tasks/{id}/complete`), which calls the API. On success, the response removes that list item.
  - The bell count updates on its own via SSE when the notifier processes `task.completed`. App B should not update the bell directly; this shows that the event, not the click, drives the UI.
  - Empty state: "You're all caught up."
- Use an inline SVG bell. Plain CSS with custom properties, and no framework.

## Notifier (port 8003)

- A Kafka consumer with `group_id="notifier"`. On startup, it seeks to the beginning of the topic and rebuilds its state.
- **State:** `open_tasks_by_user: dict[str, set[str]]`, which maps each user to their open task IDs. The badge count is `len(set)`.
  - Use a set rather than an incrementing counter so that processing an event twice gives the same result (idempotency). Replay depends on this.
  - On `task.assigned`, add the task to the assignee's set.
  - On `task.completed`, remove the task from every set.
- **SSE:** `GET /stream?user=person2`.
  - On connect, immediately send the current bell fragment.
  - After any state change affecting that user, send a new bell fragment to every connected client for that user. Use one `asyncio.Queue` per connection and broadcast to them.
  - Enable CORS for `http://localhost:8002`.
- Render the fragment from `templates/bell.html` so App B and the notifier share one bell markup.
- Log each consumed event with its partition and offset. Seeing these numbers is part of the learning.

## Phase 1 acceptance criteria

1. `docker compose up` starts Kafka, creates the topic, and runs the API, App A, App B, and the notifier.
2. App B opens with a gray bell and no badge.
3. Submitting a task in App A turns App B's bell gold with badge "1" within about a second, with no page reload.
4. Submitting two more tasks shows badge "3".
5. Opening the bell lists three tasks. Marking one done removes it from the list, and the badge drops to "2".
6. Marking the rest done returns the bell to gray with no badge.
7. `tasks.json` reflects every change. The Kafka UI (if installed) shows every event on the `tasks` topic.

## Phase 2: open tasks board (App C, port 8004)

A new, independent UI that shows every open task across all users and updates live.

- App C's backend runs its **own** consumer with `group_id="task-board"`. On startup, it seeks to the beginning and replays the topic, so the board is correct on its first launch even with existing tasks.
- **State:** an ordered dict of open tasks keyed by `task_id`, storing name, assignee, and created time.
  - On `task.assigned`, add the task.
  - On `task.completed`, remove it.
- **Page:** a heading "Open tasks" and a simple table or list with the task name, assignee, and assigned time. Empty state: "No open tasks."
- **Live updates:** The list container uses `hx-sse:connect` to App C's own `GET /stream`. On connect and on every change, send the full list fragment. Serve the SSE stream from the same origin as the page, so no CORS is needed.
- **Hard rule for Phase 2:** no changes to the API, App A, App B, or the notifier. If any of them must change, that's a design smell worth discussing, not patching.

### Phase 2 acceptance criteria

1. With Phase 1 running and some tasks already open, start App C. It shows all currently open tasks, rebuilt from the topic.
2. Assigning a task in App A adds a row to App C live, while App B's bell also updates.
3. Marking a task done in App B removes its row from App C live.
4. The logs show both the `notifier` and `task-board` groups consuming the same events.

## Experiments to run after it works

1. **Replay:** Restart the notifier. Its state is gone from memory, yet the bell comes back correct because it rebuilt from the topic.
2. **Consumer downtime:** Stop the notifier, assign three tasks, then start it again. It catches up and the bell shows "3". Kafka buffered the events while the consumer was away.
3. **Late joiner:** Start App C for the first time after dozens of events have happened. It builds the full board from history.
4. **Ordering:** Look at partition assignments in the logs. Events for the same task always land on the same partition, because they share a key.
5. **Duplicate delivery:** Temporarily publish a `task.assigned` twice for the same task. The badge doesn't double-count, thanks to the set-based state.

## Build order

1. Compose file with Kafka, plus a topic-creation step. Verify with a CLI producer and consumer.
2. `shared/events.py` and `shared/users.py`.
3. API with `tasks.json` and the producer. Test with curl, and watch the events appear.
4. App A.
5. Notifier with state and logs only, no SSE yet. Verify that it tracks counts correctly.
6. Add SSE to the notifier, then App B's bell.
7. App B's dropdown and "Mark done."
8. Run the Phase 1 acceptance checks.
9. Phase 2: App C.
10. README with run instructions and the experiments list.

## Out of scope and possible future phases

- **`task.seen`:** a separate event that clears the bell when Person 2 views a task, while "done" stays a distinct concept. The bell becomes a true notification, while App C keeps listening only for `task.completed`.
- **Transactional outbox:** fixes the dual-write gap in the API.
- **Schema registry / event versioning:** evolve event payloads safely.
- **SDK:** a small Python or JS client wrapping the API, as a first step toward a published API + SDK.
- **Real persistence:** replace `tasks.json` with SQLite or Postgres.



