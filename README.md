# Event-driven architecture, in the smallest form that still teaches something

![App A and App B side by side](appA_appB.png)

Person 1 assigns a task in **App A**. Person 2's bell in **App B** turns gold.
A board in **App C** grows a row. App A never heard of App B or App C, and the
service that published the event never heard of any of them.

That is the whole demo. Everything here exists to make that one sentence
visible.

```
 App A (form)                                       App B (nav + bell)
   |  POST                                             ^ SSE (bell fragment)
   v                                                   |
 API  ---- publish ---->  Kafka topic "tasks"  ---->  Notifier   (group: notifier)
   ^  (tasks.json)                 |
   |  POST complete                +------------->  App C board  (group: task-board)
 App B (Mark done)                                     | SSE (list fragment)
                                                       v
                                                   App C page
```

## Run it

```bash
docker compose up --build
```

Then open:

| URL | What it is |
|-----|------------|
| <http://localhost:8001> | **App A** — assign a task (you are Person 1) |
| <http://localhost:8002> | **App B** — the bell (you are Person 2) |
| <http://localhost:8004> | **App C** — the open tasks board |
| <http://localhost:8080> | Kafka UI — browse the `tasks` topic, message by message |
| <http://localhost:8000/docs> | The API's OpenAPI page |

Put App A and App B side by side in two windows. Assign a task in A and watch
B without touching it.

To wipe everything and start from an empty topic:

```bash
docker compose down -v
echo "[]" > api/data/tasks.json
```

## The four rules this is built on

1. **One producer.** Only the API publishes. Browsers never talk to Kafka.
2. **The producer does not know its consumers.** Nothing in `api/` mentions
   the notifier or the board. Adding App C in Phase 2 required no change to
   any existing service.
3. **Every consumer has its own group id.** `notifier` and `task-board` each
   receive *every* message. Consumers in the *same* group would split the
   messages between them instead.
4. **The topic is the source of truth.** Consumers keep state in memory only,
   and rebuild it by replaying from offset 0 on startup. This is why
   `retention.ms` is `-1`.

## Where to look

| File | Why it matters |
|------|----------------|
| [shared/events.py](shared/events.py) | The event envelope, and why consumers must ignore types they don't know |
| [shared/consumer.py](shared/consumer.py) | Replay-from-zero, and why the group's committed offsets are deliberately unused |
| [notifier/state.py](notifier/state.py) | Why the badge count is a *set*, not a counter |
| [api/main.py](api/main.py) | The dual-write problem, left unfixed on purpose |
| [app_b/main.py](app_b/main.py) | Request/response and event-driven side by side on one page |
| [app_c/state.py](app_c/state.py) | Same events, completely different state |

## Experiments

These are the point of the project. Run them with
`docker compose logs -f notifier app-c` open in another terminal.

### 1. Replay

Assign two tasks. The badge reads 2.

```bash
docker compose restart notifier
```

The notifier's memory is gone — it has no database — yet the bell comes back
as 2. Watch the log: it rewinds to offset 0 and replays every event. Refresh
App B if the browser's stream doesn't reconnect on its own.

### 2. Consumer downtime

```bash
docker compose stop notifier
```

Assign three tasks in App A. The bell is dead; nothing is listening. Note that
App A and the API do not care in the slightest — publishing still succeeds.

```bash
docker compose start notifier
```

It catches up and the badge is correct. Kafka held the events while the
consumer was away. A direct HTTP call from the API to the notifier would have
lost all three.

### 3. Late joiner

Stop App C, assign a dozen tasks, then start it again. Its board is complete
on first paint, built from history it was not present for.

### 4. Ordering and partitions

Look at the `partition=` and `offset=` values in the logs. A task's
`task.assigned` and `task.completed` always share a partition, because the
message key is the `task_id` ([shared/events.py](shared/events.py) `key_for`).
Kafka only guarantees ordering within a partition, so without that key a
consumer could see a task completed before it was assigned.

### 5. Duplicate delivery

Publish the same `task.assigned` twice by hand:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka:9092 --topic tasks \
  --property parse.key=true --property key.separator='|'
```

Paste a line of the form `<task_id>|<the full event JSON>`, copied from an
existing message in the Kafka UI, and send it twice. The badge does not
double-count, because the notifier adds the id to a set. Try changing that set
to an integer counter and watch experiment 1 break.

### 6. Break the dual write

Add `raise RuntimeError("boom")` between the file write and the publish in
`create_task` ([api/main.py](api/main.py)). The task is now in `tasks.json`,
the bell never rings, and no amount of replaying fixes it — the event was
never written. That is the gap the transactional outbox pattern closes.

## Useful commands

```bash
# Read the topic from the beginning, on your host
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic tasks --from-beginning --property print.key=true

# Topic layout
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 --describe --topic tasks

# Consumer groups and their lag
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 --describe --all-groups
```

Note that `kafka-consumer-groups` shows no committed offsets for `notifier` or
`task-board`. That is intentional — see
[shared/consumer.py](shared/consumer.py).

## Notes on the stack

Python 3.12, FastAPI, `aiokafka`, `sse-starlette`, Jinja2, htmx 4 from a CDN.
No npm, no bundler, no database, no auth. One Dockerfile builds one image;
each service runs it with a different `uvicorn` command.

**htmx 4 specifics**, since they differ from every htmx 2 tutorial:

- Extensions activate by being loaded. There is no `hx-ext="sse"`.
- `hx-sse:connect="<url>"` opens the stream. `sse-connect` is deprecated.
- `sse-swap` is **gone**. An *unnamed* SSE message is swapped into the
  connecting element's `hx-target`; a *named* one only fires a DOM event and
  swaps nothing. Both streams here therefore send whole, unnamed fragments.
- There is no `delete` swap style. Returning an empty body with
  `hx-swap="outerHTML"` removes the element, which is how "Mark done" drops a
  row.
- Trigger filters put the event's own properties in scope, so App B's popover
  uses `hx-trigger="toggle[newState=='open']"` — not `event.newState`.

## What is deliberately missing

- **Transactional outbox.** See the note in `api/main.py`.
- **A real database.** `tasks.json` under an `asyncio.Lock`.
- **Schema registry / event versioning.** Events are plain JSON so you can
  read them in the Kafka UI.
- **`task.seen`.** A separate event to clear the bell when Person 2 *looks* at
  a task, keeping "seen" and "done" distinct. Adding it would touch the API
  and the notifier, but not App C — which would ignore the new type without
  being modified at all.
