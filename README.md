# Serverless Local Development with Faithful Event Simulation (prototype)

A local tool that generates AWS-shaped events, runs Lambda-style handlers in isolated
processes, and reproduces retry and partial-failure behaviour, so failure handling can be
tested before deploying. Python standard library only: no pip installs needed.

## Run

    python server.py            # dashboard at http://localhost:8000
    python -m unittest discover -s tests -v

Requires Python 3.9+. Set `PORT=9000` to change the port.

## Persistent history (SQLite)

Every run is saved to a SQLite database (`data/history.db`, created automatically; override with `SLS_DB=/path/to.db`) and
reloaded on startup. Stop and restart the server and the Errors page, counters and feed are still there, and the live
simulation continues its seed sequence from the same position. *Restart with seed* and *Clear history* delete the saved
runs. Uses Python's built-in `sqlite3`, so there is still nothing to install. In Docker the file sits on the `sim-data` volume;
`docker compose down -v` deletes it.

## Run with Docker

    docker compose up --build       # dashboard at http://localhost:8000
    docker compose run --rm test    # run the test suite inside the image

`functions/` is mounted into the container, so edits made in the browser editor or your IDE apply
without a rebuild. Change the port with `PORT=9000 docker compose up`. The container listens on
`0.0.0.0` (set by `HOST`) and runs as a non-root user; outside Docker the server stays on `127.0.0.1`.
On Linux, if saving from the browser editor fails with a permission error, run `chmod -R a+w functions`.

Without Compose:

    docker build -t serverless-sim .
    docker run --rm -p 8000:8000 -v "$(pwd)/functions:/app/functions" serverless-sim

## Pages

- **Home** (`/`): the landing page. Shows how an event travels, live counters, recent activity, and links to every other page.
- **Simulator** (`/#/simulate`): press **Go live** and random events start arriving: API calls, orders, uploads, SQS batches, SNS messages, scheduled jobs and slow requests. They run through the real runtime and fail in varied ways (throttling, out of memory, timeouts, HTTP 400/404, crashes, poison messages that end in the dead-letter queue). The latest event is drawn as a line, and a live feed and counters update as they land. Below are three scripted scenarios you can step through yourself.
- **Event lab** (`/#/lab`): build your own run with any event source, handler, delivery mode and injected failures.
- **Errors** (`/#/errors`): every failed attempt, retried message, rejected request and dead-lettered event, filterable, with logs and stack traces. It updates in real time while the live simulation runs.
- **Docs** (`/#/docs`): run instructions (local and Docker), how to write a handler, and the HTTP API.
- **404 page**: any other path (for example `/nope`) shows a "no route" screen.

## Live simulation and seeds

The randomness is seeded. Enter a number in *Random seed* and press *Restart with seed*: the same seed always produces the same events and failures in the same order, so a demo can be replayed exactly (the gaps between events still vary). If you leave the seed blank, a new one is chosen. Event rate (Slow, Normal, Fast) only changes the pace.

## Editing code and events

- **Handlers live in `functions/`.** `handlers.py` has the basics; `examples.py` has more (order API with 400/404/500 cases, S3 image resizer, SNS notifier, DynamoDB stream processor with partial failures, scheduled report, a handler that watches its remaining time). Every top-level function that takes `(event, context)` shows up in the dropdown automatically, in any `.py` file you add to `functions/`.
- **Edit in the browser:** the Event lab has a *Handler code* panel. Edit, press Save (or Ctrl+S, or just Run event), and the next run uses the new code. Syntax errors are refused with a line number. The editor can only write files inside `functions/`.
- **Event variations:** pick a preset (valid, invalid, oversized, failing) and then edit the JSON payload by hand before running.

## What is in the prototype

| Charter item | Where |
|---|---|
| O2: multiple event source types and payload shapes | `sls/events.py` (API Gateway HTTP, S3, SQS, SNS, DynamoDB Streams, EventBridge schedule) |
| Local runtime emulation | `sls/runner.py`, `sls/runtime.py`: each invocation runs in a fresh process with a Lambda-like context, timeout and captured logs |
| O3 (first cut): retry, ordering, partial failure | `sls/semantics.py`: async retries (2 retries, 1 min / 2 min backoff, time-scaled), SQS redelivery, `batchItemFailures`, max receive count, DLQ |
| Fault injection | `fail_first=N` makes the first N invocations fail with `InjectedFault` |
| Persistent run history | `sls/store.py` (SQLite) |
| Dashboard / event gateway | `server.py`, `ui/index.html` |
| Tests | `tests/test_sim.py` (40 tests across `test_sim.py`, `test_examples.py`, `test_live.py` and `test_store.py`: event shapes, timeout, error capture, retries, no message loss or duplication, example handlers, code-editor guardrails, seeded randomness, error feed, SQLite persistence and restart continuity) |

## Using your own functions

Add a function to `functions/handlers.py` (or any importable module) with the signature
`def handler(event, context)`. It then appears in the dashboard's handler list.

## API

- `GET /api/sources`: event sources with sample payloads
- `GET /api/functions`: available handlers
- `POST /api/invoke`: `{source, handler, delivery: direct|async|queue, timeout_s, fail_first, event?, bodies?}`
- `GET /api/presets`: event variations per source
- `GET /api/code?module=functions.examples`, `POST /api/code`: read and save handler source
- `GET /api/live`, `POST /api/live/seed`, `POST /api/live/step`: live simulation seed and one random event
- `GET /healthz`: health check (used by Docker)
- `GET /api/storage`: database engine, file and size
- `GET /api/runs`: run history
- `GET /api/scenarios`, `POST /api/scenarios/<id>/run`: the three Simulator scenarios
- `GET /api/errors`, `GET /api/stats`: error feed and counters
- `POST /api/reset`: clear history

## Not done yet (planned for the later objectives)

- Ordering semantics for streams (DynamoDB / Kinesis shard order, blocking retries)
- Docker packaging parity with real deployment (O4). The simulator itself now runs in Docker; running handlers inside the AWS Lambda base image is still to do
- Local-versus-cloud equivalence harness, KPI measurement, independent oracle and negative-test campaign (O5)
- SQS visibility timeout timing, FIFO queues, concurrency limits
