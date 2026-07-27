# uptime-monitor

A small self-hosted uptime monitoring service. A probe worker checks a list of
HTTP monitors on a schedule and records one row per check; a FastAPI service
exposes CRUD, statistics, incident history, and Prometheus metrics.

The worker and the API are separate processes sharing one image. The worker can
run a single cycle and exit (destined to be a Kubernetes CronJob) or loop
locally for development.

> **Status: stage 2 of 3 complete** — data model, migrations, probe worker,
> alerting, and tests. Stage 3 adds the API.

## Requirements

- Docker with Compose v2
- Python 3.12 (only needed to run migrations or tests from the host)

## Setup

```bash
cp .env.example .env          # local dev credentials; .env is gitignored
docker compose up -d          # postgres, migrations, then the worker in loop mode
```

`migrate` is a one-shot service that runs `alembic upgrade head` and exits. No
application process starts against an unmigrated schema.

Postgres is published on host port **5433** (not 5432) to avoid colliding with a
locally installed PostgreSQL. Override with `POSTGRES_HOST_PORT` in `.env`.

### Running migrations from the host instead

```bash
python3 -m venv .venv && .venv/bin/pip install -e ".[dev]"
export UPTIME_DATABASE_URL='postgresql+asyncpg://uptime:uptime_local_dev@localhost:5433/uptime'
.venv/bin/alembic upgrade head
.venv/bin/alembic check      # fails if the models have drifted from the migrations
```

## Configuration

Every setting comes from the environment, prefixed `UPTIME_`. There are no
config files and no defaults for credentials — a missing `UPTIME_DATABASE_URL`
stops the process at startup rather than falling back to something that happens
to work on a laptop. See `.env.example` for the full list.

| Variable | Default | Meaning |
| --- | --- | --- |
| `UPTIME_DATABASE_URL` | *(required)* | Must use the `postgresql+asyncpg://` driver |
| `UPTIME_FAILURE_THRESHOLD` | `3` | Consecutive failures before an incident opens |
| `UPTIME_TLS_EXPIRY_WARNING_DAYS` | `14` | Open a TLS incident below this many days |
| `UPTIME_WORKER_LOOP_INTERVAL_SECONDS` | `15` | Sleep between cycles in `--loop` mode |
| `UPTIME_WORKER_MAX_CONCURRENCY` | `10` | Monitors probed in parallel per cycle |
| `UPTIME_WORKER_DB_STARTUP_TIMEOUT_SECONDS` | `30` | How long the worker waits for the DB before exiting non-zero |
| `UPTIME_ALERT_WEBHOOK_URL` | *(unset)* | Empty disables alerting |
| `UPTIME_LOG_LEVEL` | `INFO` | |

## Data model

**`monitor`** — `name` (unique), `url`, `check_interval_seconds`,
`expected_status_code`, `timeout_seconds`, `enabled`, `last_checked_at`,
`created_at`, `updated_at`.

`last_checked_at` is what makes per-monitor intervals work with a one-shot
worker: a cycle probes only the monitors where
`last_checked_at + check_interval_seconds <= now()`, so the process can be
scheduled far more often than any individual monitor's interval.

**`check_result`** — append-only, one row per probe: `monitor_id`, `checked_at`,
`success`, `status_code`, `response_time_ms`, `error`, `tls_days_remaining`.
`status_code` and `response_time_ms` are NULL when no response was ever produced
(DNS failure, timeout, connection refused); `error` carries the reason.
`tls_days_remaining` is NULL for plain-HTTP monitors and whenever a verifying
handshake does not complete — which includes an already-expired certificate,
since that fails verification and shows up as a failed check instead.

The timestamp column is `checked_at`, not `timestamp` — the latter is a reserved
word and needs quoting in every hand-written query.

**`incident`** — `monitor_id`, `kind`, `started_at`, `resolved_at` (NULL while
open), `cause`. `kind` is `http` or `tls_expiry`, so a certificate warning and a
live outage can be open simultaneously without masking each other.

Two invariants are enforced by the database rather than by application code:

- a partial unique index on `(monitor_id, kind) WHERE resolved_at IS NULL`, so
  no race between overlapping worker runs can produce two open incidents;
- a check constraint requiring `resolved_at >= started_at`.

Both `check_result` and `incident` cascade on monitor delete.

## The worker

```bash
python -m app.worker --once   # one cycle, then exit — the Kubernetes CronJob shape
python -m app.worker --loop   # repeat with a sleep between cycles — local development
```

The mode is a CLI flag rather than a setting, because it is a property of how
the process is being scheduled, not of the deployment's configuration.

One cycle: select the monitors that are due, probe them all concurrently,
then record each result and its incident transitions sequentially, committing
per monitor. Probing is concurrent because it is entirely network-bound;
persistence is sequential so that one monitor's database error cannot roll back
another's result, and so a cycle never holds more than one pooled connection.

Exit codes:

| Code | Meaning |
| --- | --- |
| `0` | Cycle completed, **or** was skipped because another run holds the lock |
| `1` | Database unreachable at startup, or a result could not be recorded |
| `2` | Bad invocation (no mode flag, or both) |

A check fails if the request errored, timed out, or returned a status code
other than `expected_status_code`. Redirects are **not** followed: the expected
status is a statement about that exact URL, so a monitor that should follow a
redirect expects `200` from the final URL instead.

### Alerting

On incident open and close, `app/alerting.py` POSTs a provider-neutral envelope
to `UPTIME_ALERT_WEBHOOK_URL`:

```json
{
  "event": "incident.opened",
  "monitor": {"id": 3, "name": "example", "url": "https://example.com"},
  "incident": {
    "id": 7, "kind": "http",
    "cause": "3 consecutive failed checks: connection refused",
    "started_at": "2026-01-01T12:00:00+00:00", "resolved_at": null
  }
}
```

Delivery is best-effort and never raises: an unreachable webhook cannot fail a
cycle or roll back a recorded incident. Alerts are sent only *after* the
transaction commits, so no alert can describe a state that was rolled back.
Adding a second channel means extending the dispatch inside this one module —
the probe and incident logic only produce `AlertEvent`s.

## Layout

```
app/
  config.py     pydantic-settings; all config from the environment
  logging.py    structlog, JSON to stdout, no log files
  db.py         async engine, session scope, readiness ping, advisory lock
  models.py     SQLAlchemy 2.x models
  incidents.py  open/close transitions
  alerting.py   webhook delivery
  probe/
    evaluation.py  pure pass/fail rules — no I/O
    http_probe.py  the request, timeouts, and certificate expiry
  worker/
    cycle.py       one cycle: select, probe, record, react
    __main__.py    --once / --loop entrypoint
alembic/        async migration environment
```

## Failure handling

| Situation | Behaviour |
| --- | --- |
| Database down when the worker starts | Retry with exponential backoff up to `UPTIME_WORKER_DB_STARTUP_TIMEOUT_SECONDS`, then exit `1`. In `--loop` mode a *later* failing cycle is logged and retried instead, since the database may simply be restarting. |
| A probe hangs | Bounded twice: httpx enforces the monitor's own `timeout_seconds`, and an `asyncio` deadline at `probe_hard_timeout_multiplier`× that is a backstop for anything httpx misses. One hung monitor cannot stall a cycle. |
| Previous run still going | The worker takes a PostgreSQL session advisory lock. A run that cannot acquire it logs `cycle_skipped` and exits `0` — overlap is the lock working, not a failure. The lock is session-scoped, so it is released even if the process is killed. |
| One monitor's write fails | Rolled back and counted in `errors`; every other monitor in the cycle still commits. The cycle then exits `1` so the failure is visible. |
| Two workers race to open an incident | The partial unique index rejects the second. It is caught inside a savepoint, costing one skipped alert rather than a failed cycle. |
| Webhook down | Logged and dropped. There is no retry queue — see `DECISIONS.md`. |

## Tests

```bash
.venv/bin/python -m pytest tests/ -q
```

59 tests. The evaluation rules are pure and run without Docker; everything else
runs against a real PostgreSQL started by `testcontainers`, with the schema
built by the real Alembic migrations. Webhook delivery is tested against a real
local HTTP server, not a mocked client.

Requires a running Docker daemon for the database-backed tests.
