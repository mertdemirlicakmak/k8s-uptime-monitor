# Decisions

Each entry: chose X over Y because Z, which costs us W.

## Stage 1 — data model and migrations

### Due-based scheduling via `last_checked_at`

Chose **storing `last_checked_at` on the monitor and probing only monitors whose
interval has elapsed** over **probing every enabled monitor on every cycle**,
because a one-shot worker that will run as a CronJob has no memory between runs,
and without a persisted marker the per-monitor `check_interval_seconds` column
would be decorative — the real cadence would be the CronJob schedule, identical
for every monitor. This costs us a mutable column on an otherwise
configuration-shaped table, a write per probe, and timing that is approximate:
a monitor with a 60s interval checked by a worker scheduled every 30s drifts up
to one scheduling period late. Precision better than the scheduling period is
not achievable with a cron-driven worker and is not worth a resident scheduler.

### Incident kind as a column, not separate tables

Chose **one `incident` table with a `kind` discriminator** over **a separate
`tls_alert` table** because incident history has one natural query
(`GET /monitors/{id}/incidents`) and splitting the table would force a UNION
into that endpoint and duplicate the open/close lifecycle in two places. It also
beats **a single kind-less table** because a monitor can be both down and
serving a nearly-expired certificate, and with one incident slot per monitor the
first condition would mask the second. This costs us a partial unique index
instead of a simple one, and every incident query must be explicit about kind or
deliberately span kinds.

### The one-open-incident rule lives in the database

Chose **a partial unique index on `(monitor_id, kind) WHERE resolved_at IS NULL`**
over **checking for an existing open incident in worker code** because the
worker is explicitly designed to be run concurrently by a scheduler that may
overlap runs, and a read-then-insert in application code is a race that produces
duplicate open incidents exactly when the system is already misbehaving. This
costs us an integrity error that the worker has to catch and interpret rather
than a clean branch, and it means the invariant is expressed in a migration
where a reader of the Python code will not see it.

### `VARCHAR` + `CHECK` instead of a native PostgreSQL `ENUM`

Chose **a string column with a check constraint** over **a native enum type**
because adding a third incident kind later is a one-line constraint swap,
whereas altering a native enum is a multi-step migration that historically could
not run inside a transaction. This costs us slightly weaker typing at the
database boundary and a few wasted bytes per row versus the enum's 4.

### Deriving consecutive failures from `check_result`

Chose **querying the last N check results to count consecutive failures** over
**maintaining a `consecutive_failures` counter on the monitor** because the
counter is derived state that can drift from the check history whenever a write
partially fails, and because making the threshold configurable means a counter
written under one threshold would be misread under another. This costs us one
small indexed query per monitor per cycle instead of an in-row integer read; the
covering index on `(monitor_id, checked_at DESC)` keeps it to an index scan of N
rows.

### Append-only `check_result`

Chose **never updating or deleting check rows in application code** over **a
rolling per-monitor window or in-place aggregation** because the raw history is
what makes the stats endpoint honest and debuggable, and immutability removes a
whole class of concurrency question. This costs us unbounded table growth — at
one monitor per 60s that is ~525k rows/year, fine for a portfolio system, but a
production deployment needs partitioning or a retention job, which is
deliberately not built here.

### One image, two entrypoints

Chose **a single container image whose command selects API or worker** over
**separate images per process** because they share all their code and every
dependency, so two images means two builds and two scans of the same content
that can nonetheless drift apart. This costs us an image that carries FastAPI
into the worker and httpx into the API, and a slightly larger blast radius for
any dependency CVE.

### Async SQLAlchemy end to end, enforced at startup

Chose **rejecting any `UPTIME_DATABASE_URL` that is not `postgresql+asyncpg://`**
over **accepting whatever driver is configured** because a sync driver under an
async engine blocks the event loop, which shows up as mysterious latency under
concurrency rather than as an error. This costs us the ability to point the same
variable at a sync tool without editing it, and makes the URL format one more
thing to get right in a Kubernetes Secret.

### Timestamps as `TIMESTAMPTZ`, defaulted by the database

Chose **`TIMESTAMP WITH TIME ZONE` with `server_default=now()`** over
**naive timestamps set in Python** because the database is the single clock all
processes agree on, and a worker container with a skewed or differently-zoned
clock cannot corrupt ordering. This costs us slightly less control in tests,
where inserting a row with a specific past timestamp means setting it
explicitly rather than relying on the default.

### Migrations as a one-shot compose service

Chose **a `migrate` service that runs to completion before other services
start** over **running migrations on application startup** because two API
replicas starting simultaneously would race on the same DDL, and because a
failed migration should stop a deploy rather than crash-loop an application
container. This costs us an extra step in local setup and, later, a Kubernetes
Job or init container to reproduce the same ordering.

### Config in the environment only

Chose **pydantic-settings with no `.env` file loaded by the application** over
**a settings file with an environment override** because the eventual deployment
injects a Secret as environment variables, and a code path that reads config
from disk is a code path that can pick up a stale committed file. `.env` exists
purely as input to docker compose, not to the app. This costs us the convenience
of running a process from the host without exporting variables first.

## Stage 2 — probe worker and alerting

### Concurrent probing, sequential persistence

Chose **probing all due monitors concurrently and then writing their results one
at a time** over **doing both concurrently, a task per monitor end to end**,
because probing is entirely network-bound and benefits from parallelism, while
concurrent writes would need one pooled connection per in-flight monitor and
would make `worker_max_concurrency` silently coupled to `db_pool_size`. Writing
sequentially with a commit per monitor also means one monitor's database error
cannot roll back another's result. This costs us a cycle whose wall time is the
slowest probe plus the sum of the writes, so a very large monitor count would
eventually need the write phase batched or parallelised.

### A skipped run exits 0

Chose **exiting 0 when the advisory lock is held** over **exiting non-zero**
because overlap means the lock is doing its job, and a CronJob's failure count
should mean "monitoring is broken", not "the previous run was still going". This
costs us the loss of a free signal: persistent overlap — a sign that cycles are
outgrowing their schedule — is only visible in the `cycle_skipped` log line, not
in the CronJob's failure count, so it needs a log-based alert to notice.

### Loop mode survives a failing cycle; one-shot mode does not

Chose **`--loop` logging a failed cycle and continuing, while `--once` exits
non-zero** over **one policy for both** because the two have different
supervisors. A CronJob run is a discrete unit of work whose failure should be
recorded, whereas a long-running local process should ride out a database
restart rather than crash-looping. This costs us two code paths with different
error semantics, which is a real thing to remember when reading the worker.

### A hard deadline on top of httpx's timeout

Chose **wrapping each probe in an `asyncio.timeout` at a multiple of the
monitor's own timeout** over **trusting httpx's timeout alone** because httpx's
timeout covers connect/read/write but a pathological DNS or TLS path can still
block longer, and the entire point of the worker is that one bad target cannot
stall the cycle. This costs us a second timeout knob to reason about, and an
error message that has to distinguish which of the two fired.

### Certificate expiry read on a separate connection

Chose **a second TLS handshake via `asyncio.open_connection` purely to read the
certificate** over **extracting the peer certificate from httpx's response
extensions** because the httpx route depends on connection-pool internals and on
the stream still being open, which is fragile across versions. This costs us an
extra TCP and TLS handshake per HTTPS check — roughly doubling the connection
setup cost for those monitors — which is acceptable at check frequencies
measured in tens of seconds.

### Certificate expiry is only read when verification succeeds

Chose **a normal verifying TLS context** over **disabling verification to read
expiry off invalid certificates** because reading a certificate that fails
verification requires `CERT_NONE`, under which Python's `getpeercert()` returns
nothing useful unless the DER is parsed manually with an extra dependency. An
already-expired certificate therefore records `tls_days_remaining = NULL` and
fails the HTTP check, opening an `http` incident. This costs us a slightly
confusing signal in one case: an expired certificate shows up as an outage
rather than as a certificate incident, even though the certificate is the cause.
The 14-day warning exists precisely to make that case not happen.

### Missing certificate data never resolves a TLS incident

Chose **treating `tls_days_remaining IS NULL` as "no information"** over
**treating it as "no problem"** because a site going down produces NULL, and
resolving a certificate warning the moment the host became unreachable would
silently clear a real alert at the worst possible time. This costs us a TLS
incident that stays open indefinitely if a monitor is switched from HTTPS to
plain HTTP, since no future check will ever produce the data needed to close it.

### Redirects are not followed

Chose **`follow_redirects=False`** over **following them** because
`expected_status_code` is a statement about the URL configured on the monitor,
and silently following a redirect would let a site that has started redirecting
everything to a parked domain still report as up. This costs us a surprise for
anyone who adds `http://example.com` expecting 200 and gets 301; the fix is to
monitor the final URL.

### Alerts sent after commit, and never retried

Chose **sending alerts only once the transaction is durable, best-effort, with
no retry queue** over **sending inside the transaction** (which would alert for
incidents that then roll back) and over **a persistent outbox with retries**
(which is a meaningful amount of machinery). This costs us at-most-once
delivery: if the process dies between committing an incident and posting the
webhook, that alert is lost forever, and nothing will ever re-send it. The
incident is still in the database and visible via the API, so the record is
correct even when the notification is missed.

### Alert payloads are plain snapshots, not ORM objects

Chose **a frozen `AlertEvent` dataclass** over **passing `Incident` and
`Monitor` rows to the alerting module** because alerts are sent after the
session's work is done, and touching an ORM attribute at that point can trigger
lazy I/O on a session that is finished — which under async SQLAlchemy is an
outright error, not just a slow path. This costs us an explicit mapping step
whenever a new field needs to reach a webhook.

### Failure counting reads the check history, including the row just written

Chose **flushing the new check result and then querying the trailing N rows**
over **counting the previous N and adding the current one in memory** because it
keeps one definition of "consecutive failures" — the one the database can also
be queried with by hand during an incident review. Ordering is by
`(checked_at DESC, id DESC)`, because rows written inside one transaction share
a single `now()` and the timestamp alone is not a total order. This costs us a
flush before the incident logic can run, so the two are coupled in call order.

### Tests use a real PostgreSQL and real sockets

Chose **`testcontainers` plus real local HTTP servers** over **mocking the
database and the HTTP client** because the invariants worth testing are the
partial unique index, the cascade, connection refusal, and real status codes —
all of which a mock would simply agree with. The migrations, not
`metadata.create_all`, build the schema, so a broken migration fails the suite.
This costs us a Docker daemon as a test dependency and a few seconds of
container startup; the pure evaluation tests are kept dependency-free so the
core rules can still be run instantly.

### A fresh engine per test

Chose **a function-scoped engine with `NullPool`** over **one session-scoped
engine** because pytest-asyncio gives each test its own event loop and an
asyncpg connection is bound to the loop that created it; a pooled connection
handed to a later test belongs to a closed loop and fails confusingly. This
costs us connection setup per test, which is small next to container startup.
