# M08 — Copilot Scheduler and Pipeline Orchestrator

M08 is the Node.js service `copilot-scheduler` (Fastify, port `3008`) that accepts Copilot
(scheduled discovery campaign) registrations, schedules them fairly onto the validated
M01–M07 services, persists every lifecycle/pipeline/recovery decision in PostgreSQL schema
`copilot_scheduler`, and publishes/consumes durable RabbitMQ events for coordination and
observability.

The existing M01–M07 behavior is not modified. The only change outside `copilot-scheduler`
is the additive `POST /worker/release` endpoint on `maps-worker` (see
[Outside-M08 change](#outside-m08-change)).

M09 compatibility additions, backward compatible with existing copilots:

- `country` accepts an official country name or ISO code and is stored as ISO alpha-2 via M01 `src/country.js`.
- `completionConditions.schedulingGroup` is optional. Copilots that set the same group do not preempt one another while another group is waiting. Copilots without a group still rotate as individual copilots.
- `GET /copilots/:id/leads?order=email_id&afterEmailId=` is a stable keyset view. The default lead order is unchanged.

## Implemented files

| Path | Responsibility |
| --- | --- |
| `copilot-scheduler/src/constants.js` | Statuses, stages, routing keys, queue names, message schema version |
| `copilot-scheduler/src/config.js` | Environment configuration and validation |
| `copilot-scheduler/src/clock.js` | System and fixed clocks used by the service and deterministic tests |
| `copilot-scheduler/src/errors.js` | Typed validation/conflict/not-found/dependency errors |
| `copilot-scheduler/src/repository.js` | PostgreSQL repository, transactions, migration runner |
| `copilot-scheduler/src/resources.js` | Resource limits, free worker slots, memory-pressure checks |
| `copilot-scheduler/src/checkpoints.js` | Persisted cursor/checkpoint helper |
| `copilot-scheduler/src/clients.js` | HTTP clients for M01, M03, M04, M05, M06, M07 |
| `copilot-scheduler/src/scheduler.js` | Leader election, fair round-robin, leases, preemption |
| `copilot-scheduler/src/pipeline.js` | Stage orchestration, progressive M06/M07, resume, completion |
| `copilot-scheduler/src/recovery.js` | Reconciliation of orphaned/expired runtime states |
| `copilot-scheduler/src/messaging.js` | RabbitMQ topology, publisher confirms, consumer, retries, DLQ, outbox relay |
| `copilot-scheduler/src/service.js` | Lifecycle operations, tick loop, actions, views, health/metrics |
| `copilot-scheduler/src/app.js` | Fastify REST API and validation/error mapping |
| `copilot-scheduler/src/server.js` | Startup, migrations, HTTP listener, graceful shutdown |
| `copilot-scheduler/scripts/migrate.js` | Standalone migration entry point |
| `copilot-scheduler/db/migrations/001_copilot_scheduler.sql` | Authoritative schema |
| `copilot-scheduler/Dockerfile` | Node 22 image exposing port 3008 |
| `copilot-scheduler/test/helpers.js` | Memory repository, fake M01–M07 clients, fake messaging/AMQP, fixed clock |
| `copilot-scheduler/test/01-scheduler.test.js` | Registration/fairness/quantum/preemption/lease/resource scenarios |
| `copilot-scheduler/test/02-pipeline.test.js` | City/country progressive pipelines, retries, blocking, membership |
| `copilot-scheduler/test/03-lifecycle.test.js` | Pause/resume/cancel/complete, external drain, reconciliation, deletion |
| `copilot-scheduler/test/04-messaging.test.js` | Topology, confirms, manual acks, idempotency, backoff/DLQ/guards |
| `copilot-scheduler/test/05-api.test.js` | REST contract, pagination, validation/errors, health/scheduler endpoints |

Shared/repository changes:

- `compose.yaml`: adds `rabbitmq` (`rabbitmq:4-management-alpine`, port `5672`, management
  `15672`, healthcheck, `rabbitmq-data` volume) and `copilot-scheduler` (port `3008`,
  environment, `depends_on`, `stop_grace_period: 30s`).
- `package.json`: adds `start:copilot-scheduler`, `migrate:copilot-scheduler`,
  `test:copilot-scheduler`, and dependency `"amqplib": "^0.10.5"`.
- `.env.example`: documents M08/RabbitMQ environment variables.
- `maps-worker/src/service.js` and `maps-worker/src/app.js`: additive `release(planId)` and
  `POST /worker/release`.

> **Dependency prerequisite (manual):** `amqplib` was added to `package.json`, but this
> change was made without installing dependencies, so `package-lock.json` and
> `node_modules` do not yet contain `amqplib`. Every Dockerfile uses
> `npm ci --omit=dev`, so image builds will fail until the lockfile is synchronized manually.
> See [Manual commands](#manual-commands).

## Scheduling model

### Registration and persistent fairness queue

- `POST /copilots` (or `service.registerCopilot`) validates `country` (two letters,
  normalized upper-case) and `keyword`; optional `city`, `name`, `copilotId`,
  `completionConditions`, and `idempotencyKey` (body field or `Idempotency-Key` header).
- Registration is idempotent by `idempotencyKey` and by `copilotId`: a repeat returns HTTP
  `200` with `created: false` and the existing Copilot; a new registration returns `201`.
- New Copilots are appended to `scheduling_queue` with a monotonically increasing `position`.
  This is persisted in PostgreSQL, so ordering survives restarts. New Copilots go to the tail
  and cannot jump ahead of existing Copilots.
- User pause removes a Copilot from the queue. Resume appends it to the tail. A
  scheduler-preempted Copilot is moved to the tail once its cooperative release finishes, so
  round-robin rotation preserves fairness while a retrying Copilot keeps its queue position
  and is gated by `retryAfter`.

### Conditional round-robin and quantum

- The scheduling quantum defaults to **600 seconds**
  (`COPILOT_SCHEDULER_QUANTUM_SECONDS`). Each active lease stores `quantum_started_at` and
  `quantum_expires_at`.
- Scheduler ticks run under a PostgreSQL leadership lease (`scheduler_leader`). Only the
  leader schedules, reconciles, renews leases, relays outbox events, and advances pipelines.
  Other replicas skip work until they acquire leadership.
- The scheduler first checks whether a compatible free slot exists and memory pressure is
  acceptable. If a free slot exists, the head eligible Copilot is started without pausing
  anyone.
- If the quantum of a running Copilot expires **and** another eligible Copilot is waiting,
  and all compatible slots are saturated, the scheduler marks the running lease `releasing`
  (`round_robin_quantum_expired`) and requests cooperative pause. It does not pause when no
  other eligible Copilot is waiting: instead the quantum window is extended and a
  `copilot.quantum_extended` event is recorded.
- Preemption is cooperative and checkpoint-aware:
  1. the lease enters `releasing` and the Copilot `pausing`;
  2. M05 coverage (if active) is paused, M03 plan is paused while coverage is not terminal,
     active M06/M07 jobs are paused;
  3. the Maps Worker is paused and, once paused, released through
     `POST /worker/release`;
  4. after confirmation, the lease is finalized as `released` and the Copilot becomes
     `paused` (unless user-paused/cancelled), preserving all stage checkpoints, external job
     IDs, cursors, business/lead membership, and queue tail position;
  5. on its next turn, the Copilot acquires a new lease, resumes the paused plan/coverage/
     worker/jobs from persisted state, and continues.
- If cooperative pause is not confirmed within
  `COPILOT_SCHEDULER_PREEMPTION_CONFIRMATION_TIMEOUT_MS` (default 5000 ms), the scheduler
  records a `PREEMPTION_TIMEOUT` anomaly, finalizes the lease using persisted checkpoints,
  requeues a non-user-paused Copilot, and lets the waiting Copilot proceed. The timeout
  fallback never loses checkpoints.

### M04/M05 concurrency and resource limits

- The validated Maps Worker supports one active execution slot. Configuration validates
  `COPILOT_SCHEDULER_MAPS_WORKER_SLOTS=1`; M08 therefore schedules one pipeline at a time
  against M04/M05 in production. The resource manager still models multiple compatible slot
  keys/test overrides so that a free slot is always preferred over preemption.
- Resource capacities include `mapsWorkerSlots`, `dedupConcurrency`, `extractionConcurrency`,
  and `browserCapacity`. Memory below `COPILOT_SCHEDULER_MIN_FREE_MEMORY_RATIO` prevents
  scheduling.
- When memory pressure blocks the queue head, a queued Copilot moves to
  `waiting_for_resources` with a `MEMORY_PRESSURE` blocking reason and remains in the queue.
  Once capacity recovers, the scheduler starts it normally.

### Lease renewal, expiry, and leadership recovery

- Active/releasing leases are renewed by their owner on each tick and expire after
  `COPILOT_SCHEDULER_LEASE_SECONDS` (default 30 s) without renewal.
- `recoverExpiredLeases` transitions expired leases to `expired`, records a `LEASE_EXPIRED`
  anomaly and `copilot.lease_expired_recovered` event, cancels if cancellation was requested,
  otherwise marks the Copilot scheduler-`paused`, preserves checkpoint state, and requeues it.
- `recovery.reconcile` repairs orphaned states using only persisted state:
  `running`/`draining`/`pausing` without an active lease, non-user-paused `paused` missing
  from the queue, `queued`/`waiting_for_resources` missing from the queue, and `retrying`
  missing from the queue. It records `MISSING_ACTIVE_LEASE` anomalies where applicable,
  `copilot.reconciled`/`copilot.requeued` events, and `copilot.recovered` outbox events.
  User-paused Copilots are not requeued.

## Pipeline orchestration

Five persisted stages are tracked per Copilot in `copilot_pipeline_stages`:
`geographic` (M01) → `search_plan` (M03) → `coverage` (M04/M05) → `deduplication` (M06) →
`extraction` (M07).

### City Copilots (`city` present)

1. **Geographic** calls M01 `POST /discover/city`. `resolved` completes the stage and stores
   resolved city/geoname ID; `ambiguous`, `not_found`, or `incomplete` produces a persisted
   blocking condition (`CITY_AMBIGUOUS`, `CITY_NOT_FOUND`, `CITY_INCOMPLETE`) and blocks the
   Copilot.
2. **Search plan** calls M03 `POST /plans` with `city`, `keywords`, `country` and stores the
   plan ID/external job. Pending plans are polled; paused/failed plans are resumed where M03
   permits; blocked/needs-resolution plans become blocking conditions or retries.
3. **Coverage** calls M05 `POST /coverage` with `country`, `city`, `keywords`, stores the
   coverage session ID, polls status/metrics, and marks the stage done when coverage reaches
   `converged`. Paused coverage is resumed; failed coverage is retried with checkpointed
   resume; `blocked` coverage blocks the Copilot.
4. **Deduplication** starts M06 incremental jobs with
   `filters: { coverageId }` and idempotency key
   `m08:dedup:<copilotId>:wave:<waveNumber>`. Wave numbers are based on observed input
   (`coverageMetrics.businesses`). Completed waves refresh Copilot business membership from
   M06 `/businesses?coverageId=...`. When coverage is terminal and all observed input has
   been processed, the deduplication stage finalizes.
5. **Extraction** starts M07 incremental jobs once a dedup wave exists, with
   `filters: { sourceSessionId: coverageId, includeSocial, country, city }` and idempotency key
   `m08:extract:<copilotId>:wave:<waveNumber>`. Completed waves refresh lead membership from
   M07 `/leads?sourceSessionId=...&validationStatus=domain_valid`. Extraction finalizes when
   dedup is finalized and all dedup waves have an extraction wave.

### Country Copilots (no `city`)

1. **Geographic** calls M01 `POST /discover` with `{ country, refresh }`, polls
   `/discover/:jobId/status`, and completes on `complete`, `complete_with_anomalies`, or
   `partial` (anomalies recorded/reported through stage metrics/events).
2. **Search plan** creates/polls the country plan as above.
3. **Coverage/execution** drives M04 directly: it starts the Maps Worker for the plan
   (`POST /worker/start`), polls the M03 plan job counts and M04 worker status, and completes
   when no pending/running jobs remain and the worker is not active for the plan. Failed jobs
   trigger retry-with-resume; `blocked` worker status blocks the Copilot.
4. **Deduplication** starts M06 incremental waves with `filters: { planId }` as observed
   completed jobs accumulate, and refreshes business membership from M06 `/businesses?planId=...`.
5. **Extraction** processes deduplicated business members one at a time with
   `filters: { businessId, country, includeSocial }` and idempotency key
   `m08:extract:<copilotId>:business:<businessId>`, refreshing lead membership for that
   business. Waves are created while discovery/dedup continues.

### Progressive rule

M06 and M07 do not wait for full country coverage convergence. Whenever coverage still runs
but reports non-zero observed input, a deduplication wave is started; whenever a dedup wave
completes or a deduplicated business exists, extraction work starts. External job IDs,
request keys, counters, and checkpoints are persisted before/after every call, so restarts
resume instead of repeating completed work.

### Retries, blocking, and anomalies

- Retryable downstream failures (network errors, HTTP 5xx/429/408/409, timeouts) are
  classified and recorded in `retry_state` keyed by `copilot:<id>:stage:<stage>`, with
  exponential backoff `min(retryMaxDelayMs, retryBaseMs * 2^(attempt-1))`.
- While waiting, the stage is `waiting_for_dependencies`, the lease/Copilot is `retrying`
  with `retryAfter`, and the Copilot stays at its queue position. Exhausted retries mark the
  stage failed and fail the Copilot (or convert to `completed_with_anomalies` where configured
  for country execution failures).
- Non-retryable stage errors produce `failed`; geographic/plan/coverage terminal blockers
  produce `blocked` with active rows in `blocking_conditions`, persisted `blockingReason`,
  and events/outbox notifications.

### Completion rules

Completion is not based on arbitrary execution, business, or lead limits, and M08 never
synthesizes reachability/completion to finish early. `completionStatus` reports `safe: true`
only when:

- all five stages are `completed` or `completed_with_anomalies`;
- no external jobs remain in `requested`, `running`, `paused`, or `ambiguous`;
- no active retry rows remain;
- no active blocking conditions remain.

When safe, natural completion is recorded as `completionType: natural`,
`completionReason: scope_completed`. If external completion was requested, the Copilot enters
`draining` and continues remaining work; once safe it completes as `completionType: external`,
`completionReason: external_completion_drained`. `completionConditions.allowCompletionWithAnomalies=false`
turns an anomaly-completed pipeline into a `COMPLETION_CONDITIONS_UNMET` block instead of
completion.

### Lifecycle actions

- **Pause**: queued/blocked/etc. pauses immediately and removes the Copilot from the queue;
  active work marks its lease `releasing` with `userPause=true`, cooperatively pauses external
  work, and finalizes as `paused` without requeueing. Repeating pause is safe.
- **Resume**: clears blocking conditions, sets `needsResume`, moves a paused/blocked/retrying/
  waiting Copilot to `queued`, appends to the queue, and resumes persisted external work on
  the next lease. Pausing in progress rejects with `PAUSE_IN_PROGRESS`.
- **Cancel**: terminal is `cancelled`; active work enters cooperative release with
  `cancelRequested=true`, pauses plan/coverage/worker/jobs, and finalizes `cancelled`
  (`completionReason: cancelled_by_request`) once released. Queued work stops external jobs
  and is removed from the queue. Repeated cancel is idempotent.
- **Complete**: terminal completed is idempotent. Active work transitions to `draining` and
  sets `externalCompletionRequested`; queued/other nonterminal Copilots are queued as
  `draining`. It drains rather than aborting in-flight work.
- **Update/Delete**: `PATCH` supports `name`, `keyword`, and merged `completionConditions`;
  keyword/completion-condition changes are rejected while active. `DELETE` is allowed only
  for `completed`, `failed`, or `cancelled` Copilots; child rows cascade via FK.

## Persistence and migration

`copilot-scheduler/db/migrations/001_copilot_scheduler.sql` creates schema
`copilot_scheduler` and the following tables:

- `schema_migrations`
- `copilots`
- `scheduling_queue`
- `scheduling_leases` (partial unique indexes enforce one active/releasing lease per slot and
  per Copilot)
- `scheduler_leader`, `operation_leases`
- `copilot_pipeline_stages`
- `external_jobs` (unique `(copilot_id, request_key)`)
- `copilot_business_members`, `copilot_lead_members`
- `checkpoints`
- `retry_state`
- `blocking_conditions`
- `state_transitions`
- `copilot_events`
- `anomalies`
- `outbox_events` (UUID `event_id`, unpublished partial index)
- `processed_messages`
- `scheduler_counters`

PostgreSQL is the source of truth. Repository writes use transactions, including combined
state transition/event/outbox writes, lease acquisition/finalization, queue changes, and
retry scheduling. Stage checkpoints preserve cursors, wave/business offsets, external IDs,
resume flags, worker-release state, and queued work. `runMigrations(pool)` applies SQL files
in lexicographic order under a PostgreSQL advisory lock and records applied versions;
`server.js` runs it on startup, and `scripts/migrate.js` exposes it as a standalone command.

## RabbitMQ topology and delivery semantics

### Topology

Durable topic exchanges:

- `m08.copilot` — primary publication
- `m08.copilot.retry` — delayed retry publication
- `m08.copilot.dlx` — dead-letter exchange

Durable queues and bindings:

| Queue | Bound to | Binding key | Arguments |
| --- | --- | --- | --- |
| `m08.scheduler` | `m08.copilot` | `copilot.schedule` | DLX `m08.copilot.dlx`, dead-letter key `copilot.dead` |
| `m08.geographic` | `m08.copilot` | `geographic.discover` | same DLX routing |
| `m08.search-plan` | `m08.copilot` | `search.plan` | same DLX routing |
| `m08.coverage` | `m08.copilot` | `coverage.execute` | same DLX routing |
| `m08.dedup` | `m08.copilot` | `dedup.sync` | same DLX routing |
| `m08.extraction` | `m08.copilot` | `extraction.extract` | same DLX routing |
| `m08.reconcile` | `m08.copilot` | `reconcile.run` | same DLX routing |
| `m08.retry` | `m08.copilot.retry` | `#` | `x-dead-letter-exchange: m08.copilot` (expiry retries back to original routing key) |
| `m08.dlq` | `m08.copilot.dlx` | `copilot.dead` | none |

### Envelope and publishing

```json
{
  "messageId": "<uuid>",
  "schemaVersion": 1,
  "correlationId": "<uuid>",
  "eventType": "copilot.started",
  "routingKey": "copilot.schedule",
  "occurredAt": "2026-01-01T00:00:00.000Z",
  "retryCount": 0,
  "payload": { "copilotId": "..." }
}
```

- Messages are published on a confirm channel as persistent JSON with `messageId`,
  `correlationId`, `appId: copilot-scheduler`, timestamp, type, schema header
  `x-schema-version`, and optional `x-copilot-id`/`x-stage` headers.
- Payloads contain identifiers and small status/metric references; datasets are never placed
  in messages. The default guard is `COPILOT_SCHEDULER_MAX_MESSAGE_BYTES=262144` (256 KiB)
  and both publish and consume paths reject larger payloads.
- Domain events are persisted in `outbox_events`. The tick's best-effort `relayOutbox`
  publishes unpublished rows, marks `published_at` only after broker confirm, and records
  `attempts`/`last_error` on failure so rows are retried later. A crash after publish and
  before the mark can redeliver the same `messageId`; consumers deduplicate on `messageId`
  (`processed_messages`) and acknowledge duplicates without reprocessing. Delivery is
  therefore at-least-once with idempotent handling.
- If `RABBITMQ_URL` is empty, messaging is disabled and outbox rows remain persisted
  (best-effort relay is skipped); publishing throws `RABBITMQ_DISABLED`. Connection failures
  are retried by ticks with `COPILOT_SCHEDULER_RABBITMQ_RECONNECT_MS` backoff.

### Consuming, retries, and DLQ

- Consumers are registered with manual acknowledgements (`noAck: false`) and bounded
  prefetch. Delivered messages are schema-validated; malformed JSON, unsupported
  `schemaVersion`, missing/invalid UUID fields, or oversize bodies are rejected with
  `nack(requeue=false)` and dead-lettered to `m08.dlq`. A successful handler plus
  `processed_messages` insert is followed by `ack`; duplicate `messageId` values are acked
  without re-running the handler.
- Transient handler failures republish the envelope to `m08.copilot.retry` with the original
  routing key, incremented `retryCount`, and per-message `expiration` set to exponential
  backoff. `m08.retry` has no consumer; when the TTL expires RabbitMQ dead-letters the message
  back to `m08.copilot` with its original routing key. Exhausted retries and non-retryable
  errors are `nack(requeue=false)` and land in `m08.dlq` via the queue DLX. If the retry
  publish itself fails, the original delivery is requeued so it is not lost.
- Each consumed M08 RabbitMQ message triggers an idempotent scheduler tick. The timer loop
  also ticks on `COPILOT_SCHEDULER_POLL_INTERVAL_MS`; reconciliation runs each tick and on
  `COPILOT_SCHEDULER_RECONCILE_INTERVAL_MS`.

## REST API

Base port `3008` (`COPILOT_SCHEDULER_PORT`). Pagination uses `limit` (1–1000, default 100)
and `offset` (default 0). List responses include `total`, `limit`, `offset`, `items`, and
`nextOffset` (`null` at the end). Errors map validation to HTTP 400 `VALIDATION_ERROR`,
known conflicts to 409 (`INVALID_COPILOT_STATE`, `COPILOT_ACTIVE`, `COPILOT_NOT_TERMINAL`,
`PAUSE_IN_PROGRESS`), missing resources to 404, dependency failures to their status/code, and
unknown routes to 404 `ROUTE_NOT_FOUND`.

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/health` | DB ping, leadership, scheduler running, RabbitMQ enabled/connected/consuming; `200` ok or `503` degraded/unavailable |
| `GET` | `/metrics` | Scheduler status plus process memory/runtime metrics |
| `GET` | `/scheduler/status` | Leader state, counts, counters, queue view, leases, resources, config, messaging, runtime |
| `GET` | `/scheduler/metrics` | Scheduler status plus process metrics |
| `GET` | `/scheduler/queue` | Paginated persisted queue entries |
| `GET` | `/scheduler/resources` | Capacities, used/remaining resources, free slots, memory, active leases, limits |
| `POST` | `/copilots` | Idempotent registration (`201` created / `200` existing) |
| `GET` | `/copilots` | Paginated list; filters `status`, `country`, `city`, `keyword` |
| `GET` | `/copilots/:copilotId` | Copilot detail with stages, queue position, lease, completion, work state, counts |
| `PATCH` | `/copilots/:copilotId` | Update `name`, `keyword`, `completionConditions` |
| `DELETE` | `/copilots/:copilotId` | Delete terminal Copilot (cascades child data) |
| `POST` | `/copilots/:copilotId/pause` | Request pause / cooperative pause |
| `POST` | `/copilots/:copilotId/resume` | Resume and append to queue |
| `POST` | `/copilots/:copilotId/cancel` | Cancel and cooperate/release active work |
| `POST` | `/copilots/:copilotId/complete` | Request external completion and drain |
| `GET` | `/copilots/:copilotId/progress` | Stages, completion check, work state, queue position, lease, counts |
| `GET` | `/copilots/:copilotId/metrics` | Stage metrics, members, external jobs, retries, blocking, anomalies, events, transitions |
| `GET` | `/copilots/:copilotId/stages` | Persisted stage rows |
| `GET` | `/copilots/:copilotId/leads` | Paginated Copilot lead members |
| `GET` | `/copilots/:copilotId/businesses` | Paginated Copilot business members |
| `GET` | `/copilots/:copilotId/events` | Paginated event history |
| `GET` | `/copilots/:copilotId/anomalies` | Paginated anomalies |
| `GET` | `/copilots/:copilotId/transitions` | Paginated state transition history |

## Existing-service APIs observed and used

No M01–M07 business logic was changed. M08 clients use the existing routes:

- **M01 `geographic-discovery`** (`GEOGRAPHIC_DISCOVERY_URL`):
  `POST /discover` (`country`, `refresh`), `GET /discover/:jobId/status`,
  `POST /discover/city` (`city`, optional `country`), `GET /health`.
- **M03 `search-planner`** (`SEARCH_PLANNER_URL`):
  `POST /plans`, `GET /plans/:planId`, `POST /plans/:planId/pause`,
  `POST /plans/:planId/resume`, `GET /health` (plus jobs/anomalies helpers).
- **M04 `maps-worker`** (`MAPS_WORKER_URL`):
  `GET /worker/status`, `POST /worker/start {planId}`, `POST /worker/pause`,
  `POST /worker/resume`, `GET /health`, and the additive `POST /worker/release {planId?}`.
- **M05 `coverage-engine`** (`COVERAGE_ENGINE_URL`):
  `POST /coverage`, `GET /coverage/:coverageId`, `GET /coverage/:coverageId/metrics`,
  `POST /coverage/:coverageId/pause`, `POST /coverage/:coverageId/resume`, `GET /health`.
- **M06 `deduplication`** (`DEDUPLICATION_URL`):
  `POST /deduplication/jobs` (incremental, idempotency key, `coverageId`/`planId` filters),
  `GET /deduplication/jobs/:jobId`, pause/resume endpoints, `GET /businesses`, `GET /health`.
- **M07 `email-extractor`** (`EMAIL_EXTRACTOR_URL`):
  `POST /extraction/jobs` (incremental, idempotency key, coverage-session or business
  filters plus `includeSocial`), `GET /extraction/jobs/:jobId`, pause/resume endpoints,
  `GET /leads`, `GET /anomalies`, `GET /health`.

M02 and M09 are not implemented or called by M08. M08 does not assume concurrent M04/M05
sessions; city coverage uses one M05 session and country execution uses the single validated
M04 slot.

## Outside-M08 change

`maps-worker` previously had pause/resume but no way to stop the loop and release its active
execution slot for cooperative scheduling. The additive `POST /worker/release` (body optional
`{planId}`) in `maps-worker/src/app.js`/`service.js`:

- validates plan ownership (`409 PLAN_MISMATCH` if a different plan is supplied);
- sets the loop stop flag, interrupts active browser pages, awaits the worker loop exit;
- marks an active execution `interrupted` with error code `WORKER_RELEASED`, retaining
  persisted businesses and leaving the M03 plan/lease untouched so it can be resumed;
- saves worker state `idle` with `planId: null` and returns current worker status.

This is the minimal additive hook needed to stop M04 cooperatively; existing M01–M07 routes
and behavior are otherwise unchanged, and known M07 issues were not addressed.

## Manual commands

These commands were **not executed** during implementation (environment/operation
restrictions). Run them manually in `/home/nabil/Projects/micro-scraper`.

1. **Synchronize the dependency lockfile/node_modules (`amqplib`) — required before Docker
   builds or tests:**

   ```bash
   npm install amqplib@^0.10.5 --save
   # or, to update only the lockfile before an npm ci:
   npm install --package-lock-only
   ```

2. **Run the M08 tests (written, syntax-checked with `node --check`, but not executed):**

   ```bash
   npm run test:copilot-scheduler
   ```

3. **Apply the migration manually** (Compose maps PostgreSQL to host port `5433`; the
   service also runs migrations automatically on startup):

   ```bash
   DATABASE_URL=postgres://geographic:geographic@localhost:5433/geographic_discovery \
     npm run migrate:copilot-scheduler
   ```

4. **Build and start with Docker Compose** (not executed; requires lockfile sync first):

   ```bash
   docker compose build copilot-scheduler
   docker compose up -d
   # or only the new services and their dependencies:
   docker compose up -d rabbitmq copilot-scheduler
   ```

5. **Run the service directly** (after lockfile sync and with a reachable PostgreSQL and
   RabbitMQ; host RabbitMQ is published on `5673`):

   ```bash
   DATABASE_URL=postgres://geographic:geographic@localhost:5433/geographic_discovery \
   RABBITMQ_URL=amqp://copilot:copilot@localhost:5673 \
     npm run start:copilot-scheduler
   ```

   For local style checks:

   ```bash
   for f in copilot-scheduler/src/*.js copilot-scheduler/test/*.js maps-worker/src/app.js maps-worker/src/service.js; do
     node --check "$f"
   done
   ```

## Tests: coverage and not-run status

Deterministic unit/integration-style tests were written using `node:test` with a fixed clock,
in-memory repository implementing the repository contract, fake M01–M07 clients, fake
messaging, and a fake AMQP channel. **They have not been executed** because the task
restrictions prohibit running tests/installing dependencies. All test and source files were
verified with `node --check` only.

Scenarios covered across the five test files (20 areas):

1. Idempotent registration, persistent fair queue, restart ordering.
2. Conditional round-robin quantum rotation; no pause when no eligible waiter exists.
3. One-slot M04 enforcement and preemption request only when saturated after quantum expiry.
4. Free compatible slot used to avoid preemption (multi-slot resource configuration).
5. Persistent fairness/tail rotation and order after restart; existing Copilots not starved.
6. City pipeline M01→M03→M05→M06→M07 progressive waves and natural completion.
7. Country pipeline M01→M03→M04→M06/M07 progressive processing while discovery/execution
   continues.
8. Retryable failure backoff (before/at `retryAfter`), persistence, exhaustion to failed.
9. Blocking conditions (`CITY_AMBIGUOUS`) and pause/resume/cancel/complete lifecycle.
10. External completion drain (`draining` → `completed` with `completionType: external`).
11. Natural completion gated on all stages terminal, no recoverable external jobs/retries/
    blocking conditions; completion guards.
12. Lease renewal while owned and expired-lease recovery with anomaly/reacquire.
13. Reconciliation of orphan `running`/`pausing`/`paused`/`queued`/`retrying` states.
14. Preemption confirmation timeout fallback with `PREEMPTION_TIMEOUT`.
15. Memory pressure `waiting_for_resources` then scheduling after recovery.
16. Transactional outbox persistence + publisher-confirm relay and idempotent redelivery.
17. RabbitMQ durable topology, persistent publisher properties, manual ack, duplicate
    `messageId` suppression.
18. Retry exchange TTL/backoff, exhaustion/DLQ, malformed/oversize/schema-invalid rejection,
    oversize publish guard.
19. REST contracts: registration/idempotency, pagination, detail/sub-resources, validation
    and error mapping, health/degraded, scheduler status/metrics/queue/resources.
20. Business/lead membership refresh from M06/M07, metrics/progress views, terminal update/
    delete rules, and idempotent lifecycle actions.

## Limitations and notes

- **Lockfile/node_modules are not synchronized for `amqplib`** (see prerequisite above);
  Docker `npm ci` will fail until `npm install`/lockfile update is run manually.
- Tests were not executed; they exercise fake clients/repository rather than live PostgreSQL,
  RabbitMQ, Docker, or M01–M07 services. Environment operations (migrations, builds, real
  searches) were intentionally not run and no data/volumes were modified or deleted.
- Production scheduling is limited to one M04/M05 pipeline slot (`COPILOT_SCHEDULER_MAPS_WORKER_SLOTS=1`)
  because concurrent M04/M05 execution is not a supported capability. Dedup/extraction
  capacities default to 1 each and browser capacity to 2.
- M08 assumes existing M03/M05/M06/M07 APIs behave as observed (pause/resume may return 409
  when already in a state; M08 tolerates those 409s). Known M07 issues were intentionally
  left untouched. M02/M09 are not implemented.
- Cooperative worker release interrupts M04 execution (`WORKER_RELEASED`) and requires the
  additive `maps-worker` endpoint. If a downstream service is unavailable, the stage follows
  retry/block/fail policy; M08 cannot force completion while external jobs are nonterminal or
  unknown.
- Completion is end-to-end: a Copilot can remain `running`/`draining`/`retrying`/`blocked`
  indefinitely if downstream discovery never converges or a dependency stays blocked; there
  are no arbitrary execution/business/lead cutoffs.
- RabbitMQ messaging is best-effort from the tick loop and idempotent via `processed_messages`;
  with `RABBITMQ_URL` unset the REST/scheduler/pipeline still operate using PostgreSQL while
  outbox publication is skipped. The outbox can emit duplicates on crash after publish; this
  is why at-least-once consumers must deduplicate by `messageId`.
- The service exposes no authentication/authorization layer, consistent with the internal
  Compose deployment; it should not be exposed publicly without a gateway.
- There are no down migrations; `001_copilot_scheduler.sql` is the single initial migration.
