# M07/M08 performance handoff

Read this file first for the current work. Use the listed source files for targeted inspection when a claim matters or code has changed. This is a retrieval map, not proof that tests passed.

## Scope and restrictions

M01 and M03–M07 were reported validated for MVP; M07 commit is `d4bead8`. M08 remains uncommitted. Preserve all pre-existing changes and data. Do not implement M09.

Owner-reported Amsterdam validation: imported 1,398 historical canonical businesses, reused converged M05 coverage, and produced qualified leads without repeating Maps discovery. Preserve the running `m08-validation-a` job.

Do not execute tests, install dependencies, build images, restart containers, run migrations, commit, push, or start Maps discovery. The owner performs runtime validation.

## Current implementation: M08-06 batching

- M07 POST `/extraction/jobs` accepts `filters.businessIds` (nonempty UUID array), retaining `businessId`. Normalization validates, deduplicates and sorts array IDs. Both fields together intersect.
- Website selection constrains both eligibility and aggregated business associations to the requested scope. Existing GROUP BY website ID creates one task per website per job even for shared websites.
- Explicit business scopes remain eligible for task creation even when a previous job processed the website: the unchanged page/DNS caches and existing adaptive pools handle reuse. This permits new branch associations without globally skipping a previously crawled website.
- M08 batches pending members with `COPILOT_SCHEDULER_EXTRACTION_BATCH_SIZE=100`. This is a batch size, not a total limit. Single-member batches retain the legacy `businessId` request shape.
- `external_jobs.request_payload` persists exact batch IDs; request keys hash sorted membership. The existing submission ledger/idempotency keys protect recovery between request submission and checkpoint persistence.
- Completed job payload IDs form the accounted-member set. Pending selection excludes those IDs directly in SQL; it never advances a mutable member offset.
- Existing single-business active jobs are polled using their original external ID and payload. Legacy coverage-scoped jobs are preserved; their completion does not falsely account for unspecified members. Their results can be reused through caches in subsequent exact-member jobs.
- Extraction checkpoints retain old fields but use `memberScopeVersion=3`, `activeJobId`, `activeJobExternalId`, `activeBusinessIds`, and timing metadata. `businessOffset` is no longer authoritative.
- Qualified lead membership refreshes during running jobs with job provenance and exact membership filtering. Completed jobs can import prior qualified associations for the same requested members.
- Metrics include completed/pending businesses, active batches, distinct qualified businesses, anomalies and businesses per minute. Completion requires deduplication finalized, no active batch and no pending member.

## Current implementation: M08-07 resource release

- `pipeline.releaseDiscovery` requires terminal coverage and an inactive M04 worker. If M04 retains a plan assignment, that plan must match persisted M05 plan provenance (or the country search plan); release is requested and status rechecked.
- Only after confirmation does M08 finalize its Maps scheduling lease and discovery browser reservation. Enrichment continues without that lease.
- Recovery treats running/draining Copilots with terminal coverage as enrichment work, rather than orphan discovery. Scheduler eligibility excludes terminal coverage so it cannot reacquire Maps for enrichment.
- Background enrichment can transition a Copilot to completed without a Maps lease. Manual stop after terminal discovery does not pause another worker.
- Existing conditional 10-minute rotation and cooperative ownership safeguards remain in place.

## Exact files changed for this performance task

Runtime/config:

- `.env.example`
- `compose.yaml`
- `email-extractor/src/app.js`
- `email-extractor/src/service.js`
- `email-extractor/src/repository.js`
- `copilot-scheduler/src/config.js`
- `copilot-scheduler/src/pipeline.js`
- `copilot-scheduler/src/repository.js`
- `copilot-scheduler/src/service.js`
- `copilot-scheduler/src/recovery.js`
- `copilot-scheduler/src/scheduler.js`

Regression code:

- `email-extractor/test/business-batches.test.js` — API and normalization compatibility/validation.
- `email-extractor/test/postgres.test.js` — exact membership, shared-website grouping, idempotency and cache reuse.
- `copilot-scheduler/test/07-batching.test.js` — 101+ members, late insert, lost active cursor, legacy job continuation, progressive leads, ownership confirmation and slot reuse.
- `copilot-scheduler/test/helpers.js` — pending-member repository methods; legacy deterministic tests explicitly use batch size 1. New batch tests override to 100 and assert the production default.
- `copilot-scheduler/test/02-pipeline.test.js` — batch checkpoint/progressive lead expectations and terminal completion timing.

Documentation: `docs/m08-performance-handoff.md` (this file) and `PROJECT_MAP.md` (pointer to this handoff). Other dirty files predate this task; preserve them.

## Migration and validation status

No database migration required: existing jobs, external job payloads, stage metrics and JSON checkpoints store batch state. New repository methods query existing membership tables. No dependencies added.

No tests, migrations, deployments or live requests have been executed by the assistant for this task. Runtime pass counts are unknown. Previous owner reports (M05 5/5, M08 28/34 before the preceding fixes) do not validate these changes.

## Resume efficiently

1. Read this file and `git status --short`.
2. Inspect only the relevant function: M07 `normalizeFilters` / `selectEligibleWebsites`, M08 `advanceExtraction` / `releaseDiscovery`, scheduler eligibility or recovery lease handling.
3. Keep the running validation job and persisted legacy job IDs intact. Do not restart discovery for terminal coverage.
4. Owner should validate batch scope/task counts, shared websites, cache hits, restart/idempotency, late member insertion, progressive leads, and confirmed Maps slot handoff.
5. Update this file with observed validation results. Do not convert unexecuted regression code into claims of passing tests.

## Completion review

The follow-up review corrected background enrichment retry handling: lease-free jobs honor retryAfter, resume the original ledger request, transition to failed/blocked on terminal outcomes, and resume system-paused enrichment without reacquiring Maps. A retry/blocked/failed enrichment result no longer retains a terminal discovery lease when safe worker release is confirmed. Cancelled or blocked external extraction jobs preserve their checkpoints for explicit review. Resume conflicts poll the original job (a previous resume may already have succeeded). Repeated terminal extraction checks avoid duplicate completion events.

Additional regression code in `07-batching.test.js` covers retry backoff, original-request reuse, system pause recovery and retry exhaustion. This review changed `copilot-scheduler/src/pipeline.js`, `copilot-scheduler/src/service.js`, that test file and this handoff. Tests remain unexecuted. No migration is required.
