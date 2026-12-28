# Micro Scraper Project Map

Compact handoff map for resuming work. Read this first, then the service doc and source area for the task. Update this file when architecture or project status changes.

## Current shape

Node.js 22+ monorepo of independent Fastify services sharing PostgreSQL (`geographic_discovery` database, service-owned schemas) and Docker Compose. Root M01 is the GeoNames geography service. Each service owns its API, migrations, and tests.

```mermaid
flowchart LR
  M01[M01 Geographic Discovery :3001] --> M03[M03 Search Planner :3003]
  M03 --> M04[M04 Maps Worker :3004]
  M04 --> M05[M05 Coverage Engine :3005]
  M05 --> M06[M06 Deduplication :3006]
  M06 --> M07[M07 Email Extractor :3007]
  M01 -. published geography .-> M03
  M03 -. search jobs .-> M04
  M06 -. canonical businesses + websites .-> M07
  M07 --> M08[M08 Copilot Scheduler :3008]
  M08 --> M09[M09 EmailCopilot :3009]
  M09 --> EC[EmailCopilot API]
  M08 --> Q[(RabbitMQ)]
  M08 -. orchestrates services .-> M03
  M08 -. orchestrates services .-> M04
  M08 -. orchestrates services .-> M05
  M08 -. orchestrates services .-> M06
  M08 -. orchestrates services .-> M07
  M01 --- DB[(PostgreSQL)]
  M03 --- DB
  M04 --- DB
  M05 --- DB
  M06 --- DB
  M07 --- DB
  M08 --- DB
  M09 --- DB
```

## Service map

| Module | Location | Port | Role | Main persistence |
|---|---|---:|---|---|
| M01 Geographic Discovery | root `src/`, `db/migrations/` | 3001 | GeoNames country/city data, validation, deduplication, published geography | geography tables |
| M03 Search Planner | `search-planner/` | 3003 | Plans keyword/location jobs, imports M01 places, leases jobs | `search_planner` |
| M04 Maps Worker | `maps-worker/` | 3004 | Executes Maps collection and asynchronous detail enrichment | `maps_worker` |
| M05 Coverage Engine | `coverage-engine/` | 3005 | Coverage planning and session status | `coverage_engine` |
| M06 Deduplication | `deduplication/` | 3006 | Match/merge observations into canonical businesses and websites | `deduplication` |
| M07 Email Extractor | `email-extractor/` | 3007 | Crawl M06 websites, extract/validate/rank emails, associate with businesses | `email_extractor` |
| M08 Copilot Scheduler | `copilot-scheduler/` | 3008 | Orchestrates pipeline stages, leases, recovery, RabbitMQ messaging | `copilot_scheduler` |
| M09 EmailCopilot | `email-copilot/` | 3009 | Maps external Copilots to M08 children and delivers qualified leads | `email_copilot` |

M02 is postponed. M09 is the EmailCopilot integration and is disabled until `EMAIL_COPILOT_ENABLED=true`. Do not launch new Maps searches or resume paused M05 work unless specifically requested.

## Data flow

1. M01 discovers and publishes geographic datasets.
2. M03 imports geography and creates search jobs from user keywords.
3. M04 performs Maps collection; M05 manages coverage progression.
4. M06 deduplicates observations into businesses and website relationships.
5. M07 consumes M06 business/website data without modifying M06 records.
6. M08 schedules and recovers pipeline work; it coordinates the services but does not replace their service-owned data.
7. M09 maps an external EmailCopilot onto one M08 child per geographic scope and delivers qualified leads. It does not change M07 association logic.

## Start and inspect

```sh
docker compose up --build -d
docker compose ps
curl -fsS http://localhost:3001/health
curl -fsS http://localhost:3007/health
curl -fsS http://localhost:3008/health
curl -fsS http://localhost:3009/health
```

PostgreSQL host port is 5433; Compose service hostname is `postgres:5432`. RabbitMQ management is host port 15673. Runtime settings are in `.env.example`; secrets belong in ignored `.env`.

External DNS is DoH-first for M01 GeoNames HTTP, M04/M07 Chromium, and M07 email validation and crawling. Docker internal DNS and localhost resolution stay on the system resolver. See `docs/doh-dns.md`. No migration is required for that change.

Root package scripts are the index for tests and migrations:

```sh
cat package.json
npm test
npm run test:postgres
```

Use service-specific test scripts for M03–M08. Live validation scripts may call external providers; inspect their package script before running. Do not run live searches as part of routine tests.

## Source navigation

Usual service layout: `src/{app,server,service,repository,config}.js`, `db/migrations/`, `test/`, `Dockerfile`. `app.js` wires routes, `service.js` holds orchestration/business logic, and `repository.js` owns SQL. M07 also has focused modules for crawl safety, fetch, discovery, extraction, DNS, ranking, browser fallback, and concurrency.

Useful docs:

- `README.md` — M01 startup and API plus root service index.
- `docs/m06-deduplication.md` — canonical businesses and website relationships.
- `docs/m07-email-extractor.md` — M07 endpoints, behavior, validation, and operating notes.
- `docs/m08-copilot-scheduler.md` — scheduler workflow and API.
- `docs/m09-email-copilot.md` — EmailCopilot mapping, delivery, and contract uncertainties.
- `docs/m06-validation.md` — prior M06 validation notes.

## M07 resume checklist

- First inspect actual M06 records and schemas; do not rely on historical counts in the original brief.
- Backfill and incremental ingestion must preserve M06 IDs and provenance; never mutate M06 data.
- Begin real validation with existing Marrakech / Dentists M06 data only. No new Maps searches; do not resume paused M05 sessions. Do not process Amsterdam, Istanbul, or Casablanca before Marrakech review.
- Inspect the current working tree before editing: there may be user changes. Current map creation was done with pre-existing modifications in `.env.example`, `compose.yaml`, M06/M07 files, package files, and untracked M08 files; preserve them.
- Verify idempotency and persistence before reporting counts. Report observed data only; no fabricated or guessed emails.
- Original M07 brief is in the user-provided pasted text attachment (not a tracked repository file). Use `docs/m07-email-extractor.md` as the maintained project reference.

## Working conventions

- Preserve service boundaries and existing schemas/contracts.
- Read the local service docs and migrations before changing APIs or SQL.
- Use deterministic fixtures for automated tests; reserve external calls for explicitly requested live validation.
- Never commit credentials or alter/delete upstream M06 records.
- Before committing, inspect `git diff` and `git status`; include only intended files.

## Current M07/M08 performance work

Read `docs/m08-performance-handoff.md` before broad exploration. It records batching, independent discovery resource release, exact changed files, recovery compatibility, and unexecuted validation status. Follow source links there for targeted checks.

For continuous M07 website workers and progressive DNS/quality updates, read `docs/m07-worker-performance.md` first. That document now also records the fair website scheduler and social-profile scope. Runtime validation remains pending. No migration is required for that scheduler.

For M04 discovery versus asynchronous detail enrichment, read `docs/m04-detail-enrichment.md`. Migration `003_detail_enrichment.sql` is required and was not applied. M08 does not yet wait for that queue.
