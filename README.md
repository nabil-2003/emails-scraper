# Geographic Discovery — Microservice 01

An independent Node.js/Fastify service that discovers GeoNames populated places (`featureClass=P`), validates and deduplicates results, checkpoints them in PostgreSQL, reconciles country-wide coverage, and publishes versioned country datasets. It does not contain lead-search, keyword, scheduling, maps-scraping, or email logic.

## V1 operational lifecycle

`COPILOT_ACTIVE_SCRAPE_MAX_MINUTES` defaults to 90. M08 persists one active-time budget per parent scheduling group, separate from the 600-second round-robin quantum. It counts confirmed Maps discovery/detail and M07 leased website/page activity. Queue, preparation, pause, quota wait, dependency wait and backend delivery time do not consume the budget. A scheduler restart begins a new confirmed interval, so downtime is not charged. A gap larger than two lease heartbeats or three poll intervals is conservatively excluded. The `/copilots/:id/progress` response includes the persisted budget and remaining milliseconds. Exhaustion cooperatively stops children with `time_budget_exhausted`; natural pipeline exhaustion uses `coverage_exhausted`.

M09 runs completion cleanup only after backend completion is acknowledged, all children are completed, worker leases are released and deliveries and retries are resolved. It deletes M07 page tasks, website tasks and job checkpoints in configurable batches; final emails, observations, associations, M07 job summaries and delivery records remain. Expired crawl cache entries are deleted only when associated with that completed parent and not referenced by another unfinished job. M07 separately removes redundant raw HTML from parsed shared cache entries; the parsed extraction remains usable. `EMAIL_COPILOT_CLEANUP_DRY_RUN=true` reports candidates without deleting them. `EMAIL_COPILOT_CLEANUP_INTERVAL_MS`, `EMAIL_COPILOT_CLEANUP_BATCH_SIZE`, `EMAIL_COPILOT_CLEANUP_BATCHES_PER_RUN`, `EXTRACTOR_CACHE_COMPACT_INTERVAL_MS` and `EXTRACTOR_CACHE_COMPACT_BATCH_SIZE` control bounded maintenance. PostgreSQL may reuse dead space after ordinary vacuum; logical deletion does not guarantee immediate filesystem shrinkage.

Production deployment is manual. The workflow never resets operational tables, purges queues or launches the mock E2E. See [Oracle deployment](docs/oracle-deployment.md) for backup and rollback steps. Run the E2E script only in an isolated test environment; its success requires legitimate completion reasons, no active leases, and resolved deliveries.

## Configuration and startup

Requirements: Node.js 22+, Docker Compose, and a GeoNames account username with API access.

```sh
cp .env.example .env
# Set GEONAMES_USERNAME in .env.
docker compose up --build -d
curl http://localhost:3001/health
```

Default GeoNames settings:

```text
GEONAMES_BASE_URL=https://secure.geonames.org
GEONAMES_USERNAME=
GEONAMES_PAGE_SIZE=1000
GEONAMES_MAX_START_ROW=5000
GEONAMES_HOURLY_CREDIT_LIMIT=1000
GEONAMES_DAILY_CREDIT_LIMIT=10000
GEONAMES_DOH_ENABLED=true
GEONAMES_CONVENTIONAL_DNS_FALLBACK=false
```

GeoNames HTTP requests keep the configured hostname and normal TLS verification. External DNS uses Cloudflare DoH, then Google DoH. Resolver addresses are pinned only for those DoH endpoints. Conventional external DNS is disabled unless `GEONAMES_CONVENTIONAL_DNS_FALLBACK=true`. Docker and localhost names are unchanged. See `docs/doh-dns.md`.

The corresponding partition capacity is 6,000 rows per provider query. This is a GeoNames pagination constraint, not a country/location cap. The service subdivides administrative or geographic queries that exceed it. Request rate and retry behavior are configurable through `.env.example`.

PostgreSQL is available on port `5433` on the host. Persistent data uses the `geographic-postgres` volume. The service container applies pending migrations at startup. `GET /health` checks both the database and that a GeoNames username is configured.

To run the Node service outside Docker while using Compose PostgreSQL:

```sh
npm ci
export DATABASE_URL=postgres://geographic:geographic@localhost:5433/geographic_discovery
export GEONAMES_USERNAME=your_geonames_username
npm run migrate
npm start
```

## REST API

### `POST /discover`

```json
{ "country": "Morocco", "refresh": false }
```

Accepts country names or ISO alpha-2 codes. The response includes `jobId`, normalized `countryCode`, `cached`, `cacheStatus`, `refresh`, and the current job `status`. A running country job is shared by concurrent clients. `refresh: true` creates a replacement dataset; the previously published dataset stays available until the replacement finishes successfully.

### `POST /discover/city`

Resolves a city with GeoNames exact-name search, optionally scoped by any country name or ISO code:

```json
{ "city": "Amsterdam", "country": "Netherlands" }
```

`country` is optional. Distinct populated places with the same name remain `ambiguous`. If one populated place has only matching `PPLX` sections in the same administrative hierarchy and its GeoNames bounding box contains them, the city is resolved; uncertain matches remain `ambiguous`. City requests accept only `city` and optional `country`. Coordinates and radius are not inputs.

A resolved result includes the GeoNames city record, coordinate values, `boundaryStatus`, and direct GeoNames `PPLX` child records in `neighborhoods`. When GeoNames supplies a `bbox`, it is identified as a `bounding_box` from `getJSON`, including its `accuracyLevel`; it is not a polygon or a claim of a municipal legal boundary. Missing bounds remain unavailable. Neighborhoods are the provider's returned child records only and are not represented as exhaustive neighborhood coverage.

The result reports `candidateCount`, unique and duplicate candidate counts, foreign/invalid record counts, `candidatesComplete`, neighborhood completeness, warnings, and cache/provider-request metadata. If the provider pagination ceiling prevents retrieving every ambiguous candidate, `status` is `incomplete` and `candidatesComplete` is false; add a country to refine the lookup. `not_found` returns HTTP 404. PostgreSQL advisory locks serialize same-query discovery across service instances, and cached responses make no GeoNames requests.

When quota is exhausted, the route returns HTTP 503 with a durable `jobId`, `status: "waiting_quota"`, and `quotaWait.retryAt`; poll `GET /discover/city/:jobId/status`. Candidate and child pages resume from their last committed cursor, and only the completed result is written to the city cache. City records, direct neighborhood records, and query results are stored independently of country-wide jobs and business categories.

### `GET /discover/:jobId/status`

Returns job status and phase, provider-reported country total, raw and unique valid records, duplicate/foreign/invalid counts, administrative/spatial partition progress, API request count, elapsed milliseconds, and the reconciliation report. Completion statuses:

- `waiting_quota`: resumable discovery paused until `quotaWait.retryAt`; this is not success or a terminal failure.
- `complete`: no known coverage anomalies.
- `complete_with_anomalies`: retrieval completed, but counts/records have reported anomalies.
- `partial`: unresolved partitions or an interrupted/failed job with usable staged records.
- `failed`: job failed before yielding usable records.

Matching provider totals alone never establishes completeness; `reconciliation.countsAloneEstablishCompleteness` remains false.

### `GET /discover/:jobId/places?limit=100&offset=0`

Returns validated records for a job, including `geonameId`, names, country, coordinates, population, feature class/code, and administrative codes. The API limits page size to 1,000 records, not the total number of records consumers can access. Partial staged records can be inspected too.

### `GET /countries/:countryCode/places?limit=100&offset=0`

Returns the currently published PostgreSQL dataset for the country. It does not trigger discovery. Refresh publication is atomic, so callers continue to see the last successful dataset while a refresh is running or has failed.

### `GET /discover/:jobId/anomalies?limit=100&offset=0`

Pages through retained invalid/foreign records, administrative/spatial reconciliation issues, and other investigation details.

## Discovery and recovery behavior

1. Normalize the country name/code and check the published country dataset.
2. Query GeoNames `countryInfoJSON` for country metadata and dynamic north/south/east/west bounds.
3. Discover `ADM1` regions and query populated places by administrative code. Oversized regions are recursively explored through `ADM2`–`ADM4`; unassigned `adminCode1=00` is queried separately.
4. If administrative discovery cannot cover the provider count, recursively subdivide the country bounds along the longest dimension. Antimeridian-crossing bounds are split at ±180 degrees. A partition that cannot be split at floating-point precision is recorded as unresolved instead of looping or being silently discarded.
5. Validate every record, quarantine invalid and foreign-country records, and deduplicate by GeoNames ID.
6. Reconcile provider totals, raw rows, unique valid records, foreign/invalid records, duplicates, and partition state. Expose unresolved differences rather than claiming count equality proves completeness.

Provider page requests respect `GEONAMES_PAGE_SIZE` and `GEONAMES_MAX_START_ROW`. Network/5xx failures use bounded exponential backoff with jitter; quota and permanent provider errors are not retried indefinitely. Each downloaded page and its checkpoint are committed transactionally. Interrupted jobs resume from their persisted `next_start_row`; multiple service instances coordinate jobs with PostgreSQL advisory locks.

Local budget denials and provider codes 18/19/20 persist quota waits without consuming ordinary failure retries. Account cooldown fallbacks are 60 minutes for hourly, 24 hours for daily, and seven days for weekly exhaustion. A valid HTTP `Retry-After` timestamp can extend, but never shorten, the corresponding fallback; an existing later account cooldown is retained. These are conservative local recovery policies, not provider reset guarantees. The credit ledger is unchanged when a cooldown is recorded.

Country metadata, administrative pages, populated-place partition pages, and city candidate/child pages commit with their resume checkpoints. Quota waits release worker locks; eligible jobs are resumed by the service timer and on service startup. A quota-waiting refresh does not replace the previously published country dataset.

The schema is managed by `db/migrations/001_initial.sql` through `005_geonames_quota_recovery.sql`. `countries`, `administrative_regions`, `populated_places`, `discovery_jobs`, `discovery_partitions`, `discovery_anomalies`, `city_records`, `city_neighborhoods`, `city_search_cache`, and the quota recovery tables contain geography, checkpoints, and quota diagnostics, not business niches or users.

## Tests

Unit tests:

```sh
npm ci
npm test
```

PostgreSQL integration tests use deterministic provider fixtures to verify concurrency, cache reuse, refresh publication, administrative-to-spatial fallback, foreign/invalid rejection, boundary deduplication, checkpoint recovery, and quota failure:

```sh
docker compose up -d postgres
DATABASE_URL=postgres://geographic:geographic@localhost:5433/geographic_discovery npm run test:postgres
docker compose stop postgres
```

These are simulated provider scenarios, not real GeoNames results.

City persistence, advisory-lock coordination, cache reuse, restart reuse, ambiguity handling, and strict rejection of coordinate/radius inputs use an isolated PostgreSQL schema and deterministic provider fixtures:

```sh
docker compose up -d postgres
DATABASE_URL=postgres://geographic:geographic@localhost:5433/geographic_discovery npm run test:city-postgres
```

### Real GeoNames validation

With the service and PostgreSQL running, export credentials into the live-test process. The live test makes real GeoNames requests for all three countries, follows REST pagination through every returned location, compares GeoNames IDs with the included previous-experiment JSON files, checks cache reuse, concurrent refresh, restart persistence, normalization, and invalid-country handling.

```sh
set -a
. ./.env
set +a
npm run test:live
```

The live test also requires Docker Compose access because it restarts the running service for the persistence check. Real provider failures/quota exhaustion are not deliberately induced; retry/quota behavior is covered by controlled integration fixtures to avoid exhausting an account quota.

### Real city validation

The city integration test calls the running Fastify service, which makes real GeoNames `searchJSON`, `getJSON`, and `childrenJSON` requests. It verifies Casablanca, Amsterdam, Istanbul, their persisted bounding boxes and returned direct `PPLX` children, cache reuse, global `Springfield` ambiguity, and rejection of coordinate/radius input. It also checks PostgreSQL persistence. Run inside the service container so it can use the Compose PostgreSQL hostname:

```sh
docker compose exec geographic-discovery npm run test:city-live
```

## Search Planner — Microservice 03

The independent Fastify service on port `3003` plans search jobs from original user-provided keywords and the published PostgreSQL datasets exposed by Geographic Discovery. It does not generate or translate keywords and does not run Maps searches or scraping. Plans and jobs use the `search_planner` schema in the shared PostgreSQL database; the service applies its own migrations at startup and resumes interrupted plans from persistent checkpoints.

Start the service and verify its health:

```sh
docker compose up --build -d search-planner
curl http://localhost:3003/health
```

Create a country plan or city plan:

```sh
curl -X POST http://localhost:3003/plans \
  -H 'content-type: application/json' \
  -d '{"keywords":["Dentists"],"country":"Morocco"}'

curl -X POST http://localhost:3003/plans \
  -H 'content-type: application/json' \
  -d '{"keywords":["Dentists"],"country":"Morocco","city":"Casablanca"}'
```

The accepted response contains a deterministic `planId`; poll `GET /plans/:planId` until `status` is `complete`, `needs_resolution`, or `failed`. Country plans import locations page by page and generate jobs in persistent batches, ordered by population with stable name/region/GeoNames-ID tie-breakers. Page and batch sizes are not total-result limits. `GET /plans/:planId/jobs?limit=100&offset=0` pages generated jobs, and `GET /plans/:planId/anomalies?limit=100&offset=0` exposes geographic discovery anomalies. A city plan creates only its whole-city job(s) initially. When requested by a downstream coverage process, `POST /plans/:planId/expand` can generate jobs for stored GeoNames neighborhoods or subdivide an available city bounding box; absent bounds are not fabricated. Ambiguous city matches produce `needs_resolution` and no jobs.

Lifecycle endpoints:

```text
POST /plans/:planId/pause
POST /plans/:planId/resume
POST /plans/:planId/expand
POST /plans/:planId/jobs/claim
POST /jobs/:jobId/lease/renew
POST /jobs/:jobId/result
```

Workers claim jobs with `{"workerId":"worker-1","limit":10}`. Claims are transactional and lease-bound; result updates require the same worker's unexpired lease. A worker can renew a still-valid lease with `POST /jobs/:jobId/lease/renew` and `{"workerId":"worker-1"}`; expired or differently owned leases return `409`. Failed jobs can be reclaimed with `retryFailed: true`. Coordinates and radius are not accepted as plan inputs.

Run planner unit tests and PostgreSQL lifecycle tests:

```sh
npm run test:planner
docker compose up -d postgres
DATABASE_URL=postgres://geographic:geographic@localhost:5433/geographic_discovery npm run test:planner:postgres
```

The PostgreSQL lifecycle test uses deterministic Geographic Discovery fixtures, not live provider data. To verify the running planner against the real Geographic Discovery REST service and PostgreSQL, run:

```sh
DATABASE_URL=postgres://geographic:geographic@localhost:5433/geographic_discovery \
  npm run test:planner:live
```

The real integration command creates the three requested country plans, the Casablanca/Amsterdam/Istanbul city plans, a multiple-keyword plan, and a Springfield ambiguity check. It verifies idempotent plan reuse, generated-query contents, geographic anomaly exposure, and persisted plan/job counts. It reports actual locations, jobs, neighborhoods, coordinates/bounds when available, and generation durations. The test only plans search jobs; it never reports Maps or scraper results.

## Google Maps Worker — Microservice 04

The independent Playwright/Fastify worker runs on port `3004`. It claims jobs from Microservice 03, opens Google Maps in headless Chromium, continuously extracts visible result cards while scrolling the virtualized feed, and persists each listing in the `maps_worker` PostgreSQL schema. It does not crawl business websites or extract email addresses. Headless mode launches full Chromium with secure DNS (Cloudflare, then Google) rather than `chrome-headless-shell`. No CAPTCHA, unusual-traffic screen, or access restriction is bypassed; the affected job is reported as blocked/failed with partial data retained.

Start the worker after PostgreSQL and Search Planner are available:

```sh
docker compose up --build -d maps-worker
curl http://localhost:3004/health
```

Start the three requested city searches by using their Microservice 03 plan IDs:

```sh
curl -X POST http://localhost:3004/worker/start \
  -H 'content-type: application/json' \
  -d '{"planId":"<search-planner-plan-uuid>"}'
```

The worker claims jobs from that plan sequentially. Check `GET /worker/status`; when it returns a `currentExecutionId`, inspect `GET /executions/:executionId` and page its stored results with `GET /executions/:executionId/businesses?limit=100&offset=0`. Control the worker with `POST /worker/pause` and `POST /worker/resume`. Start another plan after the current run is idle or blocked. A plan with a provider restriction remains failed in Search Planner for explicit later retry.

Executions report the actual termination reason (`explicit_end_of_results`, `empty_results`, `scroll_stagnation`, loading/network/browser failure, or provider restriction) and whether completeness is uncertain. Scrolling continues until an explicit end, empty result, manual pause, provider/browser failure, or observable stagnation; the worker does not cap scroll count or listing count. Stagnation and temporary-loading timeouts are configurable in `.env.example` and never count as successful completeness.

Search Planner uses expiring worker leases. M04 therefore renews its claim through the additive `POST /jobs/:jobId/lease/renew` endpoint, which only extends a still-valid lease owned by the requesting worker. Results are reported to M03 only while that same lease remains valid. Interrupted executions retain their businesses and resume the query after restart; replayed listings are deduplicated within the execution.

Run unit and PostgreSQL lifecycle tests:

```sh
npm run test:maps-worker
DATABASE_URL=postgres://geographic:geographic@localhost:5433/geographic_discovery npm run test:maps-worker:postgres
```

The PostgreSQL lifecycle suite uses controlled browser/Planner fixtures and verifies incremental writes, duplicate prevention, browser-interruption recovery, and pause/resume. For live validation, first ensure the Compose stack and live Search Planner plans are available, then run:

```sh
DATABASE_URL=postgres://geographic:geographic@localhost:5433/geographic_discovery \
  npm run test:maps-worker:live
```

The first run uses real Google Maps pages and real M03/PostgreSQL integrations. Successful executions are reused on later invocations (`executedThisRun: false`) rather than searched again; incomplete/failed executions can be retried by explicitly rerunning the command, but provider-blocked executions are not retried. It makes no claim of successful searches if Google blocks access and stops rather than attempting to bypass restrictions. It also runs a temporary lease-renewal API check and removes that exact test plan afterward.

## Adaptive Geographic Coverage Engine — Microservice 05

The independent Fastify service on port `3005` persists coverage sessions, a priority queue of geographic zones, M03 job references, M04 execution references, per-search yield, and plan-level listing and website identities in the `coverage_engine` PostgreSQL schema. It reuses a completed whole-city M04 execution when one exists for the same M03 plan. It creates idempotent geographic jobs through M03, and M04 executes them with a requested center and zoom. M05 never interprets the requested viewport as a strict result boundary. Convergence means its generated search tree has reached the configured geographic resolution or repeated low yield; it does not prove exhaustive coverage.

Start the services with `docker compose up --build -d coverage-engine`. Submit `POST /coverage` with `{"country":"Morocco","city":"Marrakech","keyword":"Dentists"}` or a `keywords` array. Coordinates and zoom are internal parameters. The response contains a `coverageId`. Inspect `GET /coverage/:coverageId`, `/zones`, `/jobs`, `/metrics`, `/businesses`, and `/anomalies`. Use `POST /coverage/:coverageId/pause` and `/resume`. `GET /health` checks PostgreSQL.

`COVERAGE_MIN_RESOLUTION_DEGREES`, `COVERAGE_MIN_RESOLUTION_FRACTION`, `COVERAGE_MIN_YIELD_PER_MINUTE`, and `COVERAGE_LOW_YIELD_OBSERVATIONS` configure convergence. The effective minimum cell span is the greater of the absolute degree value and the fraction of the M01 city box's largest span. There is no fixed count limit on jobs, cells, listings, or scroll operations. M05 resumes running sessions from PostgreSQL on service restart and uses unique fingerprints to avoid equivalent searches. A `partial` M04 execution (for example `scroll_stagnation` without an explicit end marker) is recorded as a `partial` anomaly and its retained listings are kept; the zone's split/neighborhood progression continues instead of failing the session. Provider `blocked` and `failed` executions still stop the session. Resuming a paused or failed session requeues unfinished `running` and `partial` zones and reuses already-recorded execution metrics without re-inserting identities or duplicate anomalies. The website and listing identity sets support coverage measurement; full entity merging is deferred to M06.

Run `npm run test:coverage-engine` for unit and API tests. Set `DATABASE_URL` to run its PostgreSQL integration test as well.

## Business Identity & Deduplication — Microservice 06

The independent Fastify service on port `3006` consumes persisted M04 observations (joined with M03 plans/jobs and M05 coverage sessions) and maintains a canonical business registry and separate website registry in the `deduplication` PostgreSQL schema. It preserves every original observation and provenance, stores raw and normalized values, and never modifies or deletes M04/M05 rows. Start it with `docker compose up --build -d deduplication` (depends only on PostgreSQL); `GET /health` checks the database.

Normalization uses `libphonenumber-js` for country-aware international phones and `tldts` for Public Suffix List domains, with Unicode-aware handling of Latin, Turkish and Arabic names. Website normalization strips tracking parameters while preserving meaningful paths and queries; different URLs on the same domain stay distinct. The service matches deterministically first (same reliable Place ID; same normalized phone + compatible address; same normalized website URL + compatible address), then with conservative fuzzy rules (shared phone/website + similar name + close reliable coordinates). Name, website domain, proximity or shared phone alone never auto-merge; missing fields are not equality; unreliable coordinates never influence geographic matching; conflicting reliable identifiers/addresses/locations block automatic merges; different reliable Place IDs remain ambiguous. A transitive conflict guard checks every member pair before merging clusters. Decisions store score, evidence, reason and `m06-v1` algorithm version; merges retain complementary fields, alternate names, conflicts and provenance, and can be reverted.

Create ingestion jobs with `POST /deduplication/jobs` (`mode` `incremental` or `backfill`, optional `batchSize`, `idempotencyKey`, and `filters` for country/city/coverageId/planId/executionId). Inspect with `GET /deduplication/jobs/:jobId`, `/metrics`, `/anomalies`, and control with `/pause` and `/resume`. Query the registry with `GET /businesses`, `/businesses/:businessId`, `/sources`, `/matches`, `GET /websites`, `/websites/:websiteId/businesses`, and `POST /deduplication/decisions/:decisionId/revert`. All list endpoints paginate with `limit`/`offset`. Jobs checkpoint after every batch, serialize concurrent ingestion with advisory locks and a unique verified Place ID index, skip already-ingested observations idempotently, and resume queued/running jobs after restart while leaving paused jobs paused.

Full API schemas, thresholds, matching rules and schema details are documented in [`docs/m06-deduplication.md`](docs/m06-deduplication.md); measured historical validation is in [`docs/m06-validation.md`](docs/m06-validation.md). Run `npm run test:deduplication` (with `DATABASE_URL` for PostgreSQL/service integration tests). M06 stops before website crawling or email extraction, which remain M07+.

## Website Crawling & Email Extraction — Microservice 07

The independent Fastify service on port `3007` consumes M06 websites, businesses, and business↔website links and extracts, validates, ranks, and associates public professional emails in the `email_extractor` PostgreSQL schema. It preserves M06 IDs and provenance, never modifies or deletes M06 rows, and uses no LLM or paid/external AI. Start it with `docker compose up --build -d email-extractor`; `GET /health` checks PostgreSQL.

Crawling is HTTP-first with Undici, Cheerio parsing, SSRF protection (public HTTP/HTTPS only, DNS/redirect/browser-route validation), bounded responses, manual redirects, and Playwright Chromium fallback only for JS-rendered shells. Internal contact/about/legal/location/directory pages are discovered using multilingual keywords, navigation/footer signals, and branch-name evidence. Emails are extracted from `mailto:`, JSON-LD, structured data, visible text, textual obfuscation, and rendered DOM with source URL, extraction method, original value, and timestamp preserved. Placeholder/asset/third-party noise is filtered; no addresses are guessed.

Validation covers syntax, IDN/Punycode domains, DNS/MX, implicit mail routing, null MX, duplicate detection, and temporary vs permanent DNS failures with persistent expiring cache. It never performs SMTP probing and never claims mailbox existence or deliverability. Deterministic ranking combines business association, page relevance, domain match, professional role, branch evidence, extraction method, and validation status. Shared websites use branch/path/name evidence; ambiguous emails are stored as `uncertain` and are never preferred. Independent email, website-email, and business-email registries make repeat jobs idempotent while preserving per-job observations.

Create jobs with `POST /extraction/jobs` (`mode` `incremental`/`backfill`, optional `batchSize`, `idempotencyKey`, and `filters` for country/city/businessId/websiteId/sourceSessionId/domain/includeSocial/refresh). Inspect with `GET /extraction/jobs/:jobId`, `/metrics`, `/anomalies`, and control with `/pause` and `/resume`. Query `GET /websites`, `/websites/:websiteId/emails`, `/emails`, `/emails/:emailId`, `/businesses/:businessId/emails`, `/leads`, `/anomalies`, and `/metrics`. Website/page tasks are persisted in PostgreSQL with leases, retry backoff, pause/resume/restart recovery, and bounded concurrency pools (default HTTP 20, browser 2, DNS 20) plus per-domain pacing and adaptive backoff.

Full API, configuration, ranking, security and schema details are in [`docs/m07-email-extractor.md`](docs/m07-email-extractor.md); Marrakech validation is in [`docs/m07-validation.md`](docs/m07-validation.md). Run `npm run test:email-extractor` (with `DATABASE_URL` for PostgreSQL/service integration tests). M07 association logic is unchanged by M09. EmailCopilot delivery is documented in [`docs/m09-email-copilot.md`](docs/m09-email-copilot.md).
