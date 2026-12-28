# M07 — Website Crawling & Email Extraction Service

M07 is an independent Node.js/Fastify service on port `3007` that consumes the M06 website, business, and business↔website registries in the `deduplication` schema and extracts, validates, ranks, and associates public professional contact emails into the separate `email_extractor` PostgreSQL schema. It is country-independent, uses no LLM or paid/external AI, and never modifies or deletes M06 records.

## Startup and configuration

```sh
docker compose up -d postgres
docker compose up --build -d email-extractor
curl http://localhost:3007/health
```

The service applies `email-extractor/db/migrations/001_email_extractor.sql` at startup. To run outside Docker:

```sh
export DATABASE_URL=postgres://geographic:geographic@localhost:5433/geographic_discovery
npm run migrate:email-extractor
npm run start:email-extractor
```

Environment variables (all optional except `DATABASE_URL`):

| Variable | Default | Purpose |
| --- | --- | --- |
| `EXTRACTOR_HOST` | `0.0.0.0` | HTTP bind host |
| `EXTRACTOR_PORT` | `3007` | HTTP port |
| `EXTRACTOR_WORKER_ID` | host/pid-derived | Worker identity stored on task leases |
| `EXTRACTOR_DATABASE_POOL_SIZE` | `10` | PostgreSQL pool size |
| `EXTRACTOR_DEFAULT_BATCH_SIZE` | `100` | Default persisted work batch size (1–10000) |
| `EXTRACTOR_ALGORITHM_VERSION` | `m07-v1` | Algorithm version stored in job metrics |
| `EXTRACTOR_HTTP_CONCURRENCY` | `20` | Maximum simultaneous HTTP fetches (not a total limit) |
| `EXTRACTOR_HTTP_MIN_CONCURRENCY` | `min(4, HTTP)` | Adaptive HTTP pool floor |
| `EXTRACTOR_BROWSER_CONCURRENCY` | `2` | Maximum simultaneous Chromium pages |
| `EXTRACTOR_DNS_CONCURRENCY` | `20` | Maximum simultaneous DNS validation lookups |
| `EXTRACTOR_DNS_MIN_CONCURRENCY` | `min(4, DNS)` | Adaptive DNS pool floor |
| `EXTRACTOR_ADAPTIVE_CONCURRENCY` | `true` | Enable CPU/RAM/latency/error adaptive HTTP/DNS pools |
| `EXTRACTOR_ADAPTIVE_INTERVAL_MS` | `5000` | Adaptive adjustment interval |
| `EXTRACTOR_MAX_PAGES_PER_WEBSITE` | `25` | Per-website page safeguard; termination reason recorded |
| `EXTRACTOR_MAX_DEPTH` | `3` | Maximum internal link depth |
| `EXTRACTOR_MAX_LINKS_PER_PAGE` | `500` | Link discovery safeguard per page |
| `EXTRACTOR_MAX_URL_LENGTH` | `2000` | URL length safeguard |
| `EXTRACTOR_REQUEST_TIMEOUT_MS` | `15000` | Per-request timeout |
| `EXTRACTOR_CONNECT_TIMEOUT_MS` | `10000` | Connection timeout |
| `EXTRACTOR_MAX_REDIRECTS` | `5` | Redirect chain limit |
| `EXTRACTOR_MAX_RESPONSE_BYTES` | `2097152` | Streaming response body limit (2 MiB) |
| `EXTRACTOR_MAX_HTML_CACHE_BYTES` | `524288` | HTML retained in cache per URL (512 KiB) |
| `EXTRACTOR_MAX_TEXT_EXCERPT_CHARS` | `2000` | Stored page text excerpt length |
| `EXTRACTOR_MAX_ATTEMPTS` | `3` | Page/website retry attempts for transient failures |
| `EXTRACTOR_RETRY_BASE_MS` | `1000` | Exponential retry base |
| `EXTRACTOR_MAX_RETRY_DELAY_MS` | `30000` | Retry/backoff cap |
| `EXTRACTOR_DOMAIN_CONCURRENCY` | `2` | Simultaneous requests per hostname |
| `EXTRACTOR_DOMAIN_MIN_DELAY_MS` | `150` | Minimum pacing between requests to one hostname |
| `EXTRACTOR_DOMAIN_RATE_LIMIT_BACKOFF_MS` | `5000` | Backoff after 429/restriction |
| `EXTRACTOR_CACHE_FRESHNESS_HOURS` | `24` | Crawl-cache freshness; `0` disables cache reads |
| `EXTRACTOR_DNS_CACHE_TTL_SECONDS` | `3600` | Positive DNS/MX cache TTL |
| `EXTRACTOR_DNS_NEGATIVE_TTL_SECONDS` | `300` | Permanent negative DNS cache TTL |
| `EXTRACTOR_DNS_TEMP_TTL_SECONDS` | `60` | Temporary DNS failure cache TTL |
| `EXTRACTOR_DNS_TIMEOUT_MS` | `5000` | DNS lookup timeout |
| `EXTRACTOR_DOH_ENABLED` | `true` | External DoH-first resolution |
| `EXTRACTOR_DOH_URL` | `https://cloudflare-dns.com/dns-query` | Primary DoH endpoint; bootstrapped without conventional DNS |
| `EXTRACTOR_DOH_SECONDARY_URL` | `https://dns.google/dns-query` | Secondary DoH endpoint; `off` disables it |
| `EXTRACTOR_CONVENTIONAL_DNS_FALLBACK` | `false` | Allow system DNS only after both DoH providers fail transiently |
| `EXTRACTOR_DOH_TIMEOUT_MS` | `4000` | Per-provider DoH timeout |
| `EXTRACTOR_VALIDATION_RETRY_SECONDS` | `300` | Retry interval for temporary validation failures |
| `EXTRACTOR_BROWSER_FALLBACK` | `true` | Enable Playwright fallback for JS-rendered shells |
| `EXTRACTOR_BROWSER_HEADLESS` | `true` | Headless Chromium |
| `EXTRACTOR_BROWSER_NAVIGATION_TIMEOUT_MS` | `20000` | Browser navigation timeout |
| `EXTRACTOR_BROWSER_SETTLE_MS` | `1500` | Post-load settle time |
| `EXTRACTOR_BROWSER_LOCALE` | `en-US` | Browser locale |
| `EXTRACTOR_HTTP_FALLBACK_TO_HTTP` | `true` | Retry HTTPS failures over HTTP |
| `EXTRACTOR_ALLOW_PRIVATE_NETWORK` | `false` | Test-only SSRF bypass; must remain false in production |
| `EXTRACTOR_INCLUDE_SOCIAL` | `true` | Default social-profile inclusion for jobs |
| `EXTRACTOR_USER_AGENT` | project bot UA | User-Agent header |

## Crawling pipeline

1. **Website task selection**: M06 `deduplication.websites` are filtered by `country`, `city`, `businessId`, `websiteId`, `sourceSessionId`, `domain`, and `includeSocial`. `backfill` processes all matching websites; `incremental` selects websites without a completed task in a completed job (and no terminal failed/skipped task in a completed job). A website task snapshots its linked active businesses, including business ID, canonical name, city, address, phone, and Place ID, so M06 is never mutated. Due website tasks are claimed fair and work-conserving: websites with no completed page are claimed before websites that already have progress, and visited websites rotate by oldest `updated_at`. A scheduling visit is one page when another website is eligible. That quantum is not a page, depth, website, or lead limit. If nobody else is eligible, the current website keeps the slot and continues. Domain backoff, a not-yet-due page, or a busy browser pool defers the website and releases the slot. The page queue, checkpoint, and lease generation remain the resume point.
2. **HTTP-first fetch**: URLs are normalized (tracking params removed, fragments stripped, trailing slash normalized) and fetched with Undici through an SSRF-safe dispatcher. External names are resolved DoH-first; the connection uses the validated addresses, and every redirect is re-validated. Response bodies stream under a byte limit; content type is limited to HTML/XHTML/plain text. `https` may fall back to `http` when configured and the failure is TLS/network/timeout.
3. **Page discovery**: internal same-site links are scored using path/anchor/title keywords in many languages (EN/FR/NL/TR/AR/DE/ES/IT/PT/PL/HU/SV/JA/KO/ZH/VI/ID/etc.), navigation/footer placement, depth, and branch/business-name tokens. Contact, location/branch, about, directory/team, and legal pages are prioritized. Login, account, cart, search, admin, feeds, asset, and document URLs are excluded. Discovery is persisted as page tasks with priority; it is not limited by a global page count, only configurable per-website/depth/link safeguards with termination reasons. Existing priority order is unchanged. Social hosts are a separate scope, not a new priority function: a social website is crawled only at its own profile URL and at contact, about, location, or legal pages under that profile path. Platform navigation, other profiles, posts, reels, and `wa.me` numbers other than the stored contact are not enqueued. Already queued out-of-scope pages are marked `skipped` with `outside_social_profile`; they are not deleted.
4. **Extraction**: Cheerio parses HTML entities and visible text. Emails are extracted from `mailto:` links, JSON-LD, embedded JSON/structured data, microdata/meta/data attributes, visible text, textual obfuscation (`name [at] domain [dot] tld`, `name at domain dot tld`), and rendered DOM. Every observation preserves source URL, final URL, extraction method, original value, page kind, fetch method, and discovery timestamp. Placeholder/test domains, asset filenames, malformed values, and non-public/auth content are filtered; no addresses are guessed.
5. **Playwright fallback**: Chromium is used only when HTTP returns 200 with a JS-appearance shell and insufficient rendered content/links/emails. Headless mode uses full Chromium with secure DNS, not `chrome-headless-shell`. Browser instances are reused, each page uses an isolated context with downloads disabled and service workers blocked, and all requests pass route-level SSRF checks. If the browser pool has no free slot, the page is released for a short retry and the website slot is released; the worker does not wait in the browser queue. CAPTCHA/access-restriction/rate-limit pages are detected and recorded, never bypassed; restricted browser requests are deferred/stopped. Secure DNS configuration is documented in `docs/doh-dns.md`.
6. **Validation**: syntax → domain normalization/IDN (Punycode) → DNS/MX/implicit mail routing → null-MX detection → duplicate detection. External DNS and MX lookups are DoH-first, with the same TTL cache, in-flight deduplication, and `ENOTFOUND` / `ENODATA` / `ESERVFAIL` classification. Validation statuses are `pending`, `syntax_valid`, `domain_valid`, `invalid_syntax`, `invalid_domain`, `no_mail_route`, `null_mx`, and `temporary_failure`. Temporary DNS failures are distinguished from permanent ones and cached briefly; permanent/negative results use longer cache expiry. No SMTP probing is performed; `domain_valid` never asserts mailbox existence or deliverability (`mailboxVerified=false`, `deliverabilityClaimed=false`).
7. **Ranking and association**: deterministic quality scores combine business association, page relevance, matching/registered domain, external-provider professional contacts, professional role, branch evidence, extraction method, and validation status. Shared websites are resolved per email using source page path/title/headings/excerpt, anchor text, and business-name tokens. If branch evidence is insufficient, associations are stored as `uncertain` (never preferred) instead of applying every email to every linked business. Independent registries (`emails`, `website_emails`, `business_emails`) avoid duplicates across repeat jobs while preserving per-job observations and branch-specific pages.

### Ranking summary (`m07-v1`)

| Component | Signal | Points |
| --- | --- | --- |
| Business association | confirmed / likely / uncertain / rejected | weighted, uncertain excluded from leads |
| Domain match | matching registered domain / free external provider / third-party | 20 / 10 / 0 |
| Page relevance | contact / location-branch / directory-about / legal / homepage / other | 15 / 13 / 10 / 8 / 5 / 2 |
| Role | professional_generic / professional_specific / personal / technical / no_reply | 25 / 22 / 15 / 0 / -20 |
| Extraction method | mailto / JSON-LD-structured / visible-rendered / obfuscated text | 5 / 4 / 3 / 1 |
| Validation | domain_valid / syntax_valid / temporary / others | 25 / 10 / 5 / 0 |

Professional generic prefixes include `info`, `contact`, `hello`, `office`, `sales`, `commercial`, `accueil`, `administration`, `bonjour`, `bureau`, `contacto`, `kontakt`, `iletisim`, and similar multilingual variants. No-reply and technical addresses are retained as observations/emails but are never preferred leads.

## Security and resource safeguards

- Web content is treated as untrusted data; no scripts are executed during HTTP parsing and browser pages run in isolated headless contexts.
- SSRF protection: only `http`/`https`, no URL credentials, loopback/private/link-local/reserved/multicast/unspecified address rejection (IPv4/IPv6 including IPv4-mapped IPv6), hostname rejection for `localhost` and internal names, DNS resolution validation, custom Undici dispatcher lookup re-validation (DNS rebinding protection), redirect re-validation, and browser route interception. `EXTRACTOR_ALLOW_PRIVATE_NETWORK=true` exists only for deterministic tests.
- Decompression/body size, redirect count, URL length, page count, depth, timeout, and content-type limits are enforced.
- Downloads are disabled; non-HTML documents/assets are not executed.
- No internal credentials or environment secrets are exposed through the API or stored crawl data.
- Per-domain concurrency, pacing, `Retry-After`/429 backoff, and adaptive HTTP/DNS concurrency prevent overload and respect restrictions. No restriction bypass is attempted.

## PostgreSQL schema

Migration: `email-extractor/db/migrations/001_email_extractor.sql`. No cross-schema foreign keys; M06 IDs are stored as logical UUID references.

| Table | Purpose |
| --- | --- |
| `jobs` | Extraction jobs (`mode`, filters, batch size, status queued/running/paused/completed/failed, checkpoint, metrics, idempotency key) |
| `website_tasks` | Per-job website work with business snapshot, status, attempts, lease, termination/failure reason, page/email counters, checkpoint |
| `page_tasks` | Per-job page crawl tasks (URL, parent, depth, priority, page kind, status, redirects, fetch method, cache hit, JS-rendered flag, bytes, timing, metadata) |
| `crawl_cache` | Persistent URL crawl cache (availability, status, final URL, redirects, content type, fetch method, bounded HTML, extraction snapshot, content hash, failure info, freshness/expiry) |
| `emails` | Canonical email registry keyed by normalized email with local/domain, registered domain, role, validation status/reason/DNS/MX fields, quality score, timestamps |
| `email_observations` | Per-job provenance: source URL, final URL, page kind, original value, extraction method, fetch method, context, discovery time |
| `email_validations` | Validation attempt history (status, reason, DNS/MX/route records, temporary flag, cache hit, duration, details) |
| `dns_cache` | Hostname/record-type DNS cache with expiry, status, transient flag, last success/check timestamps |
| `website_emails` | Website↔email registry with best source URL/kind/method, quality score, observation count, last job |
| `business_emails` | Business↔email associations with `confirmed`/`likely`/`uncertain`/`rejected`, association and quality scores, evidence, provenance |
| `anomalies` | Job/website/page/email anomalies (`page_restricted`, `page_response_too_large`, `page_ssrf_blocked`, `website_failed`, `browser_restricted`, `validation_error`, etc.) |
| `job_checkpoints` | Persisted per-job keyed checkpoints |

## Lifecycle, cache, and recovery

- Website and page tasks are claimed with `FOR UPDATE SKIP LOCKED` leases; pending page tasks and deferred website tasks are persisted in PostgreSQL. Website claim order prefers an initial visit (`pages_completed = 0`), then the least recently updated visited website. A fair-share yield returns the website to `pending`, clears the lease, decrements the claim attempt, and leaves the page queue in place. It is not completion.
- Pause marks the job `paused`, aborts in-flight fetches/browser navigations, releases active leases back to `pending`, and preserves all partial observations/emails. Resume schedules the job to continue from persisted tasks.
- Restart resets running tasks for active jobs and reschedules queued/running jobs. Paused jobs stay paused. Leases and retry backoff survive restarts.
- Page retries use exponential backoff with `Retry-After` support and are persisted with `next_attempt_at`; permanent failures are not retried indefinitely. Website tasks with only delayed pages are `deferred` until due.
- Fresh `available` cache entries are reused (recording `cache_hit=true` and `fetch_method='cache'`); transient failures never overwrite a fresh available cache row. Branch-specific contact pages are discovered and cached per URL, so cache does not block new branch pages.
- Page evidence is truncated on UTF-16 code-unit boundaries only after keeping a complete surrogate pair. PostgreSQL text and jsonb values drop NUL bytes and unpaired surrogates. Valid emoji and other characters stay. A `22P02` on one observation is recorded and does not fail the website task.
- Repeat jobs are idempotent for the email/website/business registries while retaining per-job observations and allowing branch-specific crawling.
- `refresh=true` bypasses fresh cache reads for the job.

## REST API

Base URL `http://localhost:3007`. UUID path parameters are validated; invalid UUIDs return `400`. List endpoints paginate with `limit` (1–1000, default 100) and `offset` (default 0). Errors use `{ "error": "CODE", "message": "..." }`.

### `GET /health`

`200`: `{ "status": "ok", "service": "email-extractor", "workerId": "...", "algorithmVersion": "m07-v1" }`. Returns `503` when PostgreSQL is unavailable.

### `POST /extraction/jobs`

Body (all fields optional; empty object starts an unfiltered incremental job):

```json
{
  "mode": "backfill",
  "idempotencyKey": "optional-client-key",
  "batchSize": 100,
  "filters": {
    "country": "MA",
    "city": "Marrakech",
    "businessId": "optional-uuid",
    "websiteId": "optional-uuid",
    "sourceSessionId": "optional-uuid",
    "domain": "optional-domain.ma",
    "includeSocial": true,
    "refresh": false
  }
}
```

- `mode`: `incremental` (default) or `backfill`.
- `batchSize`: integer `1..10000`; defaults to `EXTRACTOR_DEFAULT_BATCH_SIZE`.
- `filters`: `country` accepts name or ISO alpha-2; `city` matches M06 city/normalized city case-insensitively; `sourceSessionId` matches M06 `businesses.source_coverage_ids` JSONB array; `includeSocial` defaults to `EXTRACTOR_INCLUDE_SOCIAL`.
- `idempotencyKey` (body or `Idempotency-Key` header): same key returns the existing job with `"created": false`.

Response `202`: job object with `jobId`, `idempotencyKey`, `mode`, `filters`, `batchSize`, `status`, `checkpoint`, `metrics`, `error`, timestamps, `created`, and `websiteCount`.

### `GET /extraction/jobs`

Query: `status`, `limit`, `offset`. Response `{ "total": n, "items": [Job] }`.

### `GET /extraction/jobs/:jobId`

Returns the job object plus `liveMetrics`, `pools`, `workerId`, and `algorithmVersion`. `liveMetrics` includes website counts (`websites_total`, `websites_discovered`, `websites_completed`, `websites_failed`, `websites_deferred`, `websites_skipped`, `websites_social`), unique domains, page counts (`pages_discovered`, `pages_pending/running/completed/failed/skipped/deferred`, `cache_hits`, `http_pages`, `browser_pages`, `cache_pages`), bytes/avg page timing, raw and unique email counts, websites with emails, businesses with emails/valid emails, uncertain associations, `validationByStatus`, `anomaliesByCode`, and `terminationReasons`. `404 JOB_NOT_FOUND`.

### `GET /extraction/jobs/:jobId/metrics`

Returns the job status fields plus persisted metrics, live metrics, `registrySummary`, pools, and timestamps.

### `POST /extraction/jobs/:jobId/pause`

`200`: `{ "jobId": "uuid", "status": "paused" }`. `404 JOB_NOT_FOUND`; `409 INVALID_JOB_STATE` if not queued/running.

### `POST /extraction/jobs/:jobId/resume`

`200`: `{ "jobId": "uuid", "status": "running" }`. `404 JOB_NOT_FOUND`; `409 INVALID_JOB_STATE` if not paused/failed.

### `GET /extraction/jobs/:jobId/anomalies`

Query: `code`, `limit`, `offset`. Returns anomalies for that job.

### `GET /metrics`

Service-wide metrics: M06 website/business counts, M07 job/website/page/email/observation/validation/association/anomaly counts, pool snapshots (`http`, `browser`, `dns`, `domains`, `activeJobs`), process counters, and configured limits.

### `GET /websites`

Filters: `country`, `city`, `domain`, `websiteId`, `sourceSessionId`, `extractionStatus`, `taskStatus`, `isSocial`, plus pagination. Returns M06 website records enriched with `emailCount`, `businessCount`, and latest M07 task summary. M06 records are read-only (`extractionStatus` remains `pending`).

### `GET /websites/:websiteId/emails`

Returns `website`, linked active `businesses`, recent `tasks`, `total`, and email `items` with website-level source URL, page kind, extraction method, quality score, and per-business association status/evidence. `404 WEBSITE_NOT_FOUND`.

### `GET /emails`

Filters: `country`, `city`, `businessId`, `websiteId`, `sourceSessionId`, `validationStatus`, `jobId`, `role`, `associationStatus`, `q` (substring), plus pagination. Returns `{ "total": n, "items": [Email] }`.

### `GET /emails/:emailId`

Returns the email plus `observations` (all source URLs, extraction/fetch methods, original values, context, timestamps), `validations`, `associations` (business, status, evidence, source URL), and `websites`. `404 EMAIL_NOT_FOUND`.

### `GET /businesses/:businessId/emails`

Query: `status`, `limit`, `offset`. Returns `business`, `countsByStatus`, `preferredEmail`, `total`, and email `items` with association status/evidence, source URL, and `isPreferred`. `preferredEmail` is the top-ranked confirmed/likely `domain_valid` non-no-reply/non-technical address; uncertain associations are never preferred. `404 BUSINESS_NOT_FOUND`.

### `GET /leads`

Query: `country`, `city`, `businessId`, `websiteId`, `sourceSessionId`, `jobId`, `validationStatus` (default `domain_valid`, or `all`), `minScore`, `limit`, `offset`. Returns one item per active business with a qualified association, exposing `businessId`, `companyName`, `countryCode`, `city`, `address`, `phone`, `placeId`, `placeIdReliable`, `category`, `latitude`, `longitude`, `website`, `preferredEmail` (email, role, validation status/reason, association status/evidence, quality score, source URL, `mailboxVerified: false`, `deliverabilityClaimed: false`), `emailValidationStatus`, and `sourceUrl`. `409`-like state errors are not used; invalid filters return `400`.

### `GET /anomalies`

Filters: `jobId`, `websiteId`, `code`, plus pagination. Returns `{ "total": n, "items": [Anomaly] }`.

## Tests

Unit tests (normalization/IDN, extraction methods/false positives, multilingual discovery, ranking/association, SSRF, concurrency/adaptive/domain scheduler, DNS/MX/null-MX/temp failures/cache, fetcher redirects/limits/restrictions):

```sh
npm run test:email-extractor
```

PostgreSQL/service integration tests (skip automatically without `DATABASE_URL`; isolated synthetic M06 rows and deterministic local HTTP fixtures, including real Playwright JS fallback when Chromium is installed):

```sh
docker compose up -d postgres
DATABASE_URL=postgres://geographic:geographic@localhost:5433/geographic_discovery npm run test:email-extractor:postgres
```

Coverage includes HTML/mailto/JSON-LD/structured extraction, multilingual discovery, false positives, IDN domains, DNS/MX/temporary failures, JS-rendered pages, redirects, unavailable/restricted/rate-limited sites, shared websites/branches, ranking, association ambiguity, cache/idempotency, incremental vs backfill, concurrency, pause/resume, restart recovery, partial preservation, SSRF, response-size safeguards, and REST API filters/leads/metrics/anomalies. Fixtures are synthetic and do not use real Place IDs.

## Monitoring commands

```sh
# Service health
curl -s http://localhost:3007/health | jq

# Job progress and live metrics
JOB=$(curl -s -X POST http://localhost:3007/extraction/jobs \
  -H 'content-type: application/json' \
  -d '{"mode":"incremental"}' | jq -r .jobId)
curl -s http://localhost:3007/extraction/jobs/$JOB | jq '{status, liveMetrics, pools}'

# Service-wide counters and pool snapshots
curl -s http://localhost:3007/metrics | jq

# Pause / resume
curl -s -X POST http://localhost:3007/extraction/jobs/$JOB/pause | jq
curl -s -X POST http://localhost:3007/extraction/jobs/$JOB/resume | jq

# Leads for a city (M06 source session)
curl -s 'http://localhost:3007/leads?country=MA&city=Marrakech&limit=100' | jq

# Anomalies
curl -s "http://localhost:3007/anomalies?jobId=$JOB&limit=100" | jq

# PostgreSQL progress summary
docker exec micro-scraper-postgres-1 psql -U geographic -d geographic_discovery -c "
SELECT status, COUNT(*) FROM email_extractor.website_tasks GROUP BY status ORDER BY status;"

# Container CPU/RAM
docker stats --no-stream micro-scraper-email-extractor-1
```

See [`docs/m07-validation.md`](docs/m07-validation.md) for the Marrakech validation report.
