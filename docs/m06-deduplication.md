# M06 — Business Identity & Deduplication Service

M06 is an independent Node.js/Fastify service on port `3006` that consumes persisted M04 Google Maps observations (joined to M03 plans/jobs and M05 coverage sessions) and builds a canonical business registry and a separate website registry in the `deduplication` PostgreSQL schema. It never modifies or deletes M04/M05 source rows. All original values and provenance are retained alongside normalized values.

## Startup and configuration

```sh
docker compose up -d postgres
docker compose up --build -d deduplication
curl http://localhost:3006/health
```

The service applies `deduplication/db/migrations/001_deduplication.sql` at startup. The migration creates the `pg_trgm` extension for indexed fuzzy name candidate generation and all M06 tables. To run outside Docker:

```sh
export DATABASE_URL=postgres://geographic:geographic@localhost:5433/geographic_discovery
npm run migrate:deduplication
DEDUP_PORT=3006 npm run start:deduplication
```

Environment variables (all optional except `DATABASE_URL`):

| Variable | Default | Purpose |
| --- | --- | --- |
| `DEDUP_HOST` | `0.0.0.0` | HTTP bind host |
| `DEDUP_PORT` | `3006` | HTTP port |
| `DEDUP_DATABASE_POOL_SIZE` | `10` | PostgreSQL pool size |
| `DEDUP_DEFAULT_BATCH_SIZE` | `500` | Default rows per job batch (1–10000 per request) |
| `DEDUP_ALGORITHM_VERSION` | `m06-v1` | Version stored on candidates and merge decisions |
| `DEDUP_ADDRESS_COMPATIBLE_MIN_SIMILARITY` | `0.8` | Minimum address token Jaccard similarity |
| `DEDUP_FUZZY_PHONE_NAME_MIN_SIMILARITY` | `0.9` | Name similarity required for phone-based fuzzy rule |
| `DEDUP_FUZZY_PHONE_MAX_DISTANCE_METERS` | `50` | Proximity required for phone-based fuzzy rule |
| `DEDUP_FUZZY_WEBSITE_NAME_MIN_SIMILARITY` | `0.95` | Name similarity required for website-based fuzzy rule |
| `DEDUP_FUZZY_WEBSITE_MAX_DISTANCE_METERS` | `30` | Proximity required for website-based fuzzy rule |
| `DEDUP_AMBIGUOUS_NAME_MIN_SIMILARITY` | `0.82` | Similar-name threshold for ambiguous candidates |
| `DEDUP_AMBIGUOUS_PROXIMITY_METERS` | `150` | Nearby threshold for ambiguous candidates |
| `DEDUP_COORDINATE_CONFLICT_METERS` | `250` | Reliable-coordinate distance treated as conflict |
| `DEDUP_AUTO_MERGE_MIN_SCORE` | `0.75` | Minimum score for fuzzy automatic merges |
| `DEDUP_MAX_CANDIDATES_PER_OBSERVATION` | `100` | Per-row candidate generation limit (not a total ingestion cap) |
| `DEDUP_PROXIMITY_CANDIDATE_METERS` | `200` | Bounding-box radius for candidate lookup |

There is no total row cap. Jobs process source rows in configurable batches and persist a full-precision cursor `(created_at, business_id)` after every batch and on pause.

## Normalization

All normalization is deterministic and country-independent (no LLM or paid/external AI service).

- **Place ID**: trimmed/lowercased; a Google Maps Place ID is considered reliable only if it matches `0x<hex>:0x<hex>` or `ChIJ...`. Unreliable/missing values are retained but never used as exact-match evidence.
- **Business name**: NFKC display cleanup, diacritic folding, Turkish/Arabic character folding (`İ/ı/ş/ğ/ç/ö/ü`, Arabic alef/teh-marbuta/yeh variants), Arabic-Indic digits handled for phones, and common legal suffixes (`B.V.`, `S.A.R.L.`, `LLC`, Arabic `ش.م.م` / `ذ.م.م`) removed for matching. The raw name and normalized name are both stored.
- **Phone**: parsed with `libphonenumber-js` using the observation's country code as default region; international `+` numbers are parsed independently of country. Stored as E.164. Invalid phones are preserved raw and reported as `INVALID_PHONE` anomalies.
- **Website**: parsed with the WHATWG URL parser and `tldts` Public Suffix List. Scheme normalized to `https`, host lowercased, `www.` removed, trailing slash removed, duplicate slashes collapsed, fragment removed, and tracking parameters removed (`utm_*`, `gclid`, `fbclid`, `igshid`, `mibextid`, `hvrq`, `msclkid`, etc.). Meaningful paths and query parameters are preserved and sorted. Different paths on the same domain remain different normalized URLs. Social hosts (Facebook, Instagram, TikTok, LinkedIn, YouTube, etc.) are flagged. Invalid websites are reported as `INVALID_WEBSITE`.
- **Address**: display cleanup plus abbreviation normalization (`street`→`st`, `road`→`rd`, `avenue`→`ave`, `boulevard`→`blvd`). Missing address is never treated as equality. House-number mismatch is a conflict; containment or high token Jaccard (`>= 0.8`) is compatible.
- **Coordinates**: marked `missing` when absent, `unreliable` for null island `(0,0)`, out-of-range values, or values outside the M05 coverage city boundary when available, otherwise `reliable`. Only two `reliable` coordinates may contribute proximity evidence or a location conflict. Unreliable coordinates are preserved and reported as `UNRELIABLE_COORDINATES`.

## Matching rules and decisions (`m06-v1`)

Deterministic matching runs first; conservative fuzzy rules run second. Candidate pairs are evaluated into one of three outcomes; `automatic_merge`, `ambiguous`, and notable `distinct` decisions are persisted in `match_candidates` with `score`, `evidence`, `reason`, and `algorithm_version`.

### Automatic merge (`automatic_merge`)

1. **R1 — Same reliable Place ID**: score `1`, reason `same_reliable_place_id`.
2. **R2 — Same normalized phone + compatible address**: requires both phones present and equal, both addresses present and compatible, same country/city compatibility, no reliable coordinate conflict, no address conflict, and no conflicting present websites. Reason `same_normalized_phone_and_compatible_address`.
3. **R3 — Same normalized website URL + compatible address**: requires both normalized URLs equal, addresses compatible, no reliable coordinate/address conflict, no conflicting phones. Reason `same_normalized_website_and_compatible_address`.
4. **F1 — Fuzzy phone rule**: same phone + name similarity `>= 0.9` + reliable distance `<= 50 m` + no hard conflict (phone/address/location/city/website/Place ID). Score must be `>= 0.75`.
5. **F2 — Fuzzy website rule**: same normalized website URL + name similarity `>= 0.95` + reliable distance `<= 30 m` + no hard conflict. Score must be `>= 0.75`.

**Different reliable Place IDs are always a conflict**: the pair is never automatically merged even if phone, website, name or address are shared. It is retained as an `ambiguous` candidate (`conflicting_place_id`) for review. This keeps branches/franchises and distinct Google Maps establishments separate.

### Ambiguous (`ambiguous`)

Two separate canonical businesses are kept and a candidate relationship is stored when there is a notable shared/supporting signal (shared phone, shared website/domain, similar name nearby or similar name with same city + compatible address) but automatic evidence is insufficient or conflicting. Conflict reasons are recorded in `reason` (`conflicting_phone`, `conflicting_website`, `conflicting_address`, `conflicting_location`, `conflicting_city_or_country`, `conflicting_place_id`).

### Distinct (`distinct`)

Insufficient evidence or conflicting evidence with no notable match signal. Pairs with conflicts are retained as `distinct` candidates in `match_candidates` when they have a notable signal (shared phone/website/address or explicit conflicting evidence); name-only or proximity-only pairs are not merged and non-notable pairs are not persisted.

### Explicitly unsafe patterns

- Never auto-merge on name alone, website domain alone, proximity alone, or shared phone alone.
- Missing fields are not equality (null phone/website/address/coordinate never matches another null).
- Unreliable coordinates never generate distance, proximity, or location-conflict evidence.
- Conflicting reliable identifiers, addresses, or locations block automatic merges.
- **Transitive merge guard**: before merging two clusters, every member of the target cluster is compared against every member of the source cluster. If any cross-member conflict exists (phone, address, location, website), the merge is refused (`transitive_conflict:*`) and the pair is downgraded to an ambiguous candidate. This prevents unsafe `A~B`, `B~C`, `A conflicts C` chains.
- Precision is prioritized over recall; ambiguous candidates are never auto-merged.

### Score

`score` is a bounded `0..1` combination of shared phone (`0.5`), exact website URL (`0.45`) or shared non-social host (`0.25`), name similarity (`0.3 * sim`), proximity (`0.2 * closeness`), compatible address (`0.3`), minus penalties for conflicting phone/website/address/location. Strong rules R1–R3 and fuzzy rules F1–F2 have explicit score floors and reasons recorded in `evidence.rule`.

## PostgreSQL schema

Migration: `deduplication/db/migrations/001_deduplication.sql`.

| Table | Purpose |
| --- | --- |
| `jobs` | Ingestion jobs (`mode` incremental/backfill, filters, batch size, status queued/running/paused/completed/failed, checkpoint, metrics, error, idempotency key) |
| `job_checkpoints` | Persisted per-job cursor checkpoints |
| `source_observations` | One row per M04 source business observation, unique `(source_system, source_business_id)`; raw and normalized fields, source execution/search job/plan/coverage IDs, canonical `business_id` link, raw payload/details |
| `businesses` | Canonical registry (stable UUID, status active/merged, `merged_into`, canonical name, place ID + reliability, country/city, address, coordinates + reliability, primary phone/website, category, first/last observed timestamps, observation count, source execution/plan/coverage ID arrays, search keywords, alternate names, conflicts) |
| `business_identifiers` | Normalized identifier index (`place_id`, `phone`, `website_url`, `website_host`, `website_domain`, `address`, `name`) with original value, reliability, source observation. Unique verified `place_id` index prevents duplicate canonical identities |
| `websites` | Separate website registry keyed by unique normalized URL; hostname, PSL registered domain, path/query, social flag, `extraction_status` (`pending`/`claimed`/`extracted`/`failed`) prepared for M07, observation counts/timestamps |
| `business_websites` | Many-to-many business↔website association with raw URL, normalized URL, primary flag, first observation |
| `match_candidates` | Pairwise candidate decisions (outcome, score, evidence, reason, algorithm version, job, decision link), unique per pair/version |
| `merge_decisions` | Auditable merge/revert history with target/merged business IDs, score, evidence including before-snapshots, reason, algorithm version, status/revert linkage |
| `anomalies` | Per-job/source anomalies (`INVALID_PHONE`, `INVALID_WEBSITE`, `UNRELIABLE_COORDINATES`, `MISSING_BUSINESS_NAME`, `MISSING_COUNTRY`, `INGESTION_ERROR`) |

Indexes include country/city/status, GIN trigram on normalized name, country+coordinates, phone, website URL/host/domain, identifiers lookup, source observation execution/plan/coverage, candidate pairs, decisions, anomalies, and website domain/host.

### Ingestion, idempotency, concurrency, recovery

- `incremental` jobs select M04 rows with no observation, rows whose stored `raw_payload.eligibilitySnapshot` differs from the current Maps website, phone, address, category, or `raw_details`, and rows whose active root is missing the current execution, plan, or coverage id. The snapshot is the exact source row, not a second Unicode normalization. A `created_at` checkpoint does not hide a stale older row. After a successful process, including a canonical no-op, the snapshot is written in the same transaction, so the row is not selected again until the source or provenance changes. Snapshot-only updates do not increment observation or website counters.
- `backfill` jobs scan all matching rows in `(created_at, business_id)` order and resume from that cursor. An already imported row is refreshed only when source fields or provenance actually differ. The observation ID and canonical business ID stay. Missing canonical fields are filled. Conflicts are recorded without overwriting a stored value. A missing website association is created. A shared website does not by itself merge businesses. The canonical name is not stored again as an alternate. An unchanged replay does not write the business, observation, identifier, or website rows and does not bump `updated_at`.
- Row processing is transactional. PostgreSQL transaction-scoped advisory locks keyed on reliable Place ID, normalized phone, normalized website URL, and normalized name+country+city serialize concurrent writers with overlapping identifiers. The observation row is locked first. The active canonical root is then locked with `FOR UPDATE`, following `merged_into`. Provenance is appended on that locked root before the source snapshot is stored. A missing or inactive root still stores the source snapshot, so the row is not selected again until the source changes; it is not counted as enrichment. A partial unique index on verified Place IDs still enforces at most one canonical owner.
- Pause is checked between rows; checkpoint and metrics are persisted on pause and after every batch. On restart, a queued or running backfill resumes from the persisted `(created_at, business_id)` cursor. An incremental job does not use that cursor as an exclusion, so a website filled after the first import remains eligible. Paused jobs stay paused until explicitly resumed.
- Repeated ingestion does not alter already-completed decisions.
- Merges are reversible via `POST /deduplication/decisions/:decisionId/revert`; the target and merged businesses are restored from before-snapshots, a `revert` decision is appended, and observations remain untouched. Reverts are refused if later active merges involve either business.

## REST API

Base URL `http://localhost:3006`. UUID path parameters are validated; invalid UUIDs return HTTP `400`. List endpoints support `limit` (1–1000, default 100) and `offset` (default 0). Error responses use `{ "error": "CODE", "message": "..." }`.

### `GET /health`

Response `200`: `{ "status": "ok", "service": "deduplication" }`. Returns `503` when PostgreSQL is unavailable.

### `POST /deduplication/jobs`

Request body (all fields optional; empty object starts an unfiltered incremental job):

```json
{
  "mode": "incremental",
  "idempotencyKey": "optional-client-key",
  "batchSize": 500,
  "filters": {
    "country": "NL",
    "city": "Amsterdam",
    "coverageId": "9534c71a-bd86-40b9-95ff-a9bf4ccee334",
    "planId": "f3f7c63d-2836-5532-b36b-3519c5cc23a3",
    "executionId": "optional-uuid"
  }
}
```

- `mode`: `incremental` (default) or `backfill`.
- `batchSize`: integer `1..10000`; defaults to `DEDUP_DEFAULT_BATCH_SIZE`.
- `filters`: `country` accepts name or ISO alpha-2; `city` matches coverage/plan/job city case-insensitively; `coverageId`, `planId`, `executionId` are UUIDs.
- `idempotencyKey`: if a job with the same key exists, that job is returned with `"created": false`.

Response `202` (job object):

```json
{
  "jobId": "uuid",
  "idempotencyKey": null,
  "mode": "backfill",
  "filters": { "planId": "uuid" },
  "batchSize": 500,
  "status": "queued",
  "checkpoint": {},
  "metrics": {},
  "error": null,
  "createdAt": "timestamp",
  "startedAt": null,
  "updatedAt": "timestamp",
  "finishedAt": null,
  "created": true
}
```

### `GET /deduplication/jobs/:jobId`

Response `200`: the job object above (without `created`). `404 JOB_NOT_FOUND` when absent.

### `POST /deduplication/jobs/:jobId/pause`

Response `200`: `{ "jobId": "uuid", "status": "paused" }`. `404 JOB_NOT_FOUND`; `409 INVALID_JOB_STATE` if the job is not `queued`/`running`.

### `POST /deduplication/jobs/:jobId/resume`

Response `200`: `{ "jobId": "uuid", "status": "running" }`. `404 JOB_NOT_FOUND`; `409 INVALID_JOB_STATE` if the job is not `paused`/`failed`.

### `GET /deduplication/jobs/:jobId/metrics`

Response `200`:

```json
{
  "jobId": "uuid",
  "status": "completed",
  "mode": "backfill",
  "filters": {},
  "batchSize": 500,
  "checkpoint": { "createdAt": "timestamp", "businessId": "uuid" },
  "metrics": {
    "processed": 100,
    "skipped": 0,
    "errors": 0,
    "batches": 1,
    "outcomes": {
      "created": 10,
      "exact_place_id_match": 90,
      "cross_identifier_merge": 0,
      "ambiguous_match": 0
    },
    "merges": 0,
    "ambiguousCandidates": 0,
    "distinctDecisions": 0,
    "websiteLinksCreated": 5,
    "anomaliesByCode": {},
    "durationMs": 1234,
    "registrySummary": {
      "observations": 100,
      "unique_place_ids": 100,
      "canonical_businesses": 10,
      "merged_businesses": 0,
      "unique_website_urls": 5,
      "unique_website_domains": 5,
      "website_business_links": 5,
      "ambiguous_candidates": 0,
      "active_merges": 0,
      "anomalies": 0
    }
  },
  "registrySummary": {},
  "startedAt": "timestamp",
  "finishedAt": "timestamp",
  "updatedAt": "timestamp"
}
```

`registrySummary` is a live snapshot of the whole registry.

### `GET /deduplication/jobs/:jobId/anomalies`

Query: `limit`, `offset`, optional `code`. Response `200`: `{ "total": 1, "items": [{ "anomalyId": 1, "jobId": "uuid", "observationId": "uuid", "businessId": "uuid", "code": "UNRELIABLE_COORDINATES", "details": {}, "createdAt": "timestamp" }] }`.

### `GET /businesses`

Filters: `country` (name or alpha-2), `city`, `coverageId`, `planId`, `q` (name substring/trigram), plus pagination. Only active canonical businesses are listed; merged members are reachable through their root. Response `200`: `{ "total": 2, "items": [Business] }`.

Business object fields: `businessId`, `status`, `mergedInto`, `canonicalName`, `normalizedName`, `placeId`, `placeIdReliable`, `countryCode`, `city`, `normalizedCity`, `address`, `normalizedAddress`, `latitude`, `longitude`, `coordinateReliability`, `phonePrimary`, `websiteUrlPrimary`, `websiteHostPrimary`, `websiteDomainPrimary`, `category`, `firstObservedAt`, `lastObservedAt`, `observationCount`, `sourceExecutionIds`, `sourcePlanIds`, `sourceCoverageIds`, `searchKeywords`, `alternateNames`, `conflicts`, `createdAt`, `updatedAt`.

### `GET /businesses/:businessId`

Resolves a business ID to its active root and returns the business object plus: `requestedBusinessId`, `members` (cluster members), `identifiers` grouped by type with normalized/original values, reliability and source observation, `websites` (business-to-website links), and `mergeHistory` (merge/revert decisions). `404 BUSINESS_NOT_FOUND`.

### `GET /businesses/:businessId/sources`

Query: `limit`, `offset`. Response `200`: `{ "businessId": "root-uuid", "total": 3, "items": [Observation] }`. Each observation includes `observationId`, `sourceSystem`, `sourceBusinessId`, `executionId`, `searchJobId`, `planId`, `coverageId`, `listingId`, `businessId`, `raw` (`placeId`, `companyName`, `phone`, `website`, `address`, `latitude`, `longitude`, `category`, `searchQuery`, `extractedAt`, `rawDetails`), `normalized` (all normalized fields and reliability), `ingestedAt`, `ingestedJobId`.

### `GET /businesses/:businessId/matches`

Query: `limit`, `offset`. Response `200`: `{ "businessId": "root-uuid", "total": n, "items": [Candidate], "mergeHistory": [Decision] }`.

Candidate fields: `candidateId`, `jobId`, `businessAId`, `businessBId`, `outcome` (`automatic_merge`/`ambiguous`/`distinct`), `score`, `evidence`, `reason`, `algorithmVersion`, `decisionId`, `createdAt`.

Decision fields: `decisionId`, `jobId`, `action` (`merge`/`revert`), `status` (`active`/`reverted`/`completed`), `targetBusinessId`, `mergedBusinessId`, `score`, `reason`, `algorithmVersion`, `evidence` (rule, name similarity, distance, match flags, address status, conflicts/transitive conflict), `createdAt`, `revertedAt`, `revertedByDecisionId`.

### `POST /deduplication/decisions/:decisionId/revert`

Reverses an active merge decision. Response `200`: `{ "reverted": true, "decisionId": "uuid", "revertDecisionId": "uuid", "targetBusinessId": "uuid", "restoredBusinessId": "uuid" }`. `404 DECISION_NOT_FOUND`; `409 DECISION_NOT_REVERTIBLE` / `DECISION_NOT_REVERTIBLE_STATE` / `DECISION_HAS_LATER_MERGES` / `DECISION_SNAPSHOT_MISSING`.

### `GET /websites`

Query: `domain` (matches hostname or PSL registered domain), `limit`, `offset`. Response `200`: `{ "total": n, "items": [Website] }`. Website fields: `websiteId`, `normalizedUrl`, `hostname`, `registeredDomain`, `scheme`, `path`, `query`, `isSocial`, `extractionStatus`, `firstObservedAt`, `lastObservedAt`, `observationCount`, `businessCount`, `createdAt`, `updatedAt`.

### `GET /websites/:websiteId/businesses`

Response `200`: `{ "website": Website, "total": n, "items": [Business] }`. One website (including a corporate/branch URL) can map to multiple distinct canonical businesses. `404 WEBSITE_NOT_FOUND`.

## Website registry boundary

M06 records and deduplicates website URLs, associates them with businesses, and exposes `extraction_status = 'pending'` for a future M07. It performs no crawling, page fetching, email extraction, or website-content interpretation. Branch-specific paths remain distinct normalized URLs, while a shared corporate URL can link to several distinct businesses.

## Tests

Unit tests (normalization, multilingual names, phone/URL handling, matching rules, conflicts, thresholds, transitive conflict):

```sh
npm run test:deduplication
```

PostgreSQL/service integration tests (skip automatically without `DATABASE_URL`; use isolated synthetic plans and clean up after themselves):

```sh
docker compose up -d postgres
DATABASE_URL=postgres://geographic:geographic@localhost:5433/geographic_discovery npm run test:deduplication
```

Coverage includes exact Place ID duplicates, international phone normalization, URL normalization/tracking parameters, Unicode/Arabic/Turkish names, duplicates with different Place IDs, same-name different-address businesses, branches sharing a corporate website, shared phone numbers, missing fields, unreliable coordinates, conflicting evidence, transitive merge guard, website deduplication/relations, concurrent ingestion, idempotency, pause/resume/restart recovery, reversible merges, provenance preservation, and REST API behavior.

## Historical validation

See `docs/m06-validation.md` for measured backfill results over the persisted M04 observations (Marrakech, Amsterdam, Istanbul and other stored plans) without resuming paused M05 sessions or launching new Google Maps searches.
