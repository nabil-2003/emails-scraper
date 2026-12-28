# M09 — EmailCopilot integration

M09 is an independent Fastify service on port 3009. It aggregates Abdul's external Copilots onto the existing M08 scheduler and delivers qualified leads back to EmailCopilot. It does not crawl, extract, or change M07 association rules.

External calls are disabled unless `EMAIL_COPILOT_ENABLED=true`. The API key is read from `SCRAPER_API_KEY` and is never hardcoded, logged, or returned by `/metrics`.

## Architecture

```text
EmailCopilot API
    |  GET /copilots, status, running, leads, complete
    v
M09 email_copilot schema
    |  one M08 child per normalized geographic scope
    v
M08 Copilot Scheduler :3008
    |  existing discovery quantum, M06, M07
    v
qualified lead membership
    |
    +-- optional M07 business fields (phone, address, placeId) when already stored
    v
POST /copilots/{id}/leads in batches of 1 to 100
```

M08 remains the resource owner. M09 only registers, pauses, and resumes internal copilots. A scheduling quantum is not completion.

Parent fairness is a small M08 change. Children created by M09 share `completionConditions.schedulingGroup = m09:{externalId}`. When another group is waiting, a group does not take the next saturated discovery slot ahead of that other group, and a sibling does not expire the current quantum. If no other group is waiting, the current child continues and siblings may use a free slot. Copilots without a scheduling group keep the previous one-copilot-per-group behavior.

## External contract

Base URL: `https://api.emailcopilot.io/internal/scraper`

Every request sends `Authorization: Bearer <SCRAPER_API_KEY>`.

| Method | Path | M09 use |
|---|---|---|
| GET | `/copilots` | Discover `active` and `running` copilots |
| POST | `/copilots/{id}/running` | First internal child has started processing |
| POST | `/copilots/{id}/leads` | 1–100 leads |
| GET | `/copilots/{id}/status` | Periodic remote status |
| POST | `/copilots/{id}/complete` | All children completed and deliveries accounted for |

`active` and `running` both start work. An explicit remote status of `stopped`, `paused`, `cancelled`, `canceled`, `inactive`, `disabled`, `archived`, or `completed` stops new scraping and delivery for that parent's children only. Checkpoints and collected rows are kept. Disappearance from `GET /copilots`, an unrecognized status, and a timeout are not cancellation.

Completion is not sent because a quantum expired, a queue is temporarily empty, or a delivery is still partial or retrying.

## Search scopes

`parseTargetAudience` accepts three shapes.

Country-wide: empty city and empty locations. One M08 copilot for the country.

City: `city` plus a string `locations` entry for the same city. One M08 copilot. The city is not duplicated.

Object locations, required extension:

```json
{ "searchQuery": "Gardening", "locations": [{ "country": "Netherlands", "city": "Amsterdam" }] }
```

When `locations` contains objects, those objects are the only scopes. Parent `country` and `city` are not added. This production representation is not yet confirmed by the backend.

Legacy string locations use the parent country. Mixed string and object locations, missing countries, unknown countries, and blank queries are rejected and stored as `malformed_scope` anomalies. They are not silently dropped into a guessed country.

Country names and ISO codes both go through M01 `src/country.js` `normalizeCountry`. Internal storage and M08 registration use ISO alpha-2. `Netherlands` and `NL` for the same city are one child. M09 does not keep a second country cache.

Child id: `m09:{externalId}:{ISO}:{normalizedCityOr*}`. It does not depend on array order. The parent-child row is `email_copilot.child_copilots`.

Removed locations are not deleted. That avoids resetting collected data.

## Lead delivery

Required payload fields are `companyName` and `email`. `website`, `phone`, `address`, `placeId`, and `sourceQuery` are included only when a stored M08 lead or M07 business record already has them. Missing optional fields are omitted, not invented.

Leads are read from M08 `GET /copilots/:id/leads?order=email_id` and paged by `afterEmailId`. A full scan restarts after it completes, so a UUID inserted behind the cursor is still found on the next scan. Delivery identity is the dedupe key, not the page offset.

Dedupe key is `business:{businessId}|email:{email}` when a business id exists. The same business found in two cities is delivered once. Two businesses that share an email remain distinct. Without a business id, the key is normalized company name plus email.

A batch is acknowledged only when `imported + duplicates` equals the number of submitted leads. A partial or ambiguous body is stored as `partial` and its candidates become `held_partial`. Those batches are not automatically resent. Network failures set the same batch to `retry` and keep the original payload. There is no assumption that Abdul honors an idempotency key. A lost response followed by a retry can therefore be counted as duplicates by Abdul; M09 still requires the acknowledgement arithmetic before it marks the batch done.

The 100-lead cap is only the transport batch size.

`emailsRemaining` is persisted with the rest of the subscription and is not used as a scraping or import limit. Several external copilots may share one `subscriptions` row.

## Schema

Migration: `email-copilot/db/migrations/001_email_copilot.sql`.

The service applies pending migrations on startup, same as the other services. Applying it is an owner action.

| Table | Purpose |
|---|---|
| `external_copilots` | Parent mapping, remote status, running and complete timestamps, stop flag |
| `subscriptions` | Shared subscription id, plan, period, limits, usage, raw payload |
| `child_copilots` | Scope, M08 id, scheduling group, lead scan cursor |
| `delivery_candidates` | Deduped lead payloads and status |
| `delivery_batches` | Exact request, response, attempt, acknowledgement |
| `anomalies` | Rejected scopes, remote errors, partial deliveries |
| `checkpoints` | Last tick cursor |

No M07 migration. M08 has no new table. M08 does accept country names and an optional `schedulingGroup`, and it can list leads by `email_id`.

## Internal API

| Method | Path | Purpose |
|---|---|---|
| GET | `/health` | Process and database. Does not reveal the API key |
| GET | `/metrics` | Counts and public config |
| GET | `/copilots` | Parent mappings |
| GET | `/copilots/:externalId` | Parent, children, batches |
| GET | `/copilots/:externalId/children` | Child scopes |
| GET | `/copilots/:externalId/deliveries` | Batches and candidates |
| GET | `/subscriptions` | Shared subscriptions |
| GET | `/anomalies` | Integration anomalies |
| POST | `/control/tick` | One sync tick. Does nothing external when disabled |

## Configuration

See `.env.example`. Important values:

```text
EMAIL_COPILOT_ENABLED=false
EMAIL_COPILOT_BASE_URL=https://api.emailcopilot.io/internal/scraper
SCRAPER_API_KEY=
EMAIL_COPILOT_PORT=3009
COPILOT_SCHEDULER_URL=http://copilot-scheduler:3008
EMAIL_EXTRACTOR_URL=http://email-extractor:3007
```

Enabling the service without `SCRAPER_API_KEY` fails at startup and does not call the API.

## Mock backend

The mock implements the five Abdul routes and checks the bearer token. It does not contact the network.

```sh
SCRAPER_API_KEY=test-key node email-copilot/src/mock-backend.js
```

Default listen address: `http://127.0.0.1:3019`. Point `EMAIL_COPILOT_BASE_URL` at it only for a manual local run. Do not use the mock URL in production.

## Tests

Not run in this change. Owner commands:

```sh
npm run test:email-copilot
npm run test:copilot-scheduler
```

`test:email-copilot` covers scopes, country normalization, dedupe, batching, partial and network delivery, remote stop, restartable retry state, shared subscriptions, completion, and credential redaction. It uses the in-process mock and does not call Abdul.

`copilot-scheduler/test/09-country-and-fairness.test.js` covers country names and parent scheduling fairness.

## Deployment

M09 is a new image. The owner must build it; this change does not build or restart anything.

```sh
docker compose up -d --build email-copilot
curl -fsS http://localhost:3009/health
```

M08 country normalization now loads `src/country.js`. A running M08 container does not contain that file until the owner copies it and restarts M08. Without a rebuild:

```sh
docker compose cp src/country.js copilot-scheduler:/app/src/country.js
docker compose cp copilot-scheduler/src/service.js copilot-scheduler:/app/copilot-scheduler/src/service.js
docker compose cp copilot-scheduler/src/app.js copilot-scheduler:/app/copilot-scheduler/src/app.js
docker compose cp copilot-scheduler/src/scheduler.js copilot-scheduler:/app/copilot-scheduler/src/scheduler.js
docker compose cp copilot-scheduler/src/repository.js copilot-scheduler:/app/copilot-scheduler/src/repository.js
```

Restart of `copilot-scheduler` is required for those files to load. Do not restart it as part of implementation. M08 has no new migration.

Leave `EMAIL_COPILOT_ENABLED=false` until the owner intentionally enables delivery. Enabling it will poll Abdul and can send leads.

## Uncertainties

- The object-array `locations` shape is required here but not confirmed as Abdul's production JSON. String locations remain supported.
- Remote stop vocabulary is inferred. Unknown statuses are recorded and do not cancel.
- Abdul's lead endpoint is not documented as idempotent. M09 retries the same payload after a network failure and may therefore create remote duplicates if the first request succeeded but the response was lost.
- `emailsRemaining` is stored only. It is not treated as a lead or search cap.
- M08 lead rows do not store phone, address, or place id. Those fields appear only when M07 `GET /businesses/:id/emails` already has them.
- A location removed from a later audience is retained so existing children and leads are not deleted.
- Partial delivery batches wait for explicit reconciliation. There is no automatic resend.
