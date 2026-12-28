# M04.2 detail enrichment

M04 is split inside maps-worker. M04-A discovery still searches, scrolls, and persists cards immediately. It does not open business profiles and does not wait for detail navigation. A business with no website is enqueued by a database insert. If that listing later reappears with a website, phone, address, or category, the existing COALESCE update keeps the first non-empty value and a pending detail task is settled without another visit.

M04-B is a separate worker pool. It reuses the existing Chromium browser and DoH launch, keeps its own pages, and does not share discovery page interrupts. Default concurrency is 2. That is a worker bound, not a business cap.

## Queue

Migration `maps-worker/db/migrations/003_detail_enrichment.sql` is required and was not applied. It adds `detail_tasks` and `detail_task_members`. Tasks are deduplicated by reliable Place ID (`0x…:0x…` or `ChIJ…`). Without a reliable Place ID, the identity is a hash of the normalized name plus the Maps path, so different names are not merged. Membership keeps execution, search job, and plan provenance.

Statuses: `pending`, `running`, `website_found`, `website_absent`, `retry_pending`, `blocked`, `failed`. Timeout, incomplete HTML, and provider restriction are never `website_absent`. A successful open with no authority link is `website_absent`. Empty incoming values do not clear stored website, phone, address, or category.

Completed results are reused across searches. Terminal failed or blocked tasks are not reopened automatically. Startup does not enqueue historical businesses. `POST /worker/detail/enqueue` requires `planId`, `executionId`, or `searchJobId`.

Claims use `FOR UPDATE SKIP LOCKED` and a lease generation. Expired or restarted running leases return to `pending` or `retry_pending`. `MAPS_DETAIL_MAX_ATTEMPTS` bounds transient retries only. It is not a total business limit.

## Metrics

`GET /worker/status` includes a `detail` object. `GET /worker/detail/metrics` accepts `planId`, `searchJobId`, and `executionId` for later M08 coordination. Counts cover pending, running, completed, retrying, blocked, failed, recovered websites, phones, addresses, cache hits, navigation failures, average latency, active workers, and throughput.

## Downstream, not implemented here

M06 reads `maps_worker.businesses.website`. Enrichment updates that column and `raw_details.detailEnrichment`, but M06 will not see a new website until its own incremental or backfill job runs. M08 still treats an idle Maps worker as discovery completion. It does not yet wait for detail progress. M05 and M07 are unchanged. Do not treat worker idle as enrichment complete.

## Validation

Not executed:

```sh
node --test maps-worker/test/detail-enrichment.test.js maps-worker/test/unit.test.js maps-worker/test/chromium-dns.test.js
npm run test:maps-worker
npm run migrate:maps-worker
```

The running image has no bind mount. Copy changed files, then restart only when you choose to:

```sh
docker compose cp maps-worker/src/detail-extract.js maps-worker:/app/maps-worker/src/detail-extract.js
docker compose cp maps-worker/src/detail-worker.js maps-worker:/app/maps-worker/src/detail-worker.js
docker compose cp maps-worker/src/browser.js maps-worker:/app/maps-worker/src/browser.js
docker compose cp maps-worker/src/config.js maps-worker:/app/maps-worker/src/config.js
docker compose cp maps-worker/src/repository.js maps-worker:/app/maps-worker/src/repository.js
docker compose cp maps-worker/src/service.js maps-worker:/app/maps-worker/src/service.js
docker compose cp maps-worker/src/app.js maps-worker:/app/maps-worker/src/app.js
docker compose cp maps-worker/src/server.js maps-worker:/app/maps-worker/src/server.js
docker compose cp maps-worker/db/migrations/003_detail_enrichment.sql maps-worker:/app/maps-worker/db/migrations/003_detail_enrichment.sql
```

Copied files stay inert until restart. Migration runs on the next process start. Do not start a historical enqueue unless a scope is intended.
