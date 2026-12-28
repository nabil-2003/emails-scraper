# M07 continuous workers and progressive validation

Read this handoff before broad source inspection. Tests were added but NOT executed. No live services or database were touched.

## Fair website scheduling and social profile scope

Root cause: `processWebsiteTask` held one of the 20 website slots until that website's page frontier drained. Large sites, including social hosts crawled as if the whole registered domain were the business site, kept those slots for more than 30 minutes. Instagram, Facebook, and `wa.me` then shared a hostname concurrency of 2, so HTTP stayed around 6–10 of 20 while 1,062 website tasks remained pending. Page priority already existed and was not rewritten.

Changes, M07 only:

- `email-extractor/src/website-workers.js` — claim order helper. Unprocessed websites first, then oldest visited website. Not a page cap.
- `email-extractor/src/repository.js` — claim SQL uses that order. Eligible-website count, open-page list, and skip of pending/deferred pages. Page release can store a retry time and metadata without a new column.
- `email-extractor/src/social-scope.js` — profile path plus contact/about/location/legal descendants. Exact contact targets (`wa.me`, WhatsApp, Telegram, `youtu.be`, and post/watch URLs) do not grow a tree. Not a numeric limit.
- `email-extractor/src/service.js` — one-page fair yield when another website is eligible; otherwise the current website continues. Domain, due-time, and browser-pool waits release the website slot. Out-of-scope social pages already queued are skipped, not deleted. Discovered links use the same scope. DoH, SSRF, leases, cache, deduplication, and email qualification are unchanged.
- `email-extractor/test/fair-scheduling.test.js` — fairness, large-site resume, social scope, restart recovery SQL, and continuous slot refill.
- `docs/m07-email-extractor.md`, `PROJECT_MAP.md`, and this file.

No migration. Existing `pages_completed`, `updated_at`, `checkpoint`, page queues, and lease generations are sufficient. Active-job recovery still resets only `running` leases to `pending` and does not delete checkpoints or page tasks. A yielded task is already `pending`, so recovery leaves its queue intact.

Manual validation commands (not run):

```sh
node --test email-extractor/test/fair-scheduling.test.js
node --test email-extractor/test/continuous-workers.test.js email-extractor/test/capacity-recovery.test.js
npm run test:email-extractor
DATABASE_URL=postgres://geographic:***@localhost:5433/geographic_discovery npm run test:email-extractor:postgres
```

No dependency installation, image build, migration, container restart, commit, or push is required for the code change. An owner-controlled process reload is required before the running extractor uses the new JavaScript. Do not restart it from this change. M04, M08, and M09 were not modified.

## Earlier continuous workers

Changes: `email-extractor/src/service.js`, `email-extractor/src/repository.js`, new `email-extractor/src/website-workers.js`, new `email-extractor/test/continuous-workers.test.js`, and this document.

Website claims fill free slots continuously. Individual completion replenishes capacity without a batch barrier. When spare slots exist, a bounded poll also checks for deferred tasks becoming eligible while another website is slow. Existing task leases, page checkpoints, pause signals, retry scheduling and domain/HTTP/browser pools are unchanged. All in-flight tasks drain before the job loop exits.

A concurrent validation loop reads bounded groups of persisted pending/due candidates, using the existing DNS validator/pool. Each saved validation immediately recomputes the same quality rules for that email. No transient in-memory validation queue is authoritative. Finalization drains remaining due candidates, recomputes all job quality and only then marks completion. Temporary DNS failures retain their existing explicit status and scheduled retry policy; future retries are not described as successful validations.

Live and persisted metrics include active/available website slots, configured website capacity, pending/deferred tasks, active validations, due validation backlog, deferred DNS retries, pool snapshots and website throughput. Active worker counts are process-local; database running-task counts remain available independently.

Manual validation commands (not run):

```sh
node --test email-extractor/test/continuous-workers.test.js
npm run test:email-extractor
DATABASE_URL=... npm run test:email-extractor:postgres
```

No migration or dependency installation is required. Deploy the entire M07 src directory, including the new helper; an owner-controlled process reload is required to activate JavaScript changes. No M08 changes are required: its existing progressive lead synchronization consumes qualified results.
