# M07 continuous workers and progressive validation

Read this handoff before broad source inspection. Tests were added but NOT executed. No live services or database were touched.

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
