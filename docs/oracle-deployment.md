# Oracle E2E and manual production deployment

The workflow runs CI for pull requests and pushes to `main`. A successful push to `main` automatically deploys the exact tested commit to the Oracle E2E environment and starts `scripts/validate-e2e.sh` with the mock backend. The test job runs under the `oracle-e2e-test` GitHub environment and cannot start when CI fails. It stops the previous E2E process, backs up `.env` and logs, preserves the PostgreSQL and RabbitMQ volumes and the geographic cache, then resets only the seven named operational schemas and RabbitMQ queues. It checks that `.env` is unchanged after checkout and launch. The E2E run is detached; workflow success confirms startup readiness, while final validation results are in the E2E log.

Production deployment remains a separate manual `workflow_dispatch` on `main` with `deploy=true`, after tests and preflight, under the `production` GitHub environment. Configure the `ORACLE_HOST`, `ORACLE_USER`, `ORACLE_KNOWN_HOSTS`, and `ORACLE_SSH_KEY` values for the test and production environments separately. Configure required reviewers and branch protection in GitHub environment settings; an environment name in YAML does not create reviewer rules. Both deployment jobs share a concurrency group so they cannot deploy simultaneously to a shared host. Do not manually deploy production while an E2E run is active.

## Preconditions

- Keep the VM's `.env` mode `0600`; provide non-default PostgreSQL and RabbitMQ passwords, `GEONAMES_USERNAME`, `EMAIL_COPILOT_ENABLED=true`, the real backend URL, and `SCRAPER_API_KEY`. The workflow checks the database, broker and backend credentials without printing their values.
- Stop any E2E run before a manual production deployment. The production preflight refuses to deploy while the E2E process is active.
- Keep the production checkout free of tracked edits and non-ignored untracked files. The workflow refuses to build from a dirty checkout; ignored `.env`, `.env.resources`, and `node_modules` remain outside that check.
- Keep both Docker volumes. The manual production path verifies them and never invokes `down -v`, `TRUNCATE`, queue purge or a mock workload. The automatic E2E path resets only guarded test operational data.
- Ensure sufficient free disk space for a PostgreSQL dump and a new image build.

## Procedure

Run a manual preflight (`deploy=false`) before a production deployment. The manual production path records the previous commit, copies `.env` into `/home/opc/backups/emails-scraper`, starts the existing PostgreSQL and RabbitMQ volumes, creates a PostgreSQL custom-format dump, verifies its archive, checks out the exact tested commit, installs locked dependencies with `npm ci`, and generates `.env.resources` from the target's detected CPU, RAM and cgroup constraints.

It applies all migrations, including `copilot-scheduler/db/migrations/003_parent_scrape_budget.sql` and `email-copilot/db/migrations/004_completion_cleanup.sql`, before building and recreating the application containers. Application restart policies remain `unless-stopped`. Docker log files rotate at 20 MB with five retained files per service. Health checks and the read-only infrastructure validation must pass. The manual production path uses the real configured backend; its deployment does not start the mock backend or E2E runner.

The existing backend contract is the M09 client: `GET /copilots`, `GET /copilots/:id/status`, `POST /copilots/:id/running`, `POST /copilots/:id/leads`, and `POST /copilots/:id/complete` with Bearer authentication. Verify those endpoints against a live staging backend before approval; local mock tests cannot prove the live service's behavior.

## Rollback

If application health fails before traffic resumes, keep PostgreSQL and RabbitMQ volumes and the backup intact. Stop application containers, check out the recorded `pre-deploy-*.sha` commit, rebuild and restart the previous images, then inspect health and migration compatibility. Database migrations are forward-only; do not assume old code can read a changed schema. If a database restore is necessary, obtain explicit operator approval, take a fresh snapshot first, and restore the custom-format dump during an outage. Restoring a database can discard work accepted after the backup; reconcile backend acknowledgements and RabbitMQ deliveries before resuming M09. Never restore or purge queues automatically.

The E2E script uses a mock backend at `127.0.0.1:3019`. The automatic test reset must run only against the dedicated Oracle E2E environment; never point its checkout or volumes at production data.
