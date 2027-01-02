# Manual production deployment

The production checkout is `/home/opc/emails-scraper`. The workflow runs tests for pull requests and pushes to `main`. It deploys only from a manual `workflow_dispatch` on `main` with `deploy=true`, after tests and preflight succeed. The current GitHub repository has no `main` branch-protection rule and no protection rules on the `production` environment; required CI checks and reviewer approval are therefore not enforced. Repository administrators must configure those protections before production deployment. No deployment occurs during this local V1 validation.

## Preconditions

- Keep the VM's `.env` mode `0600`; provide non-default PostgreSQL and RabbitMQ passwords, `GEONAMES_USERNAME`, `EMAIL_COPILOT_ENABLED=true`, the real backend URL, and `SCRAPER_API_KEY`. The workflow checks the database, broker and backend credentials without printing their values.
- Stop any E2E run separately. The workflow refuses to deploy while the E2E process is active.
- Keep the production checkout free of tracked edits and non-ignored untracked files. The workflow refuses to build from a dirty checkout; ignored `.env`, `.env.resources`, and `node_modules` remain outside that check.
- Keep both Docker volumes. The workflow verifies them before and during deployment, and never invokes `down -v`, `TRUNCATE`, queue purge or a mock workload.
- Ensure sufficient free disk space for a PostgreSQL dump and a new image build.

## Procedure

Run a manual preflight (`deploy=false`) before any deployment. The deployment workflow records the previous commit, copies `.env` into `/home/opc/backups/emails-scraper`, starts the existing PostgreSQL and RabbitMQ volumes, creates a PostgreSQL custom-format dump, verifies its archive, checks out the exact tested commit, installs locked dependencies with `npm ci`, and generates `.env.resources` from the target's detected CPU, RAM and cgroup constraints.

It applies all migrations, including `copilot-scheduler/db/migrations/003_parent_scrape_budget.sql` and `email-copilot/db/migrations/004_completion_cleanup.sql`, before building and recreating the application containers. Application restart policies remain `unless-stopped`. Docker log files rotate at 20 MB with five retained files per service. Health checks and the read-only infrastructure validation must pass. M09 uses the real configured backend; the mock backend and E2E runner are never started by deployment.

The existing backend contract is the M09 client: `GET /copilots`, `GET /copilots/:id/status`, `POST /copilots/:id/running`, `POST /copilots/:id/leads`, and `POST /copilots/:id/complete` with Bearer authentication. Verify those endpoints against a live staging backend before approval; local mock tests cannot prove the live service's behavior.

## Rollback

If application health fails before traffic resumes, keep PostgreSQL and RabbitMQ volumes and the backup intact. Stop application containers, check out the recorded `pre-deploy-*.sha` commit, rebuild and restart the previous images, then inspect health and migration compatibility. Database migrations are forward-only; do not assume old code can read a changed schema. If a database restore is necessary, obtain explicit operator approval, take a fresh snapshot first, and restore the custom-format dump during an outage. Restoring a database can discard work accepted after the backup; reconcile backend acknowledgements and RabbitMQ deliveries before resuming M09. Never restore or purge queues automatically.

The integrated E2E script is a separate operator action for an isolated test environment. It must not be pointed at the production database or real backend.
