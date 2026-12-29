# Oracle VM deployment

The existing deployment lives at `/home/opc/emails-scraper`. GitHub Actions uses
the repository variables `ORACLE_HOST`, `ORACLE_USER`, and `ORACLE_KNOWN_HOSTS`,
plus the encrypted Actions secret `ORACLE_SSH_KEY`. The VM's `.env` stays on the
VM and is never copied into GitHub or replaced by the workflow.

Pull requests and pushes to `main` run `npm ci` and `npm test` on a GitHub runner.
They do not deploy. A manual run on `main` always runs the SSH preflight. Select
the `deploy` input only when the production update is intended.

The preflight requires a clean tracked working tree, the expected Git remote,
the existing private `.env`, valid Compose configuration, both persistent data
volumes, and at least 5 GiB free disk space. PostgreSQL and RabbitMQ may be
stopped at this point. Deployment repeats these checks, fetches the exact
`main` commit that passed CI, and fast-forwards the existing checkout. It starts
PostgreSQL and RabbitMQ on their preserved volumes, then writes and verifies a
PostgreSQL backup under
`/home/opc/backups/emails-scraper` before building and recreating application
containers. It never removes persistent volumes. All application `/health`
endpoints and the read-only infrastructure validation must pass before the job
succeeds. Application startup may apply the repository's existing database
migrations.

The VM's earlier uncommitted edit to `scripts/validate-e2e.sh` must be preserved
before cleaning and synchronizing the checkout. The workflow will not discard it.

After the workflow is available on `main`, run preflight with:

```bash
gh workflow run oracle-deploy.yml -R nabil-2003/emails-scraper --ref main -f deploy=false
```

For a planned deployment, use `-f deploy=true`. The workflow never transfers
local `.env` files or the SSH key to the VM; the key is used only by the runner
for the SSH connection.
