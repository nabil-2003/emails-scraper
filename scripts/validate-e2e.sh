#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "$0")/.."

if [[ "${1:-}" == "--config" && $# -eq 1 ]]; then
    exec node scripts/e2e3-workload.js --validate
fi
if [[ $# -gt 0 ]]; then
    echo "Usage: $0 [--config]" >&2
    exit 2
fi

if [ -f .env.resources ]; then
    set -a
    # shellcheck disable=SC1091
    source .env.resources
    set +a
fi

E2E3_RUN_ID="${E2E3_RUN_ID:-$(date -u +%Y%m%dT%H%M%SZ)-$$}"
if [[ ! "$E2E3_RUN_ID" =~ ^[A-Za-z0-9_.-]{1,80}$ ]]; then
    echo "E2E3_RUN_ID must contain 1-80 letters, digits, dots, underscores, or hyphens." >&2
    exit 2
fi
E2E3_LOG_DIR="${E2E3_LOG_DIR:-work/e2e3/$E2E3_RUN_ID}"
umask 077
mkdir -p "$E2E3_LOG_DIR"
E2E3_LOG_DIR="$(cd "$E2E3_LOG_DIR" && pwd)"
export E2E3_RUN_ID E2E3_LOG_DIR
exec > >(tee -a "$E2E3_LOG_DIR/runner.log") 2>&1

echo "=== STARTING EXISTING SERVICES FOR E2E3 ==="
echo "Run ID: $E2E3_RUN_ID"
echo "Persistent logs: $E2E3_LOG_DIR"

docker compose start \
    postgres rabbitmq \
    geographic-discovery search-planner \
    maps-worker coverage-engine \
    deduplication email-extractor

if [ -n "${EXTRACTOR_NODE_OPTIONS:-}" ]; then
    actual_node_options="$(docker compose exec -T email-extractor printenv NODE_OPTIONS)"
    if [ "$actual_node_options" != "$EXTRACTOR_NODE_OPTIONS" ]; then
        echo "M07 is not running with the generated resource profile; recreate the container with .env.resources before E2E3." >&2
        exit 1
    fi
fi

export TEST_RABBIT_USER="$(docker compose exec -T rabbitmq printenv RABBITMQ_DEFAULT_USER)"
export TEST_RABBIT_PASS="$(docker compose exec -T rabbitmq printenv RABBITMQ_DEFAULT_PASS)"
TEST_RABBIT_PORT="$(docker compose port rabbitmq 5672 | awk -F: 'NR==1 { print $NF }')"
TEST_RABBIT_MGMT_PORT="$(docker compose port rabbitmq 15672 | awk -F: 'NR==1 { print $NF }')"

TEST_PG_USER="$(docker compose exec -T postgres printenv POSTGRES_USER)"
TEST_PG_PASS="$(docker compose exec -T postgres printenv POSTGRES_PASSWORD)"
TEST_PG_DB="$(docker compose exec -T postgres printenv POSTGRES_DB)"
TEST_PG_PORT="$(docker compose port postgres 5432 | awk -F: 'NR==1 { print $NF }')"
if [ -z "$TEST_PG_USER" ] || [ -z "$TEST_PG_PASS" ] || [ -z "$TEST_PG_DB" ] ||
   [ -z "$TEST_PG_PORT" ] || [ -z "$TEST_RABBIT_USER" ] || [ -z "$TEST_RABBIT_PASS" ] ||
   [ -z "$TEST_RABBIT_PORT" ] || [ -z "$TEST_RABBIT_MGMT_PORT" ]; then
    echo "Failed to resolve PostgreSQL or RabbitMQ connection settings from Compose." >&2
    exit 1
fi
export TEST_PG_USER TEST_PG_PASS TEST_PG_DB TEST_PG_PORT
export TEST_RABBIT_PORT TEST_RABBIT_MGMT_PORT

if ! node --input-type=commonjs -e '
const { Pool } = require("pg");
const u = encodeURIComponent(process.env.TEST_PG_USER);
const p = encodeURIComponent(process.env.TEST_PG_PASS);
const d = encodeURIComponent(process.env.TEST_PG_DB);
const port = process.env.TEST_PG_PORT;
const pool = new Pool({ connectionString: `postgres://${u}:${p}@127.0.0.1:${port}/${d}` });
pool.query("SELECT 1")
  .then(() => pool.end())
  .catch(async (err) => {
    console.error(`E2E3 PostgreSQL authentication check failed (code=${err.code || "unknown"}): ${err.message}`);
    await pool.end().catch(() => {});
    process.exitCode = 1;
  });
'; then
    exit 1
fi

docker compose logs --follow --timestamps --no-color --since 1m \
    postgres rabbitmq \
    geographic-discovery search-planner maps-worker coverage-engine \
    deduplication email-extractor \
    >> "$E2E3_LOG_DIR/compose-services.log" 2>&1 &
compose_logs_pid=$!

if node scripts/e2e3-runner.js; then
    runner_status=0
else
    runner_status=$?
fi

kill "$compose_logs_pid" 2>/dev/null || true
wait "$compose_logs_pid" 2>/dev/null || true
exit "$runner_status"
