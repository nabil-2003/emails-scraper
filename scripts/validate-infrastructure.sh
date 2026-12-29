#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "$0")/.."

test -f .env
docker compose config --quiet
docker volume inspect emails-scraper_geographic-postgres emails-scraper_rabbitmq-data >/dev/null

services=(postgres rabbitmq geographic-discovery search-planner maps-worker coverage-engine deduplication email-extractor copilot-scheduler email-copilot)
for service in "${services[@]}"; do
  test -n "$(docker compose ps --status running -q "$service")" || {
    echo "Service is not running: $service" >&2
    exit 1
  }
done

docker compose exec -T postgres pg_isready -U geographic -d geographic_discovery >/dev/null
test "$(docker compose exec -T postgres psql -U geographic -d geographic_discovery -Atqc 'SELECT 1')" = 1
docker compose exec -T rabbitmq rabbitmq-diagnostics -q ping >/dev/null
docker compose exec -T rabbitmq rabbitmq-diagnostics -q check_running >/dev/null

for port in 3001 3003 3004 3005 3006 3007 3008 3009; do
  curl --fail --silent --show-error --max-time 10 "http://127.0.0.1:$port/health" >/dev/null
done

echo 'E2E infrastructure validation passed: volumes, containers, PostgreSQL, RabbitMQ, and all service health endpoints.'
