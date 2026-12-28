#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "$0")/.."

echo "=== STARTING EXISTING SERVICES ==="

docker compose start \
    postgres rabbitmq \
    geographic-discovery search-planner \
    maps-worker coverage-engine \
    deduplication email-extractor

export TEST_RABBIT_USER="$(docker compose exec -T rabbitmq printenv RABBITMQ_DEFAULT_USER)"
export TEST_RABBIT_PASS="$(docker compose exec -T rabbitmq printenv RABBITMQ_DEFAULT_PASS)"

node <<'NODE'
const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const { Pool } = require('pg');
const fs = require('node:fs');

const {
  createMockEmailCopilot
} = require('./email-copilot/src/mock-backend');

const sleep = ms =>
  new Promise(resolve => setTimeout(resolve, ms));

const dbUrl =
  'postgres://geographic:geographic@127.0.0.1:5433/geographic_discovery';

const db = new Pool({ connectionString: dbUrl });

const logDir = `/tmp/e2e-validation-${Date.now()}`;
fs.mkdirSync(logDir, { recursive: true });

const children = [];
let mockServer;
let stopping = false;

function launch(name, file, env) {
  const fd = fs.openSync(`${logDir}/${name}.log`, 'a');

  const child = spawn(process.execPath, [file], {
    env: { ...process.env, ...env },
    stdio: ['ignore', fd, fd]
  });

  fs.closeSync(fd);
  children.push(child);

  return child;
}

async function request(url) {
  const response = await fetch(url, {
    signal: AbortSignal.timeout(5000)
  });

  if (!response.ok) {
    throw new Error(`HTTP ${response.status}: ${url}`);
  }

  return response.json();
}

async function waitFor(name, condition, timeout = 120000) {
  const deadline = Date.now() + timeout;
  let lastError;

  while (Date.now() < deadline && !stopping) {
    try {
      if (await condition()) {
        console.log(`[PASS] ${name}`);
        return;
      }
    } catch (error) {
      lastError = error;
    }

    await sleep(2000);
  }

  throw new Error(
    `${name}: ${lastError?.message || 'timeout'}`
  );
}

function parent(id, keyword, country, city, locations) {
  return {
    id,
    status: 'active',
    targetAudience: {
      searchQuery: keyword,
      country,
      city,
      locations
    },
    subscription: {
      id,
      planId: 'scale',
      limits: { emailsPerMonth: 3000 },
      usage: { emailsRemaining: 3000 }
    }
  };
}

const cases = [
  parent(101, 'Gardening', 'Netherlands', '', []),

  parent(102, 'Dentiste', 'Morocco', 'Casablanca', []),

  parent(103, 'Restaurant', 'Morocco', '', [
    { country: 'Morocco', city: 'Rabat' },
    { country: 'Morocco', city: 'Tangier' },
    { country: 'Morocco', city: 'Marrakech' }
  ]),

  parent(104, 'Plombier', '', '', [
    { country: 'France', city: '' },
    { country: 'Belgium', city: '' }
  ]),

  parent(105, 'Hotel', '', '', [
    { country: 'Turkey', city: '' },
    { country: 'Spain', city: 'Madrid' },
    { country: 'Portugal', city: 'Lisbon' }
  ])
];

const expected = {
  101: ['NL|*'],
  102: ['MA|casablanca'],
  103: ['MA|rabat', 'MA|tangier', 'MA|marrakech'],
  104: ['FR|*', 'BE|*'],
  105: ['TR|*', 'ES|madrid', 'PT|lisbon']
};

const mock = createMockEmailCopilot({
  apiKey: 'test-key',
  copilots: []
});

async function mappingRows() {
  const result = await db.query(`
    SELECT external_id, child_id, country_code,
           city, keyword, scheduling_group,
           m08_copilot_id, remote_paused
    FROM email_copilot.child_copilots
    WHERE external_id IN ('101','102','103','104','105')
    ORDER BY external_id, child_id
  `);

  return result.rows;
}

async function validateMapping(id) {
  const rows = (await mappingRows())
    .filter(row => String(row.external_id) === String(id));

  if (rows.length !== expected[id].length) {
    return false;
  }

  if (rows.some(row => !row.m08_copilot_id)) {
    return false;
  }

  const scopes = rows.map(row =>
    `${row.country_code}|${row.city
      ? row.city.trim().toLowerCase()
      : '*'}`
  ).sort();

  assert.deepEqual(scopes, [...expected[id]].sort());

  for (const row of rows) {
    const detail = await request(
      `http://127.0.0.1:3008/copilots/${
        encodeURIComponent(row.m08_copilot_id)
      }`
    );

    assert.equal(detail.country, row.country_code);
    assert.equal(detail.keyword, row.keyword);
    assert.equal(
      detail.completionConditions.schedulingGroup,
      `m09:${id}`
    );
  }

  return true;
}

async function report() {
  const rows = await mappingRows();
  const report = [];

  for (const row of rows) {
    if (!row.m08_copilot_id) continue;

    const id = encodeURIComponent(row.m08_copilot_id);

    try {
      const detail = await request(
        `http://127.0.0.1:3008/copilots/${id}`
      );

      const result = await db.query(`
        SELECT
          COUNT(*)::int AS leads,
          COUNT(DISTINCT LOWER(TRIM(email)))::int
            AS unique_emails
        FROM copilot_scheduler.copilot_lead_members
        WHERE copilot_id = $1
      `, [row.m08_copilot_id]);

      report.push({
        parent: row.external_id,
        country: row.country_code,
        city: row.city || '*',
        niche: row.keyword,
        status: detail.status,
        leads: result.rows[0].leads,
        unique: result.rows[0].unique_emails
      });
    } catch (error) {
      console.error(row.child_id, error.message);
    }
  }

  console.log('\n=== LIVE COPILOT PROGRESS ===');
  console.table(report);

  const deliveries = cases.map(item => {
    const id = String(item.id);
    const batches = mock.state.leads.filter(
      batch => batch.id === id
    );

    return {
      parent: id,
      niche: item.targetAudience.searchQuery,
      batches: batches.length,
      imported: batches.reduce(
        (sum, batch) => sum + (batch.imported || 0), 0
      ),
      duplicates: batches.reduce(
        (sum, batch) => sum + (batch.duplicates || 0), 0
      ),
      completed: mock.state.complete.some(
        event => event.id === id
      )
    };
  });

  console.log('=== ACTUAL MOCK BACKEND DELIVERIES ===');
  console.table(deliveries);

  for (const batch of mock.state.leads) {
    assert.ok(batch.leads.length <= 100);

    for (const lead of batch.leads) {
      assert.ok(lead.companyName);
      assert.ok(lead.email);
    }
  }

  fs.writeFileSync(
    `${logDir}/latest-report.json`,
    JSON.stringify({ report, deliveries }, null, 2)
  );

  return deliveries.every(row => row.completed);
}

async function cleanup() {
  stopping = true;

  for (const child of [...children].reverse()) {
    if (child.exitCode === null &&
        child.signalCode === null) {
      child.kill('SIGTERM');
    }
  }

  await sleep(3000);

  if (mockServer) {
    mockServer.closeAllConnections?.();
    mockServer.close();
  }

  await db.end();

  console.log(`Logs preserved: ${logDir}`);
}

process.on('SIGINT', () => {
  stopping = true;
});

process.on('SIGTERM', () => {
  stopping = true;
});

async function main() {
  console.log(`Logs: ${logDir}`);

  for (const port of [3001,3003,3004,3005,3006,3007]) {
    await waitFor(`Service ${port} healthy`, async () => {
      const health = await request(
        `http://127.0.0.1:${port}/health`
      );
      return health.status === 'ok';
    });
  }

  mockServer = await mock.listen(3019);

  const rabbitUser = encodeURIComponent(
    process.env.TEST_RABBIT_USER
  );

  const rabbitPass = encodeURIComponent(
    process.env.TEST_RABBIT_PASS
  );

  launch('m08', 'copilot-scheduler/src/server.js', {
    DATABASE_URL: dbUrl,
    COPILOT_SCHEDULER_HOST: '127.0.0.1',
    COPILOT_SCHEDULER_PORT: '3008',
    RABBITMQ_URL:
      `amqp://${rabbitUser}:${rabbitPass}@127.0.0.1:5673`,
    GEOGRAPHIC_DISCOVERY_URL: 'http://127.0.0.1:3001',
    SEARCH_PLANNER_URL: 'http://127.0.0.1:3003',
    MAPS_WORKER_URL: 'http://127.0.0.1:3004',
    COVERAGE_ENGINE_URL: 'http://127.0.0.1:3005',
    DEDUPLICATION_URL: 'http://127.0.0.1:3006',
    EMAIL_EXTRACTOR_URL: 'http://127.0.0.1:3007',
    COPILOT_SCHEDULER_QUANTUM_SECONDS: '600',
    COPILOT_SCHEDULER_MAPS_WORKER_SLOTS: '1',
    COPILOT_SCHEDULER_EXTRACTION_WORKER_CAPACITY: '20'
  });

  await waitFor('Latest M08 healthy', async () =>
    (await request('http://127.0.0.1:3008/health'))
      .status === 'ok'
  );

  launch('m09', 'email-copilot/src/server.js', {
    DATABASE_URL: dbUrl,
    EMAIL_COPILOT_ENABLED: 'true',
    EMAIL_COPILOT_HOST: '127.0.0.1',
    EMAIL_COPILOT_PORT: '3009',
    EMAIL_COPILOT_BASE_URL: 'http://127.0.0.1:3019',
    SCRAPER_API_KEY: 'test-key',
    COPILOT_SCHEDULER_URL: 'http://127.0.0.1:3008',
    EMAIL_EXTRACTOR_URL: 'http://127.0.0.1:3007',
    EMAIL_COPILOT_POLL_INTERVAL_MS: '5000',
    EMAIL_COPILOT_STATUS_POLL_INTERVAL_MS: '5000'
  });

  await waitFor('Latest M09 healthy', async () =>
    (await request('http://127.0.0.1:3009/health'))
      .status === 'ok'
  );

  // First validate one external Copilot.
  mock.setCopilots([cases[0]]);

  await waitFor(
    'T01 Single country',
    () => validateMapping(101)
  );

  // Introduce competing parents.
  mock.setCopilots(cases);

  await waitFor(
    'T02 Single city',
    () => validateMapping(102)
  );

  await waitFor(
    'T03 Multiple cities',
    () => validateMapping(103)
  );

  await waitFor(
    'T04 Multiple countries',
    () => validateMapping(104)
  );

  await waitFor(
    'T05 Mixed locations',
    () => validateMapping(105)
  );

  const mappings = await mappingRows();

  assert.equal(mappings.length, 10);

  console.log('[PASS] Five parents and ten children');
  console.table(mappings);

  console.log('\n=== REAL SCRAPING MONITOR ===');
  console.log('Quantum: 600 seconds');
  console.log('Press Ctrl+C to end observation.');
  console.log('No artificial lead or city limit.');

  while (!stopping) {
    if (await report()) {
      console.log('[PASS] All parents completed');
      return;
    }

    await sleep(15000);
  }

  console.log(
    '[INCOMPLETE] Observation stopped before full completion'
  );

  process.exitCode = 2;
}

(async () => {
  try {
    await main();
  } catch (error) {
    console.error('[FAIL]', error.stack);
    process.exitCode = 1;
  } finally {
    await cleanup();
  }
})();
NODE
