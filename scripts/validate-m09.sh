#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "$0")/.."

echo "========================================"
echo " M08 / M09 - INTEGRATION VALIDATION"
echo "========================================"

START=$(date +%s)

if [ "${M09_SKIP_AUTOMATED_TESTS:-0}" != 1 ]; then
  echo "=== M08 AUTOMATED TESTS ==="
  npm run test:copilot-scheduler

  echo "=== M09 AUTOMATED TESTS ==="
  npm run test:email-copilot
fi

node <<'NODE'
const { spawn } = require('node:child_process');
const { randomUUID } = require('node:crypto');
const { createServer } = require('node:net');
const { Pool } = require('pg');
const fs = require('node:fs');
const assert = require('node:assert/strict');

const {
  createMockEmailCopilot
} = require('./email-copilot/src/mock-backend');

const runId = `${Date.now()}_${process.pid}`;
const dbName = `m09_validation_${runId}`;
const logDir = `/tmp/${dbName}`;
if (!process.env.TEST_DATABASE_URL) process.env.PGPASSWORD ||= 'geographic';
const baseUrl = new URL(process.env.TEST_DATABASE_URL || 'postgres://geographic@127.0.0.1:5433/postgres');
const adminUrl = new URL(baseUrl);
adminUrl.pathname = '/postgres';
const databaseUrlFor = name => {
  const url = new URL(baseUrl);
  url.pathname = `/${name}`;
  return url.toString();
};

const admin = new Pool({
  connectionString: adminUrl.toString()
});

let db;
let mock;
let mockServer;
let m08;
let m09;
let dbCreated = false;
let passed = 0;
let failed = 0;

const processes = new Set();

fs.mkdirSync(logDir, { recursive: true });

const sleep = ms =>
  new Promise(resolve => setTimeout(resolve, ms));

function pass(name) {
  passed++;
  console.log(`[PASS] ${name}`);
}

async function waitFor(name, condition, timeout = 60000) {
  const deadline = Date.now() + timeout;
  let lastError;

  while (Date.now() < deadline) {
    try {
      if (await condition()) {
        pass(name);
        return;
      }
    } catch (error) {
      lastError = error;
    }

    await sleep(500);
  }

  throw new Error(
    `${name}: timeout. ${lastError?.message || ''}`
  );
}

async function freePort() {
  return new Promise((resolve, reject) => {
    const server = createServer();

    server.once('error', reject);

    server.listen(0, '127.0.0.1', () => {
      const port = server.address().port;
      server.close(() => resolve(port));
    });
  });
}

function launch(name, file, env) {
  const log = fs.openSync(
    `${logDir}/${name}.log`, 'a'
  );

  const child = spawn(process.execPath, [file], {
    env: { ...process.env, ...env },
    stdio: ['ignore', log, log]
  });

  fs.closeSync(log);

  processes.add(child);

  child.once('exit', () => {
    processes.delete(child);
  });

  return child;
}

async function stop(child) {
  if (!child || child.exitCode !== null ||
      child.signalCode !== null) return;

  child.kill('SIGTERM');

  const deadline = Date.now() + 10000;

  while (child.exitCode === null &&
         child.signalCode === null &&
         Date.now() < deadline) {
    await sleep(100);
  }

  if (child.exitCode === null &&
      child.signalCode === null) {
    child.kill('SIGKILL');
  }
}

async function get(url, options = {}) {
  const response = await fetch(url, {
    ...options,
    signal: AbortSignal.timeout(3000)
  });

  if (!response.ok) {
    throw new Error(
      `HTTP ${response.status}: ${url}`
    );
  }

  return response.json();
}

async function injectLeads(from, to, childId) {
  for (let n = from; n <= to; n++) {
    await db.query(`
      INSERT INTO copilot_scheduler.copilot_lead_members (
        copilot_id,
        business_id,
        email_id,
        email,
        company_name,
        website_url,
        source_url,
        validation_status,
        association_status,
        quality_score,
        is_preferred
      )
      VALUES (
        $1,$2,$3,$4,$5,$6,$7,
        'domain_valid','confirmed',95,true
      )
      ON CONFLICT DO NOTHING
    `, [
      childId,
      randomUUID(),
      randomUUID(),
      `contact${n}@example.invalid`,
      `Test Company ${n}`,
      `https://company${n}.example.invalid`,
      `https://company${n}.example.invalid/contact`
    ]);
  }
}

async function stats() {
  const { rows } = await db.query(`
    SELECT
      COUNT(*)::int AS batches,
      COALESCE(SUM(imported),0)::int AS imported,
      COALESCE(SUM(duplicates),0)::int AS duplicates,
      COALESCE(SUM(attempt),0)::int AS attempts
    FROM email_copilot.delivery_batches
  `);

  return rows[0];
}

async function candidateCount() {
  const { rows } = await db.query(`
    SELECT COUNT(*)::int AS total
    FROM email_copilot.delivery_candidates
    WHERE status = 'acknowledged'
  `);

  return rows[0].total;
}

async function cleanup() {
  for (const child of [...processes]) {
    await stop(child);
  }

  if (mockServer?.close) {
    mockServer.close();
  }

  if (db) await db.end();

  if (dbCreated) {
    await admin.query(
      `DROP DATABASE "${dbName}" WITH (FORCE)`
    );
  }

  await admin.end();
}

async function main() {
  console.log(`Database: ${dbName}`);
  console.log(`Logs: ${logDir}`);

  await admin.query(`CREATE DATABASE "${dbName}"`);
  dbCreated = true;

  const databaseUrl = databaseUrlFor(dbName);

  db = new Pool({
    connectionString: databaseUrl
  });

  pass('Isolated PostgreSQL database');

  const mockPort = Number(process.env.EMAIL_COPILOT_MOCK_PORT) || await freePort();
  const m08Port = await freePort();
  const m09Port = await freePort();
  const unavailablePort = await freePort();

  const mockUrl = `http://127.0.0.1:${mockPort}`;
  const m08Url = `http://127.0.0.1:${m08Port}`;
  const m09Url = `http://127.0.0.1:${m09Port}`;
  const offlineUrl =
    `http://127.0.0.1:${unavailablePort}`;

  const parent = {
    id: 42,
    status: 'active',
    targetAudience: {
      searchQuery: 'Gardening',
      country: 'Netherlands',
      city: '',
      locations: []
    },
    subscription: {
      id: 7,
      planId: 'starter',
      limits: { emailsPerMonth: 1000 },
      usage: { emailsRemaining: 875 }
    }
  };

  mock = createMockEmailCopilot({
    apiKey: 'test-key',
    copilots: [parent]
  });

  mockServer = await mock.listen(mockPort);

  await waitFor('Mock backend available', async () => {
    const result = await get(`${mockUrl}/copilots`, {
      headers: {
        authorization: 'Bearer test-key'
      }
    });

    return result.data?.length === 1;
  });

  const unauthorized = await fetch(
    `${mockUrl}/copilots`
  );

  assert.ok(
    [401, 403].includes(unauthorized.status)
  );

  pass('Authentication rejects missing token');

  m08 = launch(
    'm08',
    'copilot-scheduler/src/server.js',
    {
      DATABASE_URL: databaseUrl,
      COPILOT_SCHEDULER_HOST: '127.0.0.1',
      COPILOT_SCHEDULER_PORT: String(m08Port),
      RABBITMQ_URL: '',
      GEOGRAPHIC_DISCOVERY_URL: offlineUrl,
      SEARCH_PLANNER_URL: offlineUrl,
      MAPS_WORKER_URL: offlineUrl,
      COVERAGE_ENGINE_URL: offlineUrl,
      DEDUPLICATION_URL: offlineUrl,
      EMAIL_EXTRACTOR_URL: offlineUrl
    }
  );

  await waitFor('Real M08 startup and migration',
    async () => {
      const health = await get(`${m08Url}/health`);
      return health.status === 'ok';
    }
  );

  const m09Env = {
    DATABASE_URL: databaseUrl,
    EMAIL_COPILOT_ENABLED: 'true',
    EMAIL_COPILOT_HOST: '127.0.0.1',
    EMAIL_COPILOT_PORT: String(m09Port),
    EMAIL_COPILOT_BASE_URL: mockUrl,
    SCRAPER_API_KEY: 'test-key',
    COPILOT_SCHEDULER_URL: m08Url,
    EMAIL_EXTRACTOR_URL: offlineUrl,
    EMAIL_COPILOT_POLL_INTERVAL_MS: '1000',
    EMAIL_COPILOT_STATUS_POLL_INTERVAL_MS: '1000',
    EMAIL_COPILOT_DELIVERY_BATCH_SIZE: '100'
  };

  function startM09() {
    return launch(
      'm09',
      'email-copilot/src/server.js',
      m09Env
    );
  }

  m09 = startM09();

  await waitFor('Real M09 startup and migration',
    async () => {
      const health = await get(`${m09Url}/health`);
      return health.status === 'ok';
    }
  );

  const childId = 'm09:42:NL:*';

  await waitFor('M09 registers real M08 child',
    async () => {
      const { rows } = await db.query(`
        SELECT *
        FROM email_copilot.child_copilots
        WHERE child_id = $1
      `, [childId]);

      return rows[0]?.m08_copilot_id === childId;
    }
  );

  const child = await get(
    `${m08Url}/copilots/${encodeURIComponent(childId)}`
  );

  assert.equal(child.country, 'NL');
  assert.equal(child.city, null);
  assert.equal(
    child.completionConditions.schedulingGroup,
    'm09:42'
  );

  pass('Country normalization and scheduling group');

  await injectLeads(1, 205, childId);

  pass('205 synthetic leads inserted');

  await waitFor('205 leads acknowledged',
    async () => {
      const s = await stats();
      return s.imported === 205 &&
             await candidateCount() === 205;
    },
    120000
  );

  const initial = await stats();

  assert.deepEqual(initial, {
    batches: 3,
    imported: 205,
    duplicates: 0,
    attempts: 3
  });

  const sizes = await db.query(`
    SELECT
      jsonb_array_length(request_body->'leads') AS size
    FROM email_copilot.delivery_batches
    ORDER BY created_at
  `);

  assert.deepEqual(
    sizes.rows.map(row => row.size),
    [100, 100, 5]
  );

  pass('HTTP delivery: 100 + 100 + 5');

  await stop(m09);
  m09 = startM09();

  await waitFor('M09 restart',
    async () => {
      const health = await get(`${m09Url}/health`);
      return health.status === 'ok';
    }
  );

  const scansBeforeIdle = (fs.readFileSync(`${logDir}/m09.log`, 'utf8')
    .match(/"scanned":205,/g) || []).length;
  await sleep(6000);

  assert.deepEqual(await stats(), initial);
  const scansAfterIdle = (fs.readFileSync(`${logDir}/m09.log`, 'utf8')
    .match(/"scanned":205,/g) || []).length;
  assert.equal(scansAfterIdle, scansBeforeIdle,
    'unchanged lead revision must not trigger another full scan after restart');
  const revision = await db.query(`SELECT lead_cursor->>'revision' AS revision
    FROM email_copilot.child_copilots WHERE child_id = $1`, [childId]);
  assert.ok(revision.rows[0].revision);

  pass('Restart without duplicate delivery');
  pass('Persisted lead revision skips unchanged scans');

  await injectLeads(206, 220, childId);

  await waitFor('Incremental delivery of 15 new leads',
    async () => {
      const s = await stats();
      return s.imported === 220 &&
             await candidateCount() === 220;
    },
    120000
  );

  assert.deepEqual(await stats(), {
    batches: 4,
    imported: 220,
    duplicates: 0,
    attempts: 4
  });

  pass('220 leads delivered without duplicates');

  console.table(await stats());
}

(async () => {
  try {
    await main();
  } catch (error) {
    failed++;
    console.error('[FAIL]', error.stack);
    process.exitCode = 1;
  } finally {
    try {
      await cleanup();
      console.log('[OK] Test resources cleaned');
    } catch (error) {
      console.error('[FAIL] Cleanup:', error.message);
      process.exitCode = 1;
    }

    console.log('================================');
    console.log(`PASSED: ${passed}`);
    console.log(`FAILED: ${failed}`);
    console.log(`LOGS: ${logDir}`);
    console.log('================================');

    process.exit(process.exitCode || 0);
  }
})();
NODE

echo "========================================"
echo " VALIDATION SUCCESSFUL"
echo " Duration: $(($(date +%s) - START)) seconds"
echo "========================================"
