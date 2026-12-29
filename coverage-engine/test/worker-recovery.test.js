'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { ensureZoneWorker } = require('../src/worker-recovery');

test('M05 resumes the persisted zone plan when M04 is idle, including interrupted executions', async () => {
  const calls = [];
  const api = async (base, route, body) => { calls.push({ route, body }); return { active: false, status: 'idle' }; };
  assert.deepEqual(await ensureZoneWorker({ api, workerUrl: 'worker', planId: 'zone-plan' }), { resumed: true });
  assert.deepEqual(calls, [{ route: '/worker/status', body: undefined },
    { route: '/worker/start', body: { planId: 'zone-plan' } }]);
});

test('recovery never interrupts another plan or bypasses a provider block', async () => {
  let starts = 0;
  const api = async (_base, route) => {
    if (route === '/worker/start') starts++;
    return { active: true, planId: 'other' };
  };
  assert.equal((await ensureZoneWorker({ api, planId: 'zone-plan' })).reason, 'WORKER_OWNED_BY_OTHER_PLAN');
  assert.equal(starts, 0);
  await assert.rejects(ensureZoneWorker({ api: async () => ({ active: false, status: 'blocked' }),
    planId: 'zone-plan' }), /COVERAGE_WORKER_BLOCKED/);
});

test('scheduled recovery waits when its lease was reassigned', async () => {
  const calls = [];
  const result = await ensureZoneWorker({ planId: 'casablanca',
    authorized: async () => false,
    api: async (_base, route) => { calls.push(route); return { active: false }; }
  });
  assert.equal(result.reason, 'SCHEDULER_LEASE_REQUIRED');
  assert.deepEqual(calls, []);
});

test('subdivision continues when the plan still owns its lease', async () => {
  const calls = [];
  const result = await ensureZoneWorker({ planId: 'lisbon',
    authorized: async () => true,
    api: async (_base, route) => { calls.push(route); return { active: false }; }
  });
  assert.equal(result.resumed, true);
  assert.deepEqual(calls, ['/worker/status', '/worker/start']);
});

test('a concurrent start conflict is deferred; dependency errors remain visible', async () => {
  const api = async (_base, route) => {
    if (route === '/worker/status') return { active: false };
    throw new Error('409 slot occupied');
  };
  assert.equal((await ensureZoneWorker({ api, planId: 'p' })).reason, 'WORKER_START_CONFLICT');
  await assert.rejects(ensureZoneWorker({ api: async () => { throw new Error('503 unavailable'); }, planId: 'p' }), /503/);
});

test('M05 resumes an orphan running session by requeuing zone claims without deleting results', async () => {
  const { createService } = require('../src/service');
  const queries = [];
  const pool = { query: async (sql, args) => {
    queries.push({ sql, args });
    if (sql.includes('RETURNING *')) return { rows: [{ coverage_id: 'coverage' }] };
    return { rows: [] };
  } };
  const service = createService({ pool, config: {}, logger: { error() {} } });
  // Suppress async scheduling only; inspect the persistent recovery operations.
  await service.shutdown();
  await service.resume('coverage');
  assert.match(queries[0].sql, /'paused','failed','running'/);
  assert.match(queries[1].sql, /status='queued'/);
  assert.match(queries[1].sql, /continuationApplied/);
  assert.equal(queries.some(q => /DELETE|TRUNCATE/.test(q.sql)), false);
});

test('M05 resumes a paused zone plan before asking M04 to reclaim its execution', async () => {
  const calls = [];
  const api = async (_base, route) => {
    calls.push(route);
    return route === '/worker/status' ? { active: false } : { status: 'paused' };
  };
  await ensureZoneWorker({ api, plannerUrl: 'planner', workerUrl: 'worker', planId: 'p' });
  assert.deepEqual(calls, ['/worker/status', '/plans/p', '/plans/p/resume', '/worker/start']);
});

test('provider restriction blocks only the owning coverage session', async () => {
  const { createService } = require('../src/service');
  const text = require('node:fs').readFileSync(require.resolve('../src/service'), 'utf8');
  assert.match(text, /UPDATE \$\{S\}\.sessions SET status='blocked'.*WHERE coverage_id=\$2 AND status='running'/s);
});
