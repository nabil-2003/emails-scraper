'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { createDetailWorker } = require('../src/detail-worker');
const { MapsWorkerRepository } = require('../src/repository');
const gate = () => { let resolve; const promise = new Promise(r => { resolve = r; }); return { promise, resolve }; };

for (const duringBorrow of [false, true]) test(`scoped pause releases details without charging failures (during borrow: ${duringBorrow})`, async () => {
  const entered = gate(), borrowed = gate(), cancelled = gate();
  const writes = [], releases = [];
  let claim = true, navigations = 0;
  const session = { page: {}, close: async () => cancelled.resolve() };
  const worker = createDetailWorker({
    repository: {
      claimDetailTasks: async () => { if (!claim) return []; claim = false; return [{ task_id: 'task', lease_generation: 3, attempts: 2 }]; },
      isDetailTaskRunnable: async () => true,
      detailTasksForPlans: async () => ['task'],
      completeDetailTask: async (id, value) => writes.push(value),
      releaseDetailTask: async (id, fence) => releases.push(fence)
    },
    browserManager: { borrowDetailPage: async () => {
      if (duringBorrow) { entered.resolve(); await borrowed.promise; }
      return session;
    }, releaseDetailPage: () => {} },
    navigate: async () => { navigations++; entered.resolve(); await cancelled.promise; return { status: 'retry_pending', failureReason: 'navigation_failure' }; },
    config: { workerId: 'worker', detailConcurrency: 1, detailPollMs: 100000, detailMaxAttempts: 3 }
  });
  await worker.start();
  await entered.promise;
  const pause = worker.pausePlans(['plan']);
  await new Promise(resolve => setImmediate(resolve));
  borrowed.resolve();
  await pause;
  assert.equal(worker.snapshot().activeWorkers, 0);
  assert.equal(writes.length, 0);
  assert.deepEqual(releases, [{ workerId: 'worker', leaseGeneration: 3 }]);
  if (duringBorrow) assert.equal(navigations, 0);
  await worker.stop();
});

test('detail claims and pre-navigation authorization include persisted Copilot pause state and M05 zone ownership', async () => {
  const statements = [];
  const repository = new MapsWorkerRepository({ query: async sql => {
    statements.push(sql);
    if (sql.includes('to_regclass')) return { rows: [{ copilots: true, stages: true }] };
    return { rows: [] };
  } });
  await repository.claimDetailTasks('worker', 2, 60);
  assert.equal(await repository.isDetailTaskRunnable('task'), false);
  for (const sql of statements.filter(sql => !sql.includes('to_regclass'))) {
    assert.match(sql, /c.user_paused OR c.cancel_requested/);
    assert.match(sql, /coverage_engine.zones/);
  }
});

test('scoped pause API validates plan IDs and reaches the detail worker', async () => {
  const { createApp } = require('../src/app');
  const calls = [];
  const app = createApp({ repository: {}, planner: {}, logger: false,
    service: { pauseDetails: async ids => { calls.push(ids); return { activeWorkers: 0 }; } } });
  try {
    const planId = 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa';
    const response = await app.inject({ method: 'POST', url: '/worker/detail/pause', payload: { planIds: [planId] } });
    assert.equal(response.statusCode, 200);
    assert.deepEqual(calls, [[planId]]);
    assert.equal((await app.inject({ method: 'POST', url: '/worker/detail/pause', payload: { planIds: [] } })).statusCode, 400);
  } finally { await app.close(); }
});

test('resume after a paused startup initializes the detail poller and reuses released tasks', async () => {
  let runnable = false, claims = 0;
  const completed = gate();
  const worker = createDetailWorker({
    repository: {
      claimDetailTasks: async () => runnable && !claims++ ? [{ task_id: 'retained', lease_generation: 4, attempts: 1 }] : [],
      isDetailTaskRunnable: async () => runnable,
      completeDetailTask: async (_id, patch) => completed.resolve(patch)
    },
    browserManager: { borrowDetailPage: async () => ({ page: {} }), releaseDetailPage() {} },
    navigate: async () => ({ status: 'website_found', extracted: { website: 'https://example.test/' } }),
    config: { workerId: 'worker', detailConcurrency: 1, detailPollMs: 100000 }
  });
  await worker.pause();
  assert.equal(claims, 0);
  runnable = true;
  await worker.resume();
  const patch = await completed.promise;
  assert.equal(patch.attempts, 1);
  assert.equal(patch.leaseGeneration, 4);
  assert.equal(patch.website, 'https://example.test/');
  await worker.stop();
});

for (const initiallyPaused of [true, false]) test(`discovery does not navigate after pause during browser allocation (initially paused: ${initiallyPaused})`, async () => {
  const { runGoogleMapsSearch, SearchInterruptedError } = require('../src/browser');
  let paused = initiallyPaused, created = 0, closed = 0, navigated = 0;
  await assert.rejects(runGoogleMapsSearch({
    browserManager: { createPage: async () => {
      created++;
      paused = true;
      return { page: { on() {}, goto: async () => { navigated++; } }, close: async () => { closed++; } };
    } },
    config: {}, job: {}, shouldPause: () => paused
  }), SearchInterruptedError);
  assert.equal(navigated, 0);
  assert.equal(created, initiallyPaused ? 0 : 1);
  assert.equal(closed, initiallyPaused ? 0 : 1);
});
