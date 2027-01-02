'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { Pool } = require('pg');
const { CopilotSchedulerRepository, runMigrations } = require('../src/repository');
const {
  createTestService,
  createFixedClock,
  testConfig,
  cleanupPostgresTestFixtures
} = require('./helpers');

const databaseUrl = process.env.TEST_DATABASE_URL;

async function waitForQuotaClaimLock(pool) {
  const deadline = Date.now() + 5000;
  while (Date.now() < deadline) {
    const { rows } = await pool.query(`
      SELECT EXISTS (
        SELECT 1 FROM pg_stat_activity
        WHERE datname = current_database()
          AND wait_event_type = 'Lock'
          AND query LIKE '%scheduling_queue%'
      ) AS waiting`);
    if (rows[0].waiting) return;
    await new Promise(resolve => setTimeout(resolve, 10));
  }
  throw new Error('Quota claim did not reach the locked queue row');
}

async function waitForAdmissionLock(pool) {
  const deadline = Date.now() + 5000;
  while (Date.now() < deadline) {
    const { rows } = await pool.query(`
      SELECT EXISTS (
        SELECT 1 FROM pg_stat_activity
        WHERE datname = current_database()
          AND wait_event_type = 'Lock'
          AND query LIKE '%copilot_scheduler.copilots%FOR UPDATE%'
      ) AS waiting`);
    if (rows[0].waiting) return;
    await new Promise(resolve => setTimeout(resolve, 10));
  }
  throw new Error('Concurrent scheduler admission did not wait for the quota claim');
}

test('real PostgreSQL quota claim fences concurrent admission and preserves cooperative release', {
  skip: !databaseUrl && 'TEST_DATABASE_URL not set'
}, async (t) => {
  const pool = new Pool({ connectionString: databaseUrl, max: 8 });
  const readerPool = new Pool({ connectionString: databaseUrl, max: 2 });
  const repository = new CopilotSchedulerRepository(pool);
  const persisted = new CopilotSchedulerRepository(readerPool);
  const clock = createFixedClock(new Date());
  const c = createTestService({
    clock,
    repository,
    messaging: null,
    config: testConfig({ ownerId: 'r01-6-quota-claim' })
  });
  const copilotIds = new Set();
  t.after(async () => {
    try {
      await cleanupPostgresTestFixtures({
        repository,
        copilotIds,
        ownerIds: ['r01-6-quota-claim'],
        now: clock.now()
      });
    } finally {
      await Promise.all([readerPool.end(), pool.end()]);
    }
  });
  await runMigrations(pool);
  await pool.query(`DELETE FROM copilot_scheduler.scheduler_leader
    WHERE name = 'copilot-scheduler'`);
  const queued = await c.service.registerCopilot({
    country: 'MA', city: 'Casablanca', keyword: 'dentist'
  });
  copilotIds.add(queued.copilotId);

  const blocker = await pool.connect();
  let lockOpen = false;
  try {
    await blocker.query('BEGIN');
    lockOpen = true;
    await blocker.query(`SELECT 1 FROM copilot_scheduler.scheduling_queue
      WHERE copilot_id = $1 FOR UPDATE`, [queued.copilotId]);
    const claim = repository.beginQuotaCompletion(queued.copilotId, { now: clock.now() });
    await waitForQuotaClaimLock(pool);
    const admission = c.service.scheduler.tick(clock.now());
    await waitForAdmissionLock(pool);
    await blocker.query('COMMIT');
    lockOpen = false;
    const [claimed, scheduled] = await Promise.all([claim, admission]);
    assert.equal(claimed.copilot.status, 'pausing');
    assert.equal(claimed.lease, null);
    assert.equal(scheduled.actions.some(action => action.type === 'lease_acquired'), false);
    assert.equal(await persisted.getActiveLeaseForCopilot(queued.copilotId), null);
    assert.equal((await persisted.getQueue()).length, 0);
  } finally {
    if (lockOpen) await blocker.query('ROLLBACK');
    blocker.release();
  }

  const queuedDone = await c.service.completeCopilot(queued.copilotId, { reason: 'quota_reached' });
  assert.equal(queuedDone.status, 'completed');
  assert.equal((await persisted.getCopilot(queued.copilotId)).completionReason, 'quota_reached');
  await c.service.scheduler.tick(clock.now());
  assert.equal(await persisted.getActiveLeaseForCopilot(queued.copilotId), null);

  const active = await c.service.registerCopilot({
    country: 'FR', city: 'Paris', keyword: 'dentist'
  });
  copilotIds.add(active.copilotId);
  await c.service.scheduler.tick(clock.now());
  const owned = await persisted.getActiveLeaseForCopilot(active.copilotId);
  assert.equal(owned.state, 'active');
  await repository.updateStage(active.copilotId, 'search_plan', {
    status: 'running', externalId: c.ids.plan
  }, { now: clock.now() });
  c.clientState.worker = { status: 'running', active: true, planId: c.ids.plan,
    currentExecutionId: c.ids.execution, lastError: null };
  await repository.insertExternalJob({ copilotId: active.copilotId, stage: 'extraction',
    kind: 'm07.extraction_job', externalId: c.ids.extractionJob,
    requestKey: 'extraction:quota', status: 'running', now: clock.now() });
  const next = await c.service.registerCopilot({
    country: 'ES', city: 'Madrid', keyword: 'dentist'
  });
  copilotIds.add(next.copilotId);
  const requested = await c.service.completeCopilot(active.copilotId, { reason: 'quota_reached' });
  assert.equal(requested.status, 'pausing');
  assert.equal((await persisted.getLease(owned.leaseId)).state, 'releasing');
  await c.service.scheduler.tick(clock.now());
  assert.equal(await persisted.getActiveLeaseForCopilot(next.copilotId), null,
    'The next child cannot own the slot during cooperative release');

  await c.service.tick({ now: clock.now(), reason: 'postgres_quota_release' });
  const released = await persisted.getLease(owned.leaseId);
  const completed = await persisted.getCopilot(active.copilotId);
  assert.equal(released.state, 'released');
  assert.equal(released.releaseReason, 'quota_reached');
  assert.equal(completed.status, 'completed');
  assert.equal(completed.completionType, 'external');
  assert.equal(completed.completionReason, 'quota_reached');
  assert.ok(c.calls.some(call => call.name === 'mapsWorker.pause'));
  assert.ok(c.calls.some(call => call.name === 'mapsWorker.release' && call.args[0] === c.ids.plan));
  assert.ok(c.calls.some(call => call.name === 'extractor.pauseJob' && call.args[0] === c.ids.extractionJob));
  const extraction = await persisted.listExternalJobs(active.copilotId, { stage: 'extraction' });
  assert.equal(extraction.items[0].status, 'paused');
  assert.equal(await persisted.getActiveLeaseForCopilot(active.copilotId), null);

  await c.service.scheduler.tick(clock.now());
  assert.equal((await persisted.getActiveLeaseForCopilot(next.copilotId)).state, 'active');
  const owners = await pool.query(`SELECT copilot_id FROM copilot_scheduler.scheduling_leases
    WHERE slot_key = 'maps-worker-1' AND state IN ('active', 'releasing')`);
  assert.deepEqual(owners.rows.map(row => row.copilot_id), [next.copilotId]);
});
