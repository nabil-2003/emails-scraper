'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { createWorkerService } = require('../src/service');
const { MapsWorkerRepository } = require('../src/repository');

function fixture({ status = 'paused', authorized = false, planner = null } = {}) {
  const saved = [];
  const repository = {
    getWorkerState: async () => ({ status, planId: 'scheduled-plan', workerId: 'worker' }),
    saveWorkerState: async row => { saved.push(row); return row; },
    planHasSchedulerLease: async () => authorized
  };
  const service = createWorkerService({ repository,
    planner: planner || { health: async () => ({ status: 'ok' }),
      getPlan: async () => ({ keywords: ['dentist'], status: 'running' }) },
    browserManager: { interruptActivePages: async () => {} },
    config: { workerId: 'worker' }, logger: null
  });
  return { service, repository, saved };
}

test('M04 rejects scheduled start and resume without the current lease', async () => {
  const c = fixture();
  await c.service.initialize();
  await assert.rejects(c.service.start('scheduled-plan'), { code: 'SCHEDULER_LEASE_REQUIRED' });
  await assert.rejects(c.service.resume(), { code: 'SCHEDULER_LEASE_REQUIRED' });
  assert.equal(c.saved.length, 0);
});

test('M04 initialization does not restart persisted work after lease reassignment', async () => {
  const c = fixture({ status: 'running' });
  await c.service.initialize();
  assert.equal(c.saved.length, 0);
  assert.equal((await c.service.getStatus()).active, false);
});

test('a stale M04 start cannot activate after ownership changes during planner lookup', async () => {
  let finishLookup;
  const lookup = new Promise(resolve => { finishLookup = resolve; });
  const c = fixture({ authorized: true, planner: {
    health: async () => ({ status: 'ok' }), getPlan: async () => lookup
  } });
  await c.service.initialize();
  const starting = c.service.start('scheduled-plan');
  c.repository.planHasSchedulerLease = async () => false;
  finishLookup({ keywords: ['dentist'], status: 'running' });
  await assert.rejects(starting, { code: 'SCHEDULER_LEASE_REQUIRED' });
  assert.equal(c.saved.length, 0);
});

test('SQL errors and incomplete ownership schema never authorize a plan', async () => {
  for (const code of ['42P01', 'XX000']) {
    const repository = new MapsWorkerRepository({
      query: async () => { const error = new Error('ownership query failed'); error.code = code; throw error; }
    });
    await assert.rejects(repository.planHasSchedulerLease('scheduled-plan'), { code });
  }
  const repository = new MapsWorkerRepository({
    query: async () => ({ rows: [{ leases: true, stages: true, zones: false }] })
  });
  await assert.rejects(repository.planHasSchedulerLease('scheduled-plan'),
    /Scheduler ownership schema is incomplete/);
});

test('a missing lease relation cannot bypass the transactional activation check', async () => {
  const statements = [];
  const client = {
    query: async sql => {
      statements.push(sql);
      if (sql.includes('FOR SHARE')) {
        const error = new Error('relation does not exist');
        error.code = '42P01';
        throw error;
      }
      if (sql.includes('to_regclass')) return { rows: [{ leases: true, stages: true }] };
      return { rows: [] };
    },
    release: () => {}
  };
  const repository = new MapsWorkerRepository({ connect: async () => client });
  await assert.rejects(repository.saveAuthorizedWorkerState({ planId: 'scheduled-plan' }),
    { code: '42P01' });
  assert.ok(statements.includes('ROLLBACK'));
  assert.equal(statements.some(sql => sql.includes('INSERT INTO maps_worker.worker_state')), false);
});

test('M04 rejects start for a different plan while an unreleased plan is assigned', async () => {
  let state = {
    workerId: 'worker-1', status: 'paused', planId: 'plan-a',
    currentExecutionId: null, retryFailedOnStart: false, lastError: null
  };
  const service = createWorkerService({
    repository: {
      getWorkerState: async () => ({ ...state }),
      planHasSchedulerLease: async () => true,
      saveWorkerState: async next => (state = { ...next }),
      saveAuthorizedWorkerState: async next => (state = { ...next })
    },
    planner: { health: async () => ({ status: 'ok' }), getPlan: async () => ({ keywords: ['x'], pendingJobs: 1 }) },
    browserManager: { interruptActivePages: async () => {}, close: async () => {} },
    config: { workerId: 'worker-1', pollIntervalMs: 10, navigationAttempts: 1, retryBaseMs: 10 }
  });
  await service.initialize();
  await assert.rejects(service.start('plan-b'), { statusCode: 409, code: 'WORKER_OWNED_BY_OTHER_PLAN' });
  assert.equal(state.planId, 'plan-a');
  await service.release('plan-a');
  assert.equal(state.planId, null);
  assert.equal(state.status, 'idle');
});

test('M04 serializes concurrent release and pause so pause cannot overwrite idle state', async () => {
  let state = {
    workerId: 'worker-1', status: 'paused', planId: 'plan-a',
    currentExecutionId: null, retryFailedOnStart: false, lastError: null
  };
  const service = createWorkerService({
    repository: {
      getWorkerState: async () => ({ ...state }),
      getExecution: async () => null,
      planHasSchedulerLease: async () => true,
      saveWorkerState: async next => (state = { ...next }),
      saveAuthorizedWorkerState: async next => (state = { ...next })
    },
    planner: { health: async () => ({ status: 'ok' }), getPlan: async () => ({ keywords: ['x'], pendingJobs: 1 }) },
    browserManager: {
      interruptActivePages: async () => { await new Promise(resolve => setTimeout(resolve, 15)); },
      close: async () => {}
    },
    config: { workerId: 'worker-1', pollIntervalMs: 10, navigationAttempts: 1, retryBaseMs: 10 }
  });
  await service.initialize();
  const [releaseResult, pauseResult] = await Promise.allSettled([
    service.release('plan-a'),
    service.pause()
  ]);
  assert.equal(releaseResult.status, 'fulfilled');
  assert.equal(pauseResult.status, 'rejected');
  assert.equal(pauseResult.reason.code, 'WORKER_NOT_ACTIVE');
  assert.equal(state.status, 'idle');
  assert.equal(state.planId, null);
});
