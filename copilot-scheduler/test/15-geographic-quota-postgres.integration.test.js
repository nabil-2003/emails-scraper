'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const { Pool } = require('pg');
const {
  CopilotSchedulerRepository,
  runMigrations
} = require('../src/repository');
const {
  createTestService,
  createFixedClock,
  testConfig,
  cleanupPostgresTestFixtures
} = require('./helpers');

const databaseUrl = process.env.TEST_DATABASE_URL;

test('real PostgreSQL preserves quota waiting through restart and admits one recovery owner', {
  skip: !databaseUrl && 'TEST_DATABASE_URL not set'
}, async (t) => {
  const poolA = new Pool({ connectionString: databaseUrl, max: 6 });
  const poolB = new Pool({ connectionString: databaseUrl, max: 6 });
  const poolC = new Pool({ connectionString: databaseUrl, max: 6 });
  const repoA = new CopilotSchedulerRepository(poolA);
  const repoB = new CopilotSchedulerRepository(poolB);
  const repoC = new CopilotSchedulerRepository(poolC);
  const startedAt = new Date();
  const retryAt = new Date(startedAt.getTime() + 60000);
  const clock = createFixedClock(startedAt);
  const owners = ['r01-5-a', 'r01-5-b', 'r01-5-c'];
  const copilotIds = new Set();
  const ctxA = createTestService({
    clock,
    repository: repoA,
    config: testConfig({ ownerId: owners[0] })
  });
  let cityPostCount = 0;
  const cityStatusCalls = [];
  let cityStatus = 'waiting_quota';
  ctxA.clients.geographic.discoverCity = async () => {
    cityPostCount += 1;
    throw new (require('../src/errors').DependencyError)('Quota wait', {
      service: 'geographic-discovery',
      statusCode: 503,
      dependsOnCode: 'PROVIDER_QUOTA_WAIT',
      details: {
        jobId: 'pg-city-job-42',
        status: 'waiting_quota',
        quotaWait: {
          reason: 'PROVIDER_QUOTA_WAIT',
          period: 'hourly',
          retryAt: retryAt.toISOString()
        }
      }
    });
  };
  ctxA.clients.geographic.getCityStatus = async (jobId) => {
    cityStatusCalls.push(jobId);
    if (cityStatus === 'waiting_quota') {
      return {
        jobId, status: 'waiting_quota',
        quotaWait: {
          reason: 'PROVIDER_QUOTA_WAIT',
          period: 'hourly',
          retryAt: retryAt.toISOString()
        }
      };
    }
    return {
      jobId, status: 'resolved',
      resolvedCity: { name: 'Casablanca', geonameId: 2553604, boundary: { available: true } },
      neighborhoods: []
    };
  };

  t.after(async () => {
    try {
      await cleanupPostgresTestFixtures({
        repository: repoA,
        copilotIds,
        ownerIds: [...owners, 'r01-5-process-restart'],
        now: clock.now()
      });
    } finally {
      await Promise.all([poolA.end(), poolB.end(), poolC.end()]);
    }
  });

  await runMigrations(poolA);
  await poolA.query(`DELETE FROM copilot_scheduler.scheduler_leader
    WHERE name = 'copilot-scheduler'`);
  const registered = await ctxA.service.registerCopilot({
    country: 'MA', city: 'Casablanca', keyword: 'dentist'
  });
  copilotIds.add(registered.copilotId);
  const copilotId = registered.copilotId;
  await ctxA.service.tick({ now: clock.now(), reason: 'postgres-quota-wait' });

  let persisted = await repoB.getCopilot(copilotId);
  let stage = await repoB.getStage(copilotId, 'geographic');
  assert.equal(persisted.status, 'waiting_for_dependencies');
  assert.equal(persisted.retryAfter.toISOString(), retryAt.toISOString());
  assert.equal(await repoB.getActiveLeaseForCopilot(copilotId), null);
  assert.equal(stage.checkpoint.geographicJobId, 'pg-city-job-42');
  assert.equal(stage.checkpoint.quotaWait.period, 'hourly');
  assert.equal((await repoB.listActiveRetries(copilotId)).length, 0);
  assert.equal(cityPostCount, 1);
  assert.equal((await repoB.getQueue()).some((entry) => entry.copilotId === copilotId), true);

  // This service object represents a fresh M08 process using only database state.
  const ctxB = createTestService({
    clock,
    repository: repoB,
    clients: ctxA.clients,
    config: testConfig({ ownerId: owners[1] })
  });
  const ctxC = createTestService({
    clock,
    repository: repoC,
    clients: ctxA.clients,
    config: testConfig({ ownerId: owners[2] })
  });
  await Promise.all([
    ctxB.service.reconcile({ now: clock.now() }),
    ctxC.service.reconcile({ now: clock.now() })
  ]);
  await ctxB.service.tick({ now: clock.now(), reason: 'restart-before-quota-deadline' });
  assert.deepEqual(cityStatusCalls, []);
  persisted = await repoC.getCopilot(copilotId);
  assert.equal(persisted.status, 'waiting_for_dependencies');

  const restartScript = `
    const { Pool } = require('pg');
    const { CopilotSchedulerRepository } = require('./copilot-scheduler/src/repository');
    const { createTestService, createFixedClock, testConfig } =
      require('./copilot-scheduler/test/helpers');
    (async () => {
      const pool = new Pool({ connectionString: process.env.TEST_DATABASE_URL });
      const repository = new CopilotSchedulerRepository(pool);
      const clock = createFixedClock(process.env.R01_RESTART_NOW);
      const context = createTestService({
        clock, repository,
        config: testConfig({ ownerId: 'r01-5-process-restart' })
      });
      await context.service.reconcile({ now: clock.now() });
      await context.service.scheduler.tick(clock.now());
      const copilot = await repository.getCopilot(process.env.R01_COPILOT_ID);
      const stage = await repository.getStage(process.env.R01_COPILOT_ID, 'geographic');
      process.stdout.write(JSON.stringify({
        status: copilot.status,
        retryAfter: copilot.retryAfter.toISOString(),
        geographicJobId: stage.checkpoint.geographicJobId,
        cityStatusPolls: context.calls.filter((call) =>
          call.name === 'geographic.getCityStatus').length
      }));
      await pool.end();
    })().catch((error) => {
      console.error(error);
      process.exitCode = 1;
    });
  `;
  const restartedProcess = spawnSync(process.execPath, ['-e', restartScript], {
    cwd: process.cwd(),
    encoding: 'utf8',
    timeout: 10000,
    env: {
      ...process.env,
      TEST_DATABASE_URL: databaseUrl,
      R01_COPILOT_ID: copilotId,
      R01_RESTART_NOW: clock.now().toISOString()
    }
  });
  assert.equal(restartedProcess.status, 0, restartedProcess.stderr);
  assert.deepEqual(JSON.parse(restartedProcess.stdout), {
    status: 'waiting_for_dependencies',
    retryAfter: retryAt.toISOString(),
    geographicJobId: 'pg-city-job-42',
    cityStatusPolls: 0
  });

  cityStatus = 'resolved';
  clock.advance(60000);
  await Promise.all([
    ctxB.service.reconcile({ now: clock.now() }),
    ctxC.service.reconcile({ now: clock.now() })
  ]);
  await Promise.all([
    ctxB.service.tick({ now: clock.now(), reason: 'concurrent-quota-recovery-b' }),
    ctxC.service.tick({ now: clock.now(), reason: 'concurrent-quota-recovery-c' })
  ]);
  assert.deepEqual(cityStatusCalls, ['pg-city-job-42']);
  assert.equal(cityPostCount, 1, 'recovery must reuse the persisted job, not create another');
  assert.equal((await repoC.listActiveRetries(copilotId)).length, 0);
  stage = await repoC.getStage(copilotId, 'geographic');
  assert.equal(stage.status, 'completed');
  assert.ok(ctxA.calls.some((call) => call.name === 'planner.createPlan'));

  const active = await poolA.query(
    `SELECT count(*)::int AS count FROM copilot_scheduler.scheduling_leases
     WHERE copilot_id = $1 AND state IN ('active', 'releasing')`,
    [copilotId]
  );
  assert.ok(active.rows[0].count <= 1, 'concurrent recovery must not duplicate lease ownership');
});

test('real PostgreSQL checkpoint writes accept the options object during paused-plan recovery', {
  skip: !databaseUrl && 'TEST_DATABASE_URL not set'
}, async (t) => {
  const pool = new Pool({ connectionString: databaseUrl, max: 4 });
  const repository = new CopilotSchedulerRepository(pool);
  const clock = createFixedClock(new Date());
  const ctx = createTestService({
    clock,
    repository,
    config: testConfig({ ownerId: 'r01-5-checkpoint' })
  });
  const copilotIds = new Set();
  t.after(async () => {
    try {
      await cleanupPostgresTestFixtures({
        repository,
        copilotIds,
        ownerIds: ['r01-5-checkpoint'],
        now: clock.now()
      });
    } finally {
      await pool.end();
    }
  });

  await runMigrations(pool);
  await pool.query(`DELETE FROM copilot_scheduler.scheduler_leader
    WHERE name = 'copilot-scheduler'`);
  const copilot = await ctx.service.registerCopilot({ country: 'MA', keyword: 'dentist' });
  copilotIds.add(copilot.copilotId);
  const copilotId = copilot.copilotId;
  await repository.updateStage(copilotId, 'geographic', {
    started: true, status: 'completed', externalId: 'country-job-complete'
  }, { now: clock.now() });
  await repository.updateStage(copilotId, 'search_plan', {
    started: true,
    status: 'running',
    externalId: ctx.ids.plan,
    checkpoint: { planId: ctx.ids.plan }
  }, { now: clock.now() });
  ctx.clientState.plan.status = 'paused';

  await ctx.service.tick({ now: clock.now(), reason: 'postgres-checkpoint-options' });

  const checkpoint = await repository.getCheckpoint(copilotId, 'stage:search_plan');
  assert.equal(checkpoint.cursor.resumeRequestedForAttempt, 0);
});
