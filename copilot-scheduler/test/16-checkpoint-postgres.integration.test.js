'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { Pool } = require('pg');
const { CopilotSchedulerRepository, runMigrations } = require('../src/repository');
const { createTestService, createFixedClock } = require('./helpers');
const { classifyError } = require('../src/pipeline');
const { DependencyError } = require('../src/errors');

test('real PostgreSQL checkpoint recovery preserves timestamps and classifies integrity failures', {
  skip: !process.env.TEST_DATABASE_URL && 'TEST_DATABASE_URL not set'
}, async () => {
  const pool = new Pool({ connectionString: process.env.TEST_DATABASE_URL, max: 8 });
  try {
    await runMigrations(pool);
    const repository = new CopilotSchedulerRepository(pool);
    const persisted = new CopilotSchedulerRepository(pool);
    const clock = createFixedClock('2026-01-01T00:00:00.000Z');
    const c = createTestService({ repository, clock, messaging: null });
    const now = clock.now();

    const paused = await c.service.registerCopilot({ country: 'MA', city: 'Rabat', keyword: 'dentist' });
    let originalError;
    try {
      await pool.query(`INSERT INTO copilot_scheduler.checkpoints
        (copilot_id, checkpoint_key, cursor, updated_at)
        VALUES ($1, 'original-invalid-call', '{}'::jsonb, NULL)`, [paused.copilotId]);
    } catch (error) {
      originalError = error;
    }
    assert.equal(originalError?.code, '23502');
    assert.equal(originalError?.column, 'updated_at');
    assert.deepEqual(classifyError(originalError), {
      category: 'permanent', retryable: false, code: '23502',
      message: originalError.message,
      details: { code: '23502', category: 'permanent', message: originalError.message,
        service: null, statusCode: null, retryable: false }
    });
    const originalQuery = pool.query;
    let invalidSqlCalls = 0;
    pool.query = function (...args) { invalidSqlCalls += 1; return originalQuery.apply(this, args); };
    try {
      await assert.rejects(repository.setCheckpoint(paused.copilotId,
        'stage:search_plan', { planId: c.ids.plan }, now),
      /setCheckpoint requires \{ now: valid Date \}/);
      await assert.rejects(repository.setCheckpoint(paused.copilotId,
        'stage:search_plan', {}, { now: new Date('invalid') }), TypeError);
      await assert.rejects(repository.setCheckpoint(paused.copilotId,
        'stage:search_plan', {}), TypeError);
      assert.equal(invalidSqlCalls, 0);
    } finally {
      pool.query = originalQuery;
    }

    async function setPlanStages(copilotId) {
      await repository.updateStage(copilotId, 'geographic', { status: 'completed' }, { now });
      await repository.updateStage(copilotId, 'search_plan', {
        status: 'running', externalId: c.ids.plan, checkpoint: { planId: c.ids.plan }
      }, { now });
    }
    async function assertCheckpoint(copilotId, stage, attemptCount = 0) {
      const saved = await persisted.getCheckpoint(copilotId, `stage:${stage}`);
      assert.equal(saved.cursor.resumeRequestedForAttempt, attemptCount);
      assert.equal(saved.updatedAt.getTime(), now.getTime());
      const stageRow = await persisted.getStage(copilotId, stage);
      assert.equal(stageRow.checkpoint.resumeRequestedForAttempt, attemptCount);
      const raw = await pool.query(`SELECT updated_at FROM copilot_scheduler.checkpoints
        WHERE copilot_id = $1 AND checkpoint_key = $2`, [copilotId, `stage:${stage}`]);
      assert.equal(raw.rows[0].updated_at.getTime(), now.getTime());
    }

    await setPlanStages(paused.copilotId);
    c.clientState.plan.status = 'paused';
    await c.service.pipeline.advance({ copilotId: paused.copilotId, now });
    await assertCheckpoint(paused.copilotId, 'search_plan');
    assert.ok(c.calls.some((call) => call.name === 'planner.resumePlan'));

    const failed = await c.service.registerCopilot({ country: 'FR', city: 'Paris', keyword: 'dentist' });
    await setPlanStages(failed.copilotId);
    c.clientState.plan.status = 'failed';
    await c.service.pipeline.advance({ copilotId: failed.copilotId, now });
    await assertCheckpoint(failed.copilotId, 'search_plan');
    c.clientState.plan.status = 'failed';
    await c.service.pipeline.advance({ copilotId: failed.copilotId, now });
    assert.equal((await persisted.getRetryState(`copilot:${failed.copilotId}:stage:search_plan`)).attemptCount, 1);

    const coverage = await c.service.registerCopilot({ country: 'ES', keyword: 'dentist' });
    await setPlanStages(coverage.copilotId);
    await repository.updateStage(coverage.copilotId, 'search_plan', { status: 'completed' }, { now });
    await repository.updateStage(coverage.copilotId, 'coverage', {
      status: 'running', checkpoint: { coverageMode: 'm04_plan', planId: c.ids.plan }
    }, { now });
    await repository.insertExternalJob({ copilotId: coverage.copilotId, stage: 'coverage',
      kind: 'm04.execution', externalId: c.ids.execution, requestKey: 'execution:plan',
      status: 'running', now });
    c.clientState.plan.status = 'paused';
    await c.service.pipeline.advance({ copilotId: coverage.copilotId, now });
    await assertCheckpoint(coverage.copilotId, 'coverage');

    const integrity = await c.service.registerCopilot({ country: 'BE', city: 'Brussels', keyword: 'dentist' });
    await setPlanStages(integrity.copilotId);
    c.clientState.plan.status = 'paused';
    const validSetCheckpoint = repository.setCheckpoint.bind(repository);
    repository.setCheckpoint = async () => {
      await pool.query(`INSERT INTO copilot_scheduler.checkpoints
        (copilot_id, checkpoint_key, cursor, updated_at)
        VALUES ($1, 'integrity-fixture', '{}'::jsonb, NULL)`, [integrity.copilotId]);
    };
    try {
      const result = await c.service.pipeline.advance({ copilotId: integrity.copilotId, now });
      assert.equal(result.status, 'failed');
      assert.equal((await persisted.getStage(integrity.copilotId, 'search_plan')).lastError.code, '23502');
      assert.equal(await persisted.getRetryState(`copilot:${integrity.copilotId}:stage:search_plan`), null);
    } finally {
      repository.setCheckpoint = validSetCheckpoint;
    }
    assert.equal(classifyError(Object.assign(new Error('serialization conflict'), { code: '40001' })).retryable, true);
    assert.equal(classifyError(new TypeError('invalid program argument')).retryable, false);
    assert.equal(classifyError(new DependencyError('downstream integrity error', {
      statusCode: 503, dependsOnCode: '23502', retryable: true
    })).retryable, false);
  } finally {
    await pool.end();
  }
});
