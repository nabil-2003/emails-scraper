'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { Pool } = require('pg');
const { CopilotSchedulerRepository, runMigrations } = require('../src/repository');
const { classifyError } = require('../src/pipeline');
const { DependencyError } = require('../src/errors');

test('checkpoint timestamp contract rejects invalid callers before SQL and persists recovery state', {
  skip: !process.env.TEST_DATABASE_URL && 'TEST_DATABASE_URL is required'
}, async () => {
  const pool = new Pool({ connectionString: process.env.TEST_DATABASE_URL });
  const repo = new CopilotSchedulerRepository(pool);
  const id = `r02-${randomUUID()}`;
  const now = new Date('2027-01-01T10:00:00Z');
  try {
    await runMigrations(pool);
    await repo.createCopilot({ copilotId: id, country: 'MA', keyword: 'dentist', now });
    for (const key of ['stage:search_plan:paused', 'stage:search_plan:failed', 'stage:coverage']) {
      await assert.rejects(repo.setCheckpoint(id, key, { cursor: 1 }, now),
        { name: 'TypeError', message: /\{ now \}/ });
      await assert.rejects(repo.setCheckpoint(id, key, { cursor: 1 }, { now: new Date(NaN) }),
        { name: 'TypeError' });
      assert.equal(await repo.getCheckpoint(id, key), null);
      await repo.setCheckpoint(id, key, { cursor: 2 }, { now });
      const persisted = await repo.getCheckpoint(id, key);
      assert.equal(persisted.cursor.cursor, 2);
      assert.equal(new Date(persisted.updatedAt).toISOString(), now.toISOString());
    }
    assert.equal(classifyError({ code: '23502', message: 'not null violation' }).retryable, false);
    assert.equal(classifyError(new TypeError('bad options')).retryable, false);
    assert.equal(classifyError(new DependencyError('connection lost', {
      code: 'ECONNRESET', service: 'geographic-discovery' })).retryable, true);
  } finally {
    await repo.deleteCopilot(id);
    await pool.end();
  }
});
