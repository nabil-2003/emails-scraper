'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const { Pool } = require('pg');
const { CopilotSchedulerRepository, runMigrations } = require('../src/repository');
const { createTestService, createFixedClock, testConfig } = require('./helpers');

test('T15.6 PostgreSQL parent quantum passes to a sibling and yields fairly to another parent', {
  skip: !process.env.TEST_DATABASE_URL
}, async () => {
  const pool = new Pool({ connectionString: process.env.TEST_DATABASE_URL });
  try {
    await runMigrations(pool);
    const repository = new CopilotSchedulerRepository(pool);
    const clock = createFixedClock('2026-01-01T00:00:00.000Z');
    const c = createTestService({ repository, clock, messaging: null,
      config: testConfig({ leaseMs: 3600000, quantumMs: 600000 }) });
    const a = await c.service.registerCopilot({ country: 'NL', keyword: 'Gardening',
      completionConditions: { schedulingGroup: 't156-parent' } });
    const sibling = await c.service.registerCopilot({ country: 'NL', keyword: 'Dentist',
      completionConditions: { schedulingGroup: 't156-parent' } });
    const other = await c.service.registerCopilot({ country: 'FR', keyword: 'Hotel',
      completionConditions: { schedulingGroup: 't156-other' } });
    await c.service.scheduler.tick(clock.now());
    const first = await repository.getActiveLeaseForCopilot(a.copilotId);
    assert.ok(first);
    await repository.markLeaseExecutionStarted({ leaseId: first.leaseId,
      quantumMs: 600000, now: clock.now() });
    clock.advance(300000);
    await repository.finalizeLease({ leaseId: first.leaseId,
      copilotStatus: 'completed', reason: 'discovery_completed', now: clock.now() });
    await c.service.scheduler.tick(clock.now());
    const second = await repository.getActiveLeaseForCopilot(sibling.copilotId);
    assert.ok(second);
    assert.equal(second.resources.remainingQuantumMs, 300000);
    await repository.markLeaseExecutionStarted({ leaseId: second.leaseId,
      quantumMs: 600000, now: clock.now() });
    clock.advance(300001);
    const preempt = await c.service.scheduler.tick(clock.now());
    assert.ok(preempt.actions.some(action => action.type === 'preemption_requested' &&
      action.copilotId === sibling.copilotId && action.waitingCopilotId === other.copilotId));
    assert.equal((await repository.getLease(second.leaseId)).state, 'releasing');
    assert.equal(await repository.getActiveLeaseForCopilot(other.copilotId), null);
    await repository.finalizeLease({ leaseId: second.leaseId, copilotStatus: 'paused',
      enqueue: true, reason: 'round_robin_quantum_expired', now: clock.now() });
    await c.service.scheduler.tick(clock.now());
    assert.ok(await repository.getActiveLeaseForCopilot(other.copilotId));
    const owners = await pool.query(`SELECT copilot_id FROM copilot_scheduler.scheduling_leases
      WHERE state IN ('active','releasing')`);
    assert.deepEqual(owners.rows.map(row => row.copilot_id), [other.copilotId]);
  } finally {
    await pool.end();
  }
});
