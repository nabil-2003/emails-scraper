'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const {
  createTestService,
  createFixedClock,
  testConfig
} = require('./helpers');

function at(clock) {
  return clock.now();
}

test('M08 accepts country names and ISO codes through M01 normalization', async () => {
  const { service } = createTestService({ clock: createFixedClock('2026-01-01T00:00:00.000Z') });
  const netherlands = await service.registerCopilot({ country: 'Netherlands', keyword: 'gardening' });
  assert.equal(netherlands.country, 'NL');
  const france = await service.registerCopilot({ country: 'fr', city: 'Paris', keyword: 'gardening' });
  assert.equal(france.country, 'FR');
  const morocco = await service.registerCopilot({ country: 'MA', keyword: 'gardening' });
  assert.equal(morocco.country, 'MA');
  await assert.rejects(
    () => service.registerCopilot({ country: 'Not A Real Country', keyword: 'gardening' }),
    /Unsupported country/
  );
});

test('a parent scheduling group does not take the next quantum ahead of another parent', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const { service, repository } = createTestService({
    clock,
    config: testConfig({ leaseMs: 3600000 })
  });
  const amsterdam = await service.registerCopilot({
    country: 'NL', city: 'Amsterdam', keyword: 'gardening',
    completionConditions: { schedulingGroup: 'm09:42' }
  });
  const rotterdam = await service.registerCopilot({
    country: 'NL', city: 'Rotterdam', keyword: 'gardening',
    completionConditions: { schedulingGroup: 'm09:42' }
  });
  const paris = await service.registerCopilot({
    country: 'FR', city: 'Paris', keyword: 'gardening',
    completionConditions: { schedulingGroup: 'm09:43' }
  });
  await service.scheduler.tick(at(clock));
  const holder = await repository.getActiveLeaseForCopilot(amsterdam.copilotId);
  assert.equal(holder.state, 'active');
  clock.advance(600000 + 1);
  const rotated = await service.scheduler.tick(at(clock));
  const preemption = rotated.actions.find((action) => action.type === 'preemption_requested');
  assert.equal(preemption.copilotId, amsterdam.copilotId);
  assert.equal(preemption.waitingCopilotId, paris.copilotId);
  assert.notEqual(preemption.waitingCopilotId, rotterdam.copilotId);
});

test('sibling waiters do not expire a quantum when no other parent is waiting', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const { service, repository } = createTestService({
    clock,
    config: testConfig({ leaseMs: 3600000 })
  });
  const amsterdam = await service.registerCopilot({
    country: 'NL', city: 'Amsterdam', keyword: 'gardening',
    completionConditions: { schedulingGroup: 'm09:42' }
  });
  await service.registerCopilot({
    country: 'NL', city: 'Rotterdam', keyword: 'gardening',
    completionConditions: { schedulingGroup: 'm09:42' }
  });
  await service.scheduler.tick(at(clock));
  clock.advance(600000 + 1);
  const extended = await service.scheduler.tick(at(clock));
  assert.equal(extended.actions.some((action) => action.type === 'preemption_requested'), false);
  assert.ok(extended.actions.some((action) => action.type === 'quantum_extended' && action.copilotId === amsterdam.copilotId));
  const lease = await repository.getActiveLeaseForCopilot(amsterdam.copilotId);
  assert.equal(lease.state, 'active');
});

test('a parent with many children cannot starve a parent with fewer children across turns', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const { service, repository } = createTestService({
    clock,
    config: testConfig({ leaseMs: 3600000 })
  });
  const manyA = await service.registerCopilot({
    country: 'NL', city: 'Amsterdam', keyword: 'service-a',
    completionConditions: { schedulingGroup: 'group-many' }
  });
  const manyB = await service.registerCopilot({
    country: 'NL', city: 'Rotterdam', keyword: 'service-b',
    completionConditions: { schedulingGroup: 'group-many' }
  });
  const manyC = await service.registerCopilot({
    country: 'NL', city: 'Utrecht', keyword: 'service-c',
    completionConditions: { schedulingGroup: 'group-many' }
  });
  const solo = await service.registerCopilot({
    country: 'FR', city: 'Lyon', keyword: 'service-d',
    completionConditions: { schedulingGroup: 'group-solo' }
  });

  // First turn goes to group-many (manyA) and actually starts discovery execution.
  await service.scheduler.tick(at(clock));
  const first = await repository.getActiveLeaseForCopilot(manyA.copilotId);
  assert.ok(first);
  await repository.markLeaseExecutionStarted({ leaseId: first.leaseId, quantumMs: 600000, now: at(clock) });

  // Even after a normal completion (no quantum_expired), group-solo must run next.
  clock.advance(60000);
  await repository.finalizeLease({
    leaseId: first.leaseId, copilotStatus: 'completed', reason: 'completed', now: at(clock)
  });
  await service.scheduler.tick(at(clock));
  const second = await repository.getActiveLeaseForCopilot(solo.copilotId);
  assert.ok(second, 'group-solo must not be starved by remaining children of group-many');
  await repository.markLeaseExecutionStarted({ leaseId: second.leaseId, quantumMs: 600000, now: at(clock) });

  // After group-solo finishes, group-many's next sibling (manyB) gets the turn in FIFO order.
  clock.advance(60000);
  await repository.finalizeLease({
    leaseId: second.leaseId, copilotStatus: 'completed', reason: 'completed', now: at(clock)
  });
  await service.scheduler.tick(at(clock));
  const third = await repository.getActiveLeaseForCopilot(manyB.copilotId);
  assert.ok(third);
  assert.notEqual(third.copilotId, manyC.copilotId);
});

test('preparation_yield yields the entire parent group when another group is waiting', async () => {
  const { pickFairEligible } = require('../src/scheduler');
  const groupById = new Map([
    ['child-a1', 'parent-a'],
    ['child-a2', 'parent-a'],
    ['child-b1', 'parent-b']
  ]);
  const eligible = [
    { copilotId: 'child-a1', position: 1, copilot: { status: 'paused', pauseReason: 'preparation_yield' } },
    { copilotId: 'child-a2', position: 2, copilot: { status: 'queued' } },
    { copilotId: 'child-b1', position: 3, copilot: { status: 'queued' } }
  ];
  const picked = pickFairEligible(eligible, groupById, new Set(), {
    lastServedAtByGroup: new Map([['parent-a', 100], ['parent-b', 100]])
  });
  assert.equal(picked.copilotId, 'child-b1');
});

test('retrying workloads do not starve newly eligible work and still run when alone', () => {
  const { pickFairEligible } = require('../src/scheduler');
  const groupById = new Map([
    ['retry-1', 'group-retry'],
    ['fresh-1', 'group-fresh']
  ]);
  const both = [
    { copilotId: 'retry-1', position: 1, copilot: { status: 'retrying' } },
    { copilotId: 'fresh-1', position: 2, copilot: { status: 'queued' } }
  ];
  assert.equal(pickFairEligible(both, groupById, new Set()).copilotId, 'fresh-1');

  const onlyRetry = [
    { copilotId: 'retry-1', position: 1, copilot: { status: 'retrying' } }
  ];
  assert.equal(pickFairEligible(onlyRetry, groupById, new Set()).copilotId, 'retry-1');

  // Continuous healthy arrivals served more recently must NOT starve an older eligible retry.
  const continuous = [
    { copilotId: 'retry-1', position: 1, copilot: { status: 'retrying' } },
    { copilotId: 'fresh-1', position: 2, copilot: { status: 'queued' } }
  ];
  assert.equal(
    pickFairEligible(continuous, groupById, new Set(), {
      lastServedAtByGroup: new Map([['group-retry', 100], ['group-fresh', 500]])
    }).copilotId,
    'retry-1'
  );
});

test('fairness ordering survives scheduler restart via persisted lease history', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const first = createTestService({
    clock,
    config: testConfig({ leaseMs: 3600000 })
  });
  const a = await first.service.registerCopilot({
    country: 'DE', city: 'Berlin', keyword: 'service-x',
    completionConditions: { schedulingGroup: 'parent-1' }
  });
  const b = await first.service.registerCopilot({
    country: 'IT', city: 'Milan', keyword: 'service-y',
    completionConditions: { schedulingGroup: 'parent-2' }
  });
  await first.service.scheduler.tick(at(clock));
  const leaseA = await first.repository.getActiveLeaseForCopilot(a.copilotId);
  clock.advance(30000);
  await first.repository.finalizeLease({
    leaseId: leaseA.leaseId, copilotStatus: 'paused', reason: 'user_pause', enqueue: true, now: at(clock)
  });

  // Simulate restart with a new scheduler instance sharing the same repository.
  const restarted = createTestService({
    clock,
    repository: first.repository,
    config: testConfig({ leaseMs: 3600000 })
  });
  await restarted.service.scheduler.tick(at(clock));
  const leaseB = await first.repository.getActiveLeaseForCopilot(b.copilotId);
  assert.ok(leaseB, 'never-served group must run before recently-served group after restart');
});

test('getLastServedByGroup queries persisted scheduling_leases history generically', async () => {
  const { CopilotSchedulerRepository } = require('../src/repository');
  let capturedSql = '';
  const repo = new CopilotSchedulerRepository({
    query: async (sql) => {
      capturedSql = sql;
      return {
        rows: [
          { scheduling_group: 'g1', last_served_at: '2026-01-01T00:05:00.000Z' },
          { scheduling_group: 'g2', last_served_at: '2026-01-01T00:01:00.000Z' }
        ]
      };
    }
  });
  const map = await repo.getLastServedByGroup();
  assert.match(capturedSql, /scheduling_leases/);
  assert.equal(map.get('g1'), Date.parse('2026-01-01T00:05:00.000Z'));
  assert.equal(map.get('g2'), Date.parse('2026-01-01T00:01:00.000Z'));
});

test('clients.redactSecrets strips bearer tokens and query credentials from diagnostic logs', () => {
  const { redactSecrets } = require('../src/clients');
  const raw = 'Authorization: Bearer secret-jwt-123 failed on /hook?api_key=abc999&token=xyz&ok=1';
  const cleaned = redactSecrets(raw);
  assert.equal(cleaned.includes('secret-jwt-123'), false);
  assert.equal(cleaned.includes('abc999'), false);
  assert.equal(cleaned.includes('xyz'), false);
  assert.match(cleaned, /Bearer \[redacted\]/);
  assert.match(cleaned, /api_key=\[redacted\]/);
  assert.match(cleaned, /ok=1/);
});

test('scheduler emits structured admission diagnostic log on lease acquisition', async () => {
  const logs = [];
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const { service } = createTestService({
    clock,
    config: testConfig({ leaseMs: 3600000 }),
    logger: { info: (fields, msg) => logs.push({ fields, msg }), warn: () => {}, error: () => {}, debug: () => {} }
  });
  const copilot = await service.registerCopilot({
    country: 'NL', city: 'Amsterdam', keyword: 'Bakery',
    completionConditions: { schedulingGroup: 'obs-parent' }
  });
  await service.scheduler.tick(at(clock));
  const admission = logs.find(entry => entry.fields?.operation === 'lease_acquired');
  assert.ok(admission);
  assert.equal(admission.fields.service, 'copilot-scheduler');
  assert.equal(admission.fields.eventCategory, 'scheduling');
  assert.equal(admission.fields.copilotId, copilot.copilotId);
  assert.equal(admission.fields.parentSchedulingGroup, 'obs-parent');
  assert.equal(admission.fields.previousStatus, 'queued');
  assert.equal(admission.fields.newStatus, 'running');
});
