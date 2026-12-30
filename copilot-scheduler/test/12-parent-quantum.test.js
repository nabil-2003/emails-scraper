'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { createTestService, createFixedClock, testConfig } = require('./helpers');

test('sibling lease inherits the active parent quantum', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const c = createTestService({ clock, config: testConfig({ leaseMs: 3600000, quantumMs: 600000 }) });
  const a = await c.service.registerCopilot({ country: 'NL', keyword: 'Gardening', completionConditions: { schedulingGroup: 'parent' } });
  const b = await c.service.registerCopilot({ country: 'NL', keyword: 'Dentist', completionConditions: { schedulingGroup: 'parent' } });
  const other = await c.service.registerCopilot({ country: 'FR', keyword: 'Hotel', completionConditions: { schedulingGroup: 'other' } });
  await c.service.scheduler.tick(clock.now());
  const first = await c.repository.getActiveLeaseForCopilot(a.copilotId);
  clock.advance(300000);
  await c.repository.finalizeLease({ leaseId: first.leaseId, copilotStatus: 'paused', reason: 'discovery_completed', now: clock.now() });
  await c.service.scheduler.tick(clock.now());
  const sibling = await c.repository.getActiveLeaseForCopilot(b.copilotId);
  assert.ok(sibling);
  assert.equal(new Date(sibling.quantumExpiresAt).getTime(), new Date(first.quantumExpiresAt).getTime());
  clock.advance(300001);
  const result = await c.service.scheduler.tick(clock.now());
  assert.ok(result.actions.some(x => x.type === 'preemption_requested' && x.copilotId === b.copilotId && x.waitingCopilotId === other.copilotId));
});

test('planning wait does not consume the 600-second Maps execution quantum', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const c = createTestService({ clock, config: testConfig({ leaseMs: 3600000, quantumMs: 600000 }) });
  const a = await c.service.registerCopilot({ country: 'NL', keyword: 'Gardening',
    completionConditions: { schedulingGroup: 'parent' } });
  const b = await c.service.registerCopilot({ country: 'FR', keyword: 'Hotel',
    completionConditions: { schedulingGroup: 'other' } });
  await c.service.scheduler.tick(clock.now());
  const admitted = await c.repository.getActiveLeaseForCopilot(a.copilotId);
  clock.advance(300000);
  const started = await c.repository.markLeaseExecutionStarted({ leaseId: admitted.leaseId,
    quantumMs: 600000, now: clock.now() });
  assert.equal(new Date(started.quantumExpiresAt).getTime() - clock.now().getTime(), 600000);
  assert.equal(started.resources.executionStartedAt, clock.now().toISOString());
  clock.advance(300001);
  const stillRunning = await c.service.scheduler.tick(clock.now());
  assert.ok(!stillRunning.actions.some(x => x.type === 'preemption_requested'));
  clock.advance(300000);
  const expired = await c.service.scheduler.tick(clock.now());
  assert.ok(expired.actions.some(x => x.type === 'preemption_requested' &&
    x.copilotId === a.copilotId && x.waitingCopilotId === b.copilotId));
  await c.repository.finalizeLease({ leaseId: admitted.leaseId, copilotStatus: 'paused',
    reason: 'round_robin_quantum_expired', now: clock.now() });
  const progress = await c.repository.getCopilot(a.copilotId);
  assert.equal(progress.cumulativeDiscoveryMs, 600001);
});

test('pipeline arms execution quantum only when the owned Maps plan is executing', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const c = createTestService({ clock, config: testConfig({ leaseMs: 3600000, quantumMs: 600000 }) });
  const a = await c.service.registerCopilot({ country: 'MA', city: 'Casablanca', keyword: 'dentist' });
  await c.service.tick({ now: clock.now(), reason: 'planning' });
  const initial = await c.repository.getActiveLeaseForCopilot(a.copilotId);
  assert.equal(initial.resources.executionStartedAt, undefined);
  clock.advance(120000);
  c.clientState.worker = { status: 'running', active: true, planId: c.ids.plan,
    currentExecutionId: c.ids.execution, lastError: null };
  await c.service.tick({ now: clock.now(), reason: 'maps_executing' });
  const executing = await c.repository.getActiveLeaseForCopilot(a.copilotId);
  assert.equal(executing.resources.executionStartedAt, clock.now().toISOString());
  assert.equal(new Date(executing.quantumExpiresAt).getTime() - clock.now().getTime(), 600000);
  clock.advance(60000);
  await c.service.tick({ now: clock.now(), reason: 'still_executing' });
  const unchanged = await c.repository.getActiveLeaseForCopilot(a.copilotId);
  assert.equal(new Date(unchanged.quantumStartedAt).getTime(),
    new Date(executing.quantumStartedAt).getTime());
});

test('preparation exceeding quantum yields Maps slot without consuming execution budget', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const c = createTestService({ clock, config: testConfig({ leaseMs: 3600000, quantumMs: 600000 }) });
  const a = await c.service.registerCopilot({ country: 'PT', keyword: 'Bakery',
    completionConditions: { schedulingGroup: 'group-a' } });
  const b = await c.service.registerCopilot({ country: 'ES', keyword: 'Bakery',
    completionConditions: { schedulingGroup: 'group-b' } });
  await c.service.scheduler.tick(clock.now());
  const first = await c.repository.getActiveLeaseForCopilot(a.copilotId);
  await c.repository.markLeasePreparing({ leaseId: first.leaseId, stage: 'search_plan', now: clock.now() });

  // Preparation lasts longer than the 600s quantum while group-b waits.
  clock.advance(700000);
  const yieldTick = await c.service.scheduler.tick(clock.now());
  assert.ok(yieldTick.actions.some(x => x.type === 'preparation_yield_requested' &&
    x.copilotId === a.copilotId && x.waitingCopilotId === b.copilotId));
  assert.ok(!yieldTick.actions.some(x => x.type === 'preemption_requested'));

  const finalized = await c.repository.finalizeLease({
    leaseId: first.leaseId, copilotStatus: 'paused', reason: 'preparation_yield', enqueue: true, now: clock.now()
  });
  assert.equal(finalized.copilot.cumulativeDiscoveryMs, 0);
  assert.equal(finalized.lease.resources.remainingQuantumMs, 600000);
  assert.equal(finalized.lease.resources.executionElapsedMs, 0);

  // When group-a acquires again later, it still has its full 600s execution budget.
  await c.repository.finalizeLease({
    leaseId: (await c.repository.getActiveLeaseForCopilot(b.copilotId))?.leaseId || 'none',
    copilotStatus: 'paused', reason: 'done', now: clock.now()
  });
  await c.service.scheduler.tick(clock.now());
  const resumed = await c.repository.getActiveLeaseForCopilot(b.copilotId);
  await c.repository.finalizeLease({
    leaseId: resumed.leaseId, copilotStatus: 'completed', reason: 'done', now: clock.now()
  });
  await c.service.scheduler.tick(clock.now());
  const retryA = await c.repository.getActiveLeaseForCopilot(a.copilotId);
  assert.equal(retryA.resources.remainingQuantumMs, 600000);
  assert.equal(retryA.resources.executionStartedAt, undefined);
});

test('partially consumed parent budget is preserved across sibling pause and scheduler restart', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const c = createTestService({ clock, config: testConfig({ leaseMs: 3600000, quantumMs: 600000 }) });
  const a = await c.service.registerCopilot({ country: 'DE', keyword: 'Clinic',
    completionConditions: { schedulingGroup: 'parent-x' } });
  const b = await c.service.registerCopilot({ country: 'DE', keyword: 'Optician',
    completionConditions: { schedulingGroup: 'parent-x' } });
  await c.service.scheduler.tick(clock.now());
  const leaseA = await c.repository.getActiveLeaseForCopilot(a.copilotId);

  // 120s preparation, then 250s actual execution -> 350s remaining.
  clock.advance(120000);
  await c.repository.markLeaseExecutionStarted({ leaseId: leaseA.leaseId, quantumMs: 600000, now: clock.now() });
  clock.advance(250000);
  const doneA = await c.repository.finalizeLease({
    leaseId: leaseA.leaseId, copilotStatus: 'completed', reason: 'completed', now: clock.now()
  });
  assert.equal(doneA.copilot.cumulativeDiscoveryMs, 250000);
  assert.equal(doneA.lease.resources.remainingQuantumMs, 350000);

  // Pause/idle gap of 500s (simulating restart or waiting behind another parent).
  clock.advance(500000);
  await c.service.scheduler.tick(clock.now());
  const leaseB = await c.repository.getActiveLeaseForCopilot(b.copilotId);
  assert.ok(leaseB);
  assert.equal(leaseB.resources.remainingQuantumMs, 350000);
  assert.equal(leaseB.resources.executionStartedAt, undefined);

  // Sibling spends 90s preparing: remaining budget must NOT shrink.
  clock.advance(90000);
  const startedB = await c.repository.markLeaseExecutionStarted({ leaseId: leaseB.leaseId, quantumMs: 600000, now: clock.now() });
  assert.equal(startedB.resources.preparationDurationMs, 90000);
  assert.equal(startedB.resources.quantumBudgetMs, 350000);
  assert.equal(new Date(startedB.quantumExpiresAt).getTime() - clock.now().getTime(), 350000);

  // Repeated markLeaseExecutionStarted is idempotent.
  clock.advance(10000);
  const duplicate = await c.repository.markLeaseExecutionStarted({ leaseId: leaseB.leaseId, quantumMs: 600000, now: clock.now() });
  assert.equal(duplicate, null);
});

test('delayed worker startup stays in preparation without triggering quantum expiration', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const c = createTestService({ clock, config: testConfig({ leaseMs: 3600000, quantumMs: 600000 }) });
  const a = await c.service.registerCopilot({ country: 'IT', city: 'Rome', keyword: 'dentist' });
  await c.service.tick({ now: clock.now(), reason: 'planning' });
  const initial = await c.repository.getActiveLeaseForCopilot(a.copilotId);
  assert.equal(initial.resources.executionStartedAt, undefined);

  // Worker has no execution ID yet even after 200s -> still in preparation.
  clock.advance(200000);
  c.clientState.worker = { status: 'starting', active: false, planId: c.ids.plan,
    currentExecutionId: null, lastError: null };
  await c.service.tick({ now: clock.now(), reason: 'worker_starting' });
  const preparing = await c.repository.getActiveLeaseForCopilot(a.copilotId);
  assert.equal(preparing.resources.phase, 'preparation');
  assert.equal(preparing.resources.executionStartedAt, undefined);

  // No other group waiting: preparation lasting beyond 600s does NOT expire.
  clock.advance(500000);
  const tick = await c.service.scheduler.tick(clock.now());
  assert.ok(!tick.actions.some(x => x.type === 'preemption_requested'));
  assert.ok(!tick.actions.some(x => x.type === 'quantum_extended'));
});
