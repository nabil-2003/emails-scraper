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
