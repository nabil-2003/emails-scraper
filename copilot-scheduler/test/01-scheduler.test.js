'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const {
  createTestService,
  testConfig,
  createFixedClock,
  createMemoryRepository
} = require('./helpers');
const { loadConfig } = require('../src/config');

function at(clock) {
  return clock.now();
}

function longLeaseConfig(overrides = {}) {
  return testConfig({ leaseMs: 3600000, ...overrides });
}

test('registration is idempotent, durable, and appended to a persisted fair queue', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const repository = createMemoryRepository({ clock });
  const { service } = createTestService({ clock, repository });

  const first = await service.registerCopilot({
    country: 'ma', city: 'Casablanca', keyword: 'dentist', idempotencyKey: 'scope-1'
  });
  assert.equal(first.created, true);
  assert.equal(first.country, 'MA');
  assert.equal(first.status, 'queued');

  const duplicate = await service.registerCopilot({
    country: 'MA', city: 'Casablanca', keyword: 'dentist', idempotencyKey: 'scope-1'
  });
  assert.equal(duplicate.created, false);
  assert.equal(duplicate.copilotId, first.copilotId);

  const second = await service.registerCopilot({
    country: 'MA', city: 'Rabat', keyword: 'orthodontist', idempotencyKey: 'scope-2'
  });

  const queueBefore = await service.getQueue();
  assert.deepEqual(queueBefore.items.map((item) => item.copilotId), [first.copilotId, second.copilotId]);

  await service.tick({ now: at(clock), reason: 'test' });
  const running = await service.getCopilotDetail(first.copilotId);
  assert.equal(running.status, 'running');
  assert.ok(running.activeLease);
  assert.equal(running.activeLease.slotKey, 'maps-worker-1');

  // Recreating the service against the same authoritative repository keeps the
  // queue ordering and ownership state (no in-memory-only fairness state).
  const restarted = createTestService({ clock, repository, config: longLeaseConfig() });
  const queueAfter = await restarted.service.getQueue();
  assert.deepEqual(queueAfter.items.map((item) => item.copilotId), [second.copilotId]);
  const detail = await restarted.service.getCopilotDetail(first.copilotId);
  assert.equal(detail.status, 'running');
  assert.equal(detail.queuePosition, null);
});

test('round-robin extends the quantum without pausing when no eligible Copilot waits', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const { service, repository } = createTestService({ clock, config: longLeaseConfig() });
  const a = await service.registerCopilot({ country: 'MA', city: 'Casablanca', keyword: 'dentist' });
  await service.scheduler.tick(at(clock));
  const initial = await repository.getActiveLeaseForCopilot(a.copilotId);
  assert.equal(initial.state, 'active');

  clock.advance(600000 + 1);
  const b = await service.registerCopilot({ country: 'MA', city: 'Rabat', keyword: 'dentist' });
  await service.pauseCopilot(b.copilotId); // user-paused: not eligible for scheduling

  const result = await service.scheduler.tick(at(clock));
  assert.ok(result.actions.some((action) => action.type === 'quantum_extended' &&
    action.copilotId === a.copilotId));
  assert.ok(!result.actions.some((action) => action.type === 'preemption_requested'));

  const lease = await repository.getActiveLeaseForCopilot(a.copilotId);
  assert.equal(lease.leaseId, initial.leaseId);
  assert.equal(lease.state, 'active');
  assert.ok(new Date(lease.quantumExpiresAt).getTime() > new Date(initial.quantumExpiresAt).getTime());
  const events = await service.listCopilotEvents(a.copilotId);
  assert.ok(events.items.some((event) => event.eventType === 'copilot.quantum_extended'));
});

test('one M04 slot is enforced and a saturated slot requests cooperative preemption only after quantum expiry', async () => {
  assert.throws(
    () => loadConfig({ COPILOT_SCHEDULER_MAPS_WORKER_SLOTS: '2' }),
    /must be 1/
  );
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const { service, repository } = createTestService({ clock, config: longLeaseConfig() });
  const a = await service.registerCopilot({ country: 'MA', city: 'Casablanca', keyword: 'dentist' });
  await service.scheduler.tick(at(clock));

  clock.advance(600000 + 1);
  const b = await service.registerCopilot({ country: 'MA', city: 'Rabat', keyword: 'dentist' });
  const result = await service.scheduler.tick(at(clock));
  assert.ok(result.actions.some((action) => action.type === 'preemption_requested' &&
    action.copilotId === a.copilotId && action.waitingCopilotId === b.copilotId));

  const lease = await repository.getActiveLeaseForCopilot(a.copilotId);
  assert.equal(lease.state, 'releasing');
  const next = await repository.getCopilot(b.copilotId);
  assert.equal(next.status, 'queued');
});

test('a free compatible slot is used instead of preempting when multiple slots are configured', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const config = longLeaseConfig({
    mapsWorkerSlots: 2,
    dedupConcurrency: 2,
    extractionConcurrency: 2,
    browserCapacity: 2
  });
  const { service, repository } = createTestService({ clock, config });
  const a = await service.registerCopilot({ country: 'MA', city: 'Casablanca', keyword: 'dentist' });
  await service.scheduler.tick(at(clock));
  const leaseA = await repository.getActiveLeaseForCopilot(a.copilotId);
  assert.equal(leaseA.slotKey, 'maps-worker-1');

  clock.advance(600000 + 1);
  const b = await service.registerCopilot({ country: 'MA', city: 'Rabat', keyword: 'dentist' });
  const result = await service.scheduler.tick(at(clock));
  assert.ok(result.actions.some((action) => action.type === 'lease_acquired' &&
    action.copilotId === b.copilotId && action.slotKey === 'maps-worker-2'));

  const stillActiveA = await repository.getActiveLeaseForCopilot(a.copilotId);
  const leaseB = await repository.getActiveLeaseForCopilot(b.copilotId);
  assert.equal(stillActiveA.state, 'active');
  assert.equal(stillActiveA.slotKey, 'maps-worker-1');
  assert.equal(leaseB.state, 'active');
  assert.equal(leaseB.slotKey, 'maps-worker-2');
});

test('fair round-robin rotates a preempted Copilot to the tail and resumes in order after restart', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const repository = createMemoryRepository({ clock });
  const { service } = createTestService({ clock, repository, config: longLeaseConfig() });
  const a = await service.registerCopilot({ country: 'MA', city: 'Casablanca', keyword: 'dentist' });
  const b = await service.registerCopilot({ country: 'MA', city: 'Rabat', keyword: 'dentist' });
  const c = await service.registerCopilot({ country: 'MA', city: 'Fes', keyword: 'dentist' });

  await service.tick({ now: at(clock), reason: 'test' });
  let queue = await service.getQueue();
  assert.deepEqual(queue.items.map((item) => item.copilotId), [b.copilotId, c.copilotId]);

  clock.advance(600000 + 1);
  await service.tick({ now: at(clock), reason: 'round_robin' });

  const pausedA = await service.getCopilotDetail(a.copilotId);
  assert.equal(pausedA.status, 'paused');
  assert.equal(pausedA.userPaused, false);
  assert.equal(pausedA.pauseReason, 'round_robin_quantum_expired');
  assert.equal(pausedA.activeLease, null);
  const pauseCheckpoint = await repository.getCheckpoints(a.copilotId);
  assert.ok(pauseCheckpoint.some((cp) => cp.checkpointKey.startsWith('pause:') &&
    cp.cursor.workerReleased === true));

  queue = await service.getQueue();
  assert.deepEqual(queue.items.map((item) => item.copilotId), [b.copilotId, c.copilotId, a.copilotId]);
  assert.ok(queue.items[0].position < queue.items[1].position);
  assert.ok(queue.items[1].position < queue.items[2].position);

  const restarted = createTestService({ clock, repository, config: longLeaseConfig() });
  await restarted.service.tick({ now: at(clock), reason: 'restart' });
  const detailB = await restarted.service.getCopilotDetail(b.copilotId);
  assert.equal(detailB.status, 'running');
  assert.equal(detailB.activeLease.slotKey, 'maps-worker-1');
  const queueAfter = await restarted.service.getQueue();
  assert.deepEqual(queueAfter.items.map((item) => item.copilotId), [c.copilotId, a.copilotId]);
});

test('leases are renewed while owned and expired leases are recovered from persisted state', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const { service, repository } = createTestService({ clock });
  const a = await service.registerCopilot({ country: 'MA', city: 'Casablanca', keyword: 'dentist' });
  await service.scheduler.tick(at(clock));
  const firstLease = await repository.getActiveLeaseForCopilot(a.copilotId);
  const originalExpiry = new Date(firstLease.leaseExpiresAt).getTime();

  clock.advance(10000);
  await service.scheduler.tick(at(clock));
  const renewed = await repository.getLease(firstLease.leaseId);
  assert.equal(renewed.state, 'active');
  assert.ok(new Date(renewed.leaseExpiresAt).getTime() > originalExpiry);

  clock.advance(60000);
  const result = await service.scheduler.tick(at(clock));
  assert.ok(result.actions.some((action) => action.type === 'lease_expired_recovered' &&
    action.leaseId === firstLease.leaseId));
  const expired = await repository.getLease(firstLease.leaseId);
  assert.equal(expired.state, 'expired');
  const active = await repository.getActiveLeaseForCopilot(a.copilotId);
  assert.ok(active);
  assert.notEqual(active.leaseId, firstLease.leaseId);
  const anomalies = await service.listCopilotAnomalies(a.copilotId);
  assert.ok(anomalies.items.some((item) => item.code === 'LEASE_EXPIRED'));
  const counters = await repository.getCounters();
  assert.equal(counters.leases_expired, 1);
});

test('unconfirmed cooperative preemption times out with an anomaly while worker ownership stays quarantined', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const { service, repository } = createTestService({ clock, config: longLeaseConfig() });
  const a = await service.registerCopilot({ country: 'MA', city: 'Casablanca', keyword: 'dentist' });
  await service.scheduler.tick(at(clock));

  clock.advance(600000 + 1);
  const b = await service.registerCopilot({ country: 'MA', city: 'Rabat', keyword: 'dentist' });
  await service.scheduler.tick(at(clock));
  const releasingLease = await repository.getActiveLeaseForCopilot(a.copilotId);
  assert.equal(releasingLease.state, 'releasing');

  clock.advance(6000);
  const result = await service.scheduler.tick(at(clock));
  assert.ok(result.actions.some((action) => action.type === 'preemption_timeout_recovered' &&
    action.copilotId === a.copilotId &&
    action.pauseReason === 'round_robin_quantum_expired' &&
    action.timeoutReason === 'preemption_confirmation_timeout' &&
    action.quarantined === true));
  // A timeout is not proof that the worker released its slot. The waiter must
  // not be assigned the occupied/quarantined Maps worker.
  assert.ok(!result.actions.some((action) => action.type === 'lease_acquired' &&
    action.copilotId === b.copilotId));

  const detailA = await service.getCopilotDetail(a.copilotId);
  assert.equal(detailA.status, 'pausing');
  assert.equal(detailA.pauseReason, 'round_robin_quantum_expired');
  const leaseA = await repository.getActiveLeaseForCopilot(a.copilotId);
  assert.ok(leaseA);
  assert.equal(leaseA.leaseId, releasingLease.leaseId);
  assert.equal(leaseA.state, 'releasing');
  assert.equal(leaseA.slotKey, 'maps-worker-1');
  assert.equal((await repository.getLease(releasingLease.leaseId)).state, 'releasing');
  const anomalies = await service.listCopilotAnomalies(a.copilotId);
  assert.ok(anomalies.items.some((item) => item.code === 'PREEMPTION_TIMEOUT' &&
    item.details.timeoutReason === 'preemption_confirmation_timeout' &&
    item.details.originalPauseReason === 'round_robin_quantum_expired' &&
    item.details.workerReleaseConfirmed === false &&
    item.details.workerOwnershipPreserved === true));
  const timeoutCheckpoint = await repository.getCheckpoint(
    a.copilotId,
    `preemption-timeout:${releasingLease.leaseId}`
  );
  assert.equal(timeoutCheckpoint.cursor.originalPauseReason, 'round_robin_quantum_expired');
  assert.equal(timeoutCheckpoint.cursor.timeoutReason, 'preemption_confirmation_timeout');
  assert.equal(timeoutCheckpoint.cursor.workerReleaseConfirmed, false);
  const detailB = await service.getCopilotDetail(b.copilotId);
  assert.equal(detailB.status, 'queued');
  assert.equal(detailB.activeLease, null);
  const queue = await service.getQueue();
  assert.ok(queue.items.some((item) => item.copilotId === b.copilotId));
  const counters = await repository.getCounters();
  assert.equal(counters.preemption_timeouts, 1);

  // The timeout anomaly is recorded once; the slot remains quarantined on
  // subsequent ticks until cooperative release is actually confirmed.
  await service.scheduler.tick(at(clock));
  const anomaliesAfter = await service.listCopilotAnomalies(a.copilotId);
  assert.equal(anomaliesAfter.items.filter((item) => item.code === 'PREEMPTION_TIMEOUT').length, 1);
  assert.equal((await repository.getCounters()).preemption_timeouts, 1);
  const leaseAAfter = await repository.getActiveLeaseForCopilot(a.copilotId);
  assert.equal(leaseAAfter.leaseId, releasingLease.leaseId);
  assert.equal(leaseAAfter.state, 'releasing');
  const detailBAfter = await service.getCopilotDetail(b.copilotId);
  assert.equal(detailBAfter.status, 'queued');
  assert.equal(detailBAfter.activeLease, null);
});

test('memory pressure parks queued work in waiting_for_resources and schedules it once memory recovers', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  let freeRatio = 0.01;
  const resourceProvider = {
    freeMemoryRatio: () => freeRatio,
    loadAverage: () => [0.1, 0.1, 0.1],
    cpuCount: () => 4
  };
  const { service, repository } = createTestService({ clock, resourceProvider });
  const a = await service.registerCopilot({ country: 'MA', city: 'Casablanca', keyword: 'dentist' });

  const throttled = await service.scheduler.tick(at(clock));
  assert.ok(throttled.actions.some((action) => action.type === 'waiting_for_resources' &&
    action.copilotId === a.copilotId));
  const waiting = await repository.getCopilot(a.copilotId);
  assert.equal(waiting.status, 'waiting_for_resources');
  assert.equal(waiting.blockingReason.code, 'MEMORY_PRESSURE');
  assert.equal(await repository.getActiveLeaseForCopilot(a.copilotId), null);
  const queue = await repository.getQueue();
  assert.deepEqual(queue.map((entry) => entry.copilotId), [a.copilotId]);

  freeRatio = 0.6;
  const scheduled = await service.scheduler.tick(at(clock));
  assert.ok(scheduled.actions.some((action) => action.type === 'lease_acquired' &&
    action.copilotId === a.copilotId));
  const running = await service.getCopilotDetail(a.copilotId);
  assert.equal(running.status, 'running');
  assert.ok(running.activeLease);
  const counters = await repository.getCounters();
  assert.equal(counters.resource_waits, 1);
});
