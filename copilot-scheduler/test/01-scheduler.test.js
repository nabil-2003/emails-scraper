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

async function waitFor(predicate, timeoutMs = 1000) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const value = await predicate();
    if (value) return value;
    if (Date.now() > deadline) throw new Error('Timed out waiting for condition');
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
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

  const leaseA = await repository.getActiveLeaseForCopilot(a.copilotId);
  await repository.markLeaseExecutionStarted({ leaseId: leaseA.leaseId, quantumMs: 600000, now: at(clock) });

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

test('leases are renewed while owned and expired leases are quarantined in releasing state', async () => {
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
    action.leaseId === firstLease.leaseId && action.quarantined === true));
  const quarantined = await repository.getLease(firstLease.leaseId);
  assert.equal(quarantined.state, 'releasing');
  assert.equal(quarantined.releaseReason, 'lease_expired');
  assert.ok(quarantined.pausingStartedAt);
  const active = await repository.getActiveLeaseForCopilot(a.copilotId);
  assert.ok(active);
  assert.equal(active.leaseId, firstLease.leaseId);
  assert.equal(active.state, 'releasing');
  const copilot = await repository.getCopilot(a.copilotId);
  assert.equal(copilot.status, 'pausing');
  assert.equal(copilot.pauseReason, 'lease_expired');
  assert.equal((await service.getQueue()).total, 0);
  const anomalies = await service.listCopilotAnomalies(a.copilotId);
  assert.ok(anomalies.items.some((item) => item.code === 'LEASE_EXPIRED' &&
    item.details.quarantined === true));
  const counters = await repository.getCounters();
  assert.equal(counters.leases_expired, 1);
});

test('expired lease quarantine keeps the slot occupied and does not requeue or assign waiting work', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const { service, repository, ids, clientState } = createTestService({ clock });
  const a = await service.registerCopilot({ country: 'MA', keyword: 'dentist' });
  const now = at(clock);
  await repository.updateStage(a.copilotId, 'search_plan', {
    status: 'running', started: true, externalId: ids.plan, checkpoint: { planId: ids.plan }
  }, { now });
  await repository.updateStage(a.copilotId, 'coverage', {
    status: 'running', started: true, checkpoint: { coverageMode: 'm04_plan', planId: ids.plan }
  }, { now });
  const b = await service.registerCopilot({ country: 'MA', keyword: 'orthodontist' });

  await service.scheduler.tick(now);
  const lease = await repository.getActiveLeaseForCopilot(a.copilotId);
  assert.ok(lease);
  assert.equal(lease.state, 'active');
  clientState.worker = {
    status: 'running', active: true, planId: ids.plan,
    currentExecutionId: ids.execution, lastError: null
  };

  clock.advance(30001);
  const result = await service.scheduler.tick(at(clock));
  assert.ok(result.actions.some((action) => action.type === 'lease_expired_recovered' &&
    action.leaseId === lease.leaseId && action.quarantined === true));
  assert.ok(!result.actions.some((action) => action.type === 'lease_acquired'));
  const quarantined = await repository.getLease(lease.leaseId);
  assert.equal(quarantined.state, 'releasing');
  assert.equal(quarantined.releaseReason, 'lease_expired');
  assert.equal((await repository.getActiveLeaseForCopilot(a.copilotId)).leaseId, lease.leaseId);
  assert.equal((await repository.getCopilot(a.copilotId)).status, 'pausing');
  assert.equal(await repository.getActiveLeaseForCopilot(b.copilotId), null);
  const queue = await service.getQueue();
  assert.deepEqual(queue.items.map((item) => item.copilotId), [b.copilotId]);
  const blockedAcquire = await repository.acquireLease({
    leaseId: 'blocked-by-quarantine',
    slotKey: lease.slotKey,
    copilotId: b.copilotId,
    ownerId: service.ownerId,
    resources: {},
    leaseMs: 30000,
    quantumMs: 600000,
    reason: 'scheduled',
    now: at(clock)
  });
  assert.equal(blockedAcquire, null);
});

test('foreign Maps plan ownership keeps the expired lease quarantined without pause or release', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const { service, repository, ids, clientState, calls } = createTestService({ clock });
  const a = await service.registerCopilot({ country: 'MA', keyword: 'dentist' });
  const now = at(clock);
  await repository.updateStage(a.copilotId, 'search_plan', {
    status: 'running', started: true, externalId: ids.plan, checkpoint: { planId: ids.plan }
  }, { now });
  await repository.updateStage(a.copilotId, 'coverage', {
    status: 'running', started: true, checkpoint: { coverageMode: 'm04_plan', planId: ids.plan }
  }, { now });
  await service.scheduler.tick(now);
  const lease = await repository.getActiveLeaseForCopilot(a.copilotId);
  clientState.worker = {
    status: 'running', active: true, planId: '99999999-9999-4999-8999-999999999999',
    currentExecutionId: ids.execution, lastError: null
  };

  clock.advance(30001);
  await service.tick({ now: at(clock), reason: 'expired_foreign_worker' });
  const after = await repository.getLease(lease.leaseId);
  assert.equal(after.state, 'releasing');
  assert.equal(after.releaseReason, 'lease_expired');
  assert.equal((await repository.getActiveLeaseForCopilot(a.copilotId)).leaseId, lease.leaseId);
  const copilot = await repository.getCopilot(a.copilotId);
  assert.equal(copilot.status, 'pausing');
  assert.equal(calls.filter((call) => call.name === 'mapsWorker.pause').length, 0);
  assert.equal(calls.filter((call) => call.name === 'mapsWorker.release').length, 0);
  const anomalies = await service.listCopilotAnomalies(a.copilotId);
  assert.ok(anomalies.items.some((item) => item.code === 'WORKER_OWNERSHIP_UNVERIFIED'));
});

test('failed release confirmation keeps quarantine until confirmed release enables reassignment', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const ctx = createTestService({ clock });
  const { service, repository, ids, clientState, clients } = ctx;
  const a = await service.registerCopilot({ country: 'MA', keyword: 'dentist' });
  const now = at(clock);
  await repository.updateStage(a.copilotId, 'search_plan', {
    status: 'running', started: true, externalId: ids.plan, checkpoint: { planId: ids.plan }
  }, { now });
  await repository.updateStage(a.copilotId, 'coverage', {
    status: 'running', started: true, checkpoint: { coverageMode: 'm04_plan', planId: ids.plan }
  }, { now });
  const b = await service.registerCopilot({ country: 'MA', keyword: 'orthodontist' });
  await service.scheduler.tick(now);
  const lease = await repository.getActiveLeaseForCopilot(a.copilotId);
  assert.ok(lease);
  clientState.worker = {
    status: 'running', active: true, planId: ids.plan,
    currentExecutionId: ids.execution, lastError: null
  };

  let confirmRelease = false;
  const originalRelease = clients.mapsWorker.release;
  clients.mapsWorker.release = async (planId) => {
    if (confirmRelease) return originalRelease(planId);
    return JSON.parse(JSON.stringify(clientState.worker));
  };

  clock.advance(30001);
  await service.tick({ now: at(clock), reason: 'expired_release_unconfirmed' });
  const unconfirmed = await repository.getLease(lease.leaseId);
  assert.equal(unconfirmed.state, 'releasing');
  assert.equal(unconfirmed.releaseReason, 'lease_expired');
  assert.equal((await repository.getCopilot(a.copilotId)).status, 'pausing');
  assert.equal((await service.getQueue()).items.some((item) => item.copilotId === a.copilotId), false);
  assert.equal(await repository.getActiveLeaseForCopilot(b.copilotId), null);

  confirmRelease = true;
  await service.tick({ now: at(clock), reason: 'confirmed_release' });
  const released = await repository.getLease(lease.leaseId);
  assert.equal(released.state, 'released');
  assert.equal(released.releaseReason, 'lease_expired');
  const pausedA = await repository.getCopilot(a.copilotId);
  assert.equal(pausedA.status, 'paused');
  assert.equal(pausedA.pauseReason, 'lease_expired');
  assert.equal(await repository.getActiveLeaseForCopilot(a.copilotId), null);
  assert.equal(await repository.getActiveLeaseForCopilot(b.copilotId), null);
  const queued = await service.getQueue();
  assert.deepEqual(queued.items.map((item) => item.copilotId), [b.copilotId, a.copilotId]);

  const reassigned = await service.scheduler.tick(at(clock));
  assert.ok(reassigned.actions.some((action) => action.type === 'lease_acquired' &&
    action.copilotId === b.copilotId && action.slotKey === 'maps-worker-1'));
  const leaseB = await repository.getActiveLeaseForCopilot(b.copilotId);
  assert.ok(leaseB);
  assert.equal(leaseB.state, 'active');
  assert.equal(leaseB.slotKey, 'maps-worker-1');
  assert.equal(await repository.getActiveLeaseForCopilot(a.copilotId), null);
});

test('M04 unavailable during expired lease reconciliation keeps the slot quarantined', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const { service, repository, ids, clients } = createTestService({ clock });
  const a = await service.registerCopilot({ country: 'MA', keyword: 'dentist' });
  const now = at(clock);
  await repository.updateStage(a.copilotId, 'search_plan', {
    status: 'running', started: true, externalId: ids.plan, checkpoint: { planId: ids.plan }
  }, { now });
  await repository.updateStage(a.copilotId, 'coverage', {
    status: 'running', started: true, checkpoint: { coverageMode: 'm04_plan', planId: ids.plan }
  }, { now });
  await service.scheduler.tick(now);
  const lease = await repository.getActiveLeaseForCopilot(a.copilotId);
  clients.mapsWorker.status = async () => { throw new Error('maps worker unreachable'); };

  clock.advance(30001);
  await service.tick({ now: at(clock), reason: 'worker_unavailable' });
  const after = await repository.getLease(lease.leaseId);
  assert.equal(after.state, 'releasing');
  assert.equal(after.releaseReason, 'lease_expired');
  assert.equal((await repository.getCopilot(a.copilotId)).status, 'pausing');
  assert.equal((await service.getQueue()).total, 0);
});

test('a new authorized leader recovers a quarantined expired release after restart', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const repository = createMemoryRepository({ clock });
  const ctxA = createTestService({
    clock,
    repository,
    config: testConfig({ ownerId: 'owner-a', leaseMs: 30000, leaderLeaseMs: 10000 })
  });
  const serviceA = ctxA.service;
  const a = await serviceA.registerCopilot({ country: 'MA', keyword: 'dentist' });
  const now = at(clock);
  await repository.updateStage(a.copilotId, 'search_plan', {
    status: 'running', started: true, externalId: ctxA.ids.plan,
    checkpoint: { planId: ctxA.ids.plan }
  }, { now });
  await repository.updateStage(a.copilotId, 'coverage', {
    status: 'running', started: true,
    checkpoint: { coverageMode: 'm04_plan', planId: ctxA.ids.plan }
  }, { now });
  await serviceA.scheduler.tick(now);
  const lease = await repository.getActiveLeaseForCopilot(a.copilotId);
  assert.equal(lease.ownerId, 'owner-a');
  ctxA.clientState.worker = {
    status: 'paused', active: true, planId: ctxA.ids.plan,
    currentExecutionId: ctxA.ids.execution, lastError: null
  };

  clock.advance(30001);
  const recovered = await serviceA.scheduler.tick(at(clock));
  assert.ok(recovered.actions.some((action) => action.type === 'lease_expired_recovered' &&
    action.leaseId === lease.leaseId && action.quarantined === true));
  assert.equal((await repository.getLease(lease.leaseId)).state, 'releasing');
  assert.equal((await repository.getCopilot(a.copilotId)).status, 'pausing');

  // Simulate restart/leadership takeover while the persisted lease remains
  // quarantined in releasing state.
  await repository.releaseLeadership('copilot-scheduler', 'owner-a');
  const ctxB = createTestService({
    clock,
    repository,
    clients: ctxA.clients,
    config: testConfig({ ownerId: 'owner-b', leaseMs: 30000, leaderLeaseMs: 10000 })
  });
  await ctxB.service.tick({ now: at(clock), reason: 'restart_takeover' });

  const released = await repository.getLease(lease.leaseId);
  assert.equal(released.state, 'released');
  assert.equal(released.releaseReason, 'lease_expired');
  const paused = await repository.getCopilot(a.copilotId);
  assert.equal(paused.status, 'paused');
  assert.equal(paused.pauseReason, 'lease_expired');
  assert.equal(await repository.getActiveLeaseForCopilot(a.copilotId), null);
  assert.ok(ctxA.calls.some((call) => call.name === 'mapsWorker.release' &&
    call.args[0] === ctxA.ids.plan));
  const leadership = await repository.getLeadership();
  assert.equal(leadership.ownerId, 'owner-b');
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

test('independent heartbeat keeps lease, leadership, and quantum alive during a pipeline advance longer than leaseMs', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const { service, repository } = createTestService({
    clock,
    config: testConfig({
      leaseMs: 30000,
      pollIntervalMs: 60000,
      leaseRenewIntervalMs: 5
    })
  });
  const a = await service.registerCopilot({
    country: 'MA', city: 'Casablanca', keyword: 'dentist'
  });

  let releaseAdvance;
  let enterAdvance;
  const entered = new Promise((resolve) => { enterAdvance = resolve; });
  const originalAdvance = service.pipeline.advance.bind(service.pipeline);
  let pipelineCompleted = false;
  service.pipeline.advance = async (args) => {
    if (!args?.enrichmentOnly) {
      enterAdvance();
      await new Promise((resolve) => { releaseAdvance = resolve; });
      pipelineCompleted = true;
      return { status: 'running', stage: 'coverage' };
    }
    return originalAdvance(args);
  };

  await service.start();
  await entered;
  const initial = await repository.getActiveLeaseForCopilot(a.copilotId);
  assert.ok(initial);
  const initialLeaseExpiry = new Date(initial.leaseExpiresAt).getTime();
  const quantumStartedAt = new Date(initial.quantumStartedAt).getTime();
  const quantumExpiresAt = new Date(initial.quantumExpiresAt).getTime();
  const startedAt = clock.now().getTime();

  for (const elapsedMs of [20000, 40000, 60000]) {
    clock.advance(20000);
    await waitFor(async () => {
      const lease = await repository.getLease(initial.leaseId);
      if (!lease) return false;
      const renewedAt = lease.renewedAt ? new Date(lease.renewedAt).getTime() : 0;
      return renewedAt >= startedAt + elapsedMs &&
        new Date(lease.leaseExpiresAt).getTime() > clock.now().getTime();
    });
  }

  const refreshed = await repository.getLease(initial.leaseId);
  assert.equal(refreshed.state, 'active');
  assert.ok(new Date(refreshed.leaseExpiresAt).getTime() > initialLeaseExpiry);
  assert.equal(new Date(refreshed.leaseExpiresAt).getTime(), clock.now().getTime() + 30000);
  assert.equal(new Date(refreshed.quantumStartedAt).getTime(), quantumStartedAt);
  assert.equal(new Date(refreshed.quantumExpiresAt).getTime(), quantumExpiresAt);
  assert.equal(pipelineCompleted, false);
  assert.equal(service.stats.ticks, 0);
  const leadership = await repository.getLeadership();
  assert.ok(new Date(leadership.expiresAt).getTime() > clock.now().getTime());

  releaseAdvance();
  await waitFor(() => service.stats.ticks >= 1);
  await service.stop();
});

test('heartbeat never renews an expired scheduling lease', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const { service, repository } = createTestService({
    clock,
    config: testConfig({ leaseMs: 30000, leaderLeaseMs: 60000 })
  });
  const a = await service.registerCopilot({
    country: 'MA', city: 'Casablanca', keyword: 'dentist'
  });
  await service.scheduler.tick(at(clock));
  const lease = await repository.getActiveLeaseForCopilot(a.copilotId);
  const expiry = new Date(lease.leaseExpiresAt).getTime();

  clock.advance(30001);
  const heartbeat = await service.heartbeat();
  assert.equal(heartbeat.leader, true);
  assert.equal(heartbeat.renewedLeases.length, 0);
  const after = await repository.getLease(lease.leaseId);
  assert.equal(after.state, 'active');
  assert.equal(new Date(after.leaseExpiresAt).getTime(), expiry);
  assert.equal(new Date(after.renewedAt).getTime(), new Date(lease.renewedAt).getTime());
  assert.equal(await repository.renewLease({
    leaseId: lease.leaseId,
    ownerId: service.ownerId,
    leaseMs: 30000,
    now: clock.now()
  }), null);
});

test('heartbeat does not renew leases after leadership is lost to another scheduler', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const repository = createMemoryRepository({ clock });
  const ownerA = createTestService({
    clock,
    repository,
    config: testConfig({ ownerId: 'owner-a', leaseMs: 30000, leaderLeaseMs: 10000 })
  }).service;
  const ownerB = createTestService({
    clock,
    repository,
    config: testConfig({ ownerId: 'owner-b', leaseMs: 30000, leaderLeaseMs: 10000 })
  }).service;
  const a = await ownerA.registerCopilot({
    country: 'MA', city: 'Casablanca', keyword: 'dentist'
  });
  await ownerA.scheduler.tick(at(clock));
  const lease = await repository.getActiveLeaseForCopilot(a.copilotId);
  assert.equal(lease.ownerId, 'owner-a');
  const expiry = new Date(lease.leaseExpiresAt).getTime();

  clock.advance(11000);
  await ownerB.scheduler.tick(at(clock));
  assert.equal((await repository.getLeadership()).ownerId, 'owner-b');

  const staleHeartbeat = await ownerA.heartbeat();
  assert.equal(staleHeartbeat.leader, false);
  assert.equal(staleHeartbeat.renewedLeases.length, 0);
  const afterStale = await repository.getLease(lease.leaseId);
  assert.equal(afterStale.ownerId, 'owner-a');
  assert.equal(new Date(afterStale.leaseExpiresAt).getTime(), expiry);

  const authorizedHeartbeat = await ownerB.heartbeat();
  assert.equal(authorizedHeartbeat.leader, true);
  assert.equal(authorizedHeartbeat.renewedLeases.length, 0);
  const afterAuthorized = await repository.getLease(lease.leaseId);
  assert.equal(new Date(afterAuthorized.leaseExpiresAt).getTime(), expiry);
});

test('heartbeat timer does not overlap and stops before shutdown releases leadership', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const { service, repository } = createTestService({
    clock,
    config: testConfig({
      leaseMs: 30000,
      pollIntervalMs: 60000,
      leaseRenewIntervalMs: 5
    })
  });
  await service.scheduler.tick(at(clock));
  const originalRenewHeartbeat = repository.renewHeartbeat.bind(repository);
  let calls = 0;
  let releaseHeartbeat;
  repository.renewHeartbeat = (args) => {
    calls += 1;
    return new Promise((resolve) => {
      releaseHeartbeat = () => resolve(originalRenewHeartbeat(args));
    });
  };

  await service.start();
  await waitFor(() => calls > 0);
  const overlapping = service.heartbeat();
  await new Promise((resolve) => setTimeout(resolve, 25));
  assert.equal(calls, 1);

  const stopping = service.stop();
  assert.equal(service.stats.running, false);
  releaseHeartbeat();
  await stopping;
  await overlapping;

  clock.advance(30000);
  await new Promise((resolve) => setTimeout(resolve, 25));
  assert.equal(calls, 1);
  const leadership = await repository.getLeadership();
  assert.ok(new Date(leadership.expiresAt).getTime() <= clock.now().getTime());
});
