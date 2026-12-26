'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { createTestService, createFixedClock } = require('./helpers');

function now(clock) {
  return clock.now();
}

test('queued Copilot lifecycle actions pause, resume, and cancel are idempotent and queue-consistent', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const { service, repository } = createTestService({ clock });
  const copilot = await service.registerCopilot({
    country: 'MA', city: 'Casablanca', keyword: 'dentist'
  });

  const paused = await service.pauseCopilot(copilot.copilotId);
  assert.equal(paused.accepted, true);
  assert.equal(paused.status, 'paused');
  assert.equal(paused.userPaused, true);
  assert.equal((await service.getQueue()).total, 0);
  assert.equal((await service.getCopilotDetail(copilot.copilotId)).queuePosition, null);
  const pausedAgain = await service.pauseCopilot(copilot.copilotId);
  assert.equal(pausedAgain.accepted, true);
  assert.equal(pausedAgain.status, 'paused');

  const resumed = await service.resumeCopilot(copilot.copilotId);
  assert.equal(resumed.accepted, true);
  assert.equal(resumed.status, 'queued');
  assert.equal(resumed.userPaused, false);
  const queue = await service.getQueue();
  assert.deepEqual(queue.items.map((item) => item.copilotId), [copilot.copilotId]);
  assert.equal((await service.getCopilotDetail(copilot.copilotId)).workState.needsResume, true);

  const cancelled = await service.cancelCopilot(copilot.copilotId);
  assert.equal(cancelled.accepted, true);
  assert.equal(cancelled.status, 'cancelled');
  assert.ok(cancelled.finishedAt);
  assert.equal((await service.getQueue()).total, 0);
  const cancelledAgain = await service.cancelCopilot(copilot.copilotId);
  assert.equal(cancelledAgain.accepted, true);
  assert.equal(cancelledAgain.status, 'cancelled');
  const counters = await repository.getCounters();
  assert.equal(counters.copilots_paused, 1);
  assert.equal(counters.copilots_resumed, 1);
  assert.equal(counters.copilots_cancelled, 1);
});

test('pausing an active Copilot performs cooperative worker release and resume continues from checkpoints', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const { service, repository, calls } = createTestService({ clock });
  const copilot = await service.registerCopilot({
    country: 'MA', city: 'Casablanca', keyword: 'dentist'
  });
  await service.tick({ now: now(clock), reason: 'test' });
  const before = await service.getCopilotDetail(copilot.copilotId);
  assert.equal(before.status, 'running');
  const oldLease = before.activeLease;
  assert.ok(oldLease);

  const pauseRequest = await service.pauseCopilot(copilot.copilotId);
  assert.equal(pauseRequest.accepted, true);
  assert.equal(pauseRequest.status, 'pausing');
  assert.equal(pauseRequest.userPaused, true);
  const releasing = await repository.getLease(oldLease.leaseId);
  assert.equal(releasing.state, 'releasing');
  assert.equal(releasing.releaseReason, 'user_pause');

  await service.tick({ now: now(clock), reason: 'cooperative_pause' });
  const paused = await service.getCopilotDetail(copilot.copilotId);
  assert.equal(paused.status, 'paused');
  assert.equal(paused.userPaused, true);
  assert.equal(paused.pauseReason, 'user_pause');
  assert.equal(paused.activeLease, null);
  const releasedLease = await repository.getLease(oldLease.leaseId);
  assert.equal(releasedLease.state, 'released');
  assert.equal(releasedLease.releaseReason, 'user_pause');
  assert.ok(calls.some((call) => call.name === 'planner.pausePlan' && call.args[0] === paused.stages.find((s) => s.stage === 'search_plan').externalId));
  const pauseCheckpoint = await repository.getCheckpoint(
    copilot.copilotId,
    `pause:${oldLease.leaseId}`
  );
  assert.equal(pauseCheckpoint.cursor.workerReleased, true);
  assert.equal(pauseCheckpoint.cursor.target, 'paused');
  assert.equal(pauseCheckpoint.cursor.pauseReason, 'user_pause');
  assert.equal((await service.getCopilotDetail(copilot.copilotId)).workState.needsResume, true);
  assert.equal((await service.getQueue()).total, 0);

  // A manually paused Copilot must not become automatically eligible on a
  // later scheduler tick; only an explicit user resume may requeue it.
  await service.tick({ now: now(clock), reason: 'idle_after_manual_pause' });
  const stillPaused = await service.getCopilotDetail(copilot.copilotId);
  assert.equal(stillPaused.status, 'paused');
  assert.equal(stillPaused.userPaused, true);
  assert.equal(stillPaused.pauseReason, 'user_pause');
  assert.equal(stillPaused.activeLease, null);
  assert.equal((await service.getQueue()).total, 0);

  const resumeRequest = await service.resumeCopilot(copilot.copilotId);
  assert.equal(resumeRequest.accepted, true);
  assert.equal(resumeRequest.status, 'queued');
  await service.tick({ now: now(clock), reason: 'resume' });
  const resumed = await service.getCopilotDetail(copilot.copilotId);
  assert.equal(resumed.status, 'running');
  assert.ok(resumed.activeLease);
  assert.notEqual(resumed.activeLease.leaseId, oldLease.leaseId);
  assert.ok(calls.some((call) => call.name === 'planner.resumePlan'));
  assert.equal(resumed.workState.needsResume, false);
  assert.equal(resumed.stages.find((stage) => stage.stage === 'search_plan').status, 'running');
});

test('cancelling an active Copilot moves the lease to releasing and finalizes it as cancelled after worker handoff', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const { service, repository, calls } = createTestService({ clock });
  const copilot = await service.registerCopilot({
    country: 'MA', city: 'Casablanca', keyword: 'dentist'
  });
  await service.tick({ now: now(clock), reason: 'test' });
  const active = await service.getCopilotDetail(copilot.copilotId);
  const leaseId = active.activeLease.leaseId;

  const request = await service.cancelCopilot(copilot.copilotId);
  assert.equal(request.accepted, true);
  assert.equal(request.cancelRequested, true);
  assert.equal(request.status, 'pausing');
  assert.equal((await repository.getLease(leaseId)).state, 'releasing');

  await service.tick({ now: now(clock), reason: 'cancel' });
  const cancelled = await service.getCopilotDetail(copilot.copilotId);
  assert.equal(cancelled.status, 'cancelled');
  assert.equal(cancelled.completionReason, 'cancelled_by_request');
  assert.equal(cancelled.activeLease, null);
  assert.ok(cancelled.finishedAt);
  const lease = await repository.getLease(leaseId);
  assert.equal(lease.state, 'released');
  assert.equal(lease.releaseReason, 'user_cancel');
  assert.ok(calls.some((call) => call.name === 'planner.pausePlan'));
  assert.equal((await service.getQueue()).total, 0);
});

test('external completion drains in-flight work and completes only when all stages are terminal and reconciled', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const { service, repository, clientState, ids } = createTestService({ clock });
  clientState.coverage.status = 'converged';
  const copilot = await service.registerCopilot({
    country: 'MA', city: 'Casablanca', keyword: 'dentist'
  });
  await service.tick({ now: now(clock), reason: 'test' });
  const active = await service.getCopilotDetail(copilot.copilotId);
  const leaseId = active.activeLease.leaseId;

  const requested = await service.completeCopilot(copilot.copilotId);
  assert.equal(requested.accepted, true);
  assert.equal(requested.status, 'draining');
  assert.equal(requested.externalCompletionRequested, true);
  assert.ok(requested.externalCompletionRequestedAt);
  assert.equal(requested.leaseId, leaseId);

  // Work remains (coverage/M06/M07 are not terminal), so draining must not complete.
  await service.tick({ now: now(clock), reason: 'drain' });
  let detail = await service.getCopilotDetail(copilot.copilotId);
  assert.equal(detail.status, 'draining');
  assert.equal(detail.completion.safe, false);
  assert.ok(detail.activeLease);

  // Simulate external pipeline stages finishing their remaining work.
  for (const stage of ['geographic', 'search_plan', 'coverage', 'deduplication', 'extraction']) {
    await repository.updateStage(copilot.copilotId, stage, {
      status: 'completed',
      completed: true,
      externalId: stage === 'search_plan' ? ids.plan : undefined
    }, { now: now(clock) });
  }
  await service.tick({ now: now(clock), reason: 'drain_complete' });
  detail = await service.getCopilotDetail(copilot.copilotId);
  assert.equal(detail.status, 'completed');
  assert.equal(detail.completionType, 'external');
  assert.equal(detail.completionReason, 'external_completion_drained');
  assert.equal(detail.activeLease, null);
  assert.equal(detail.completion.safe, true);
  assert.ok(detail.finishedAt);
  const completedAgain = await service.completeCopilot(copilot.copilotId);
  assert.equal(completedAgain.accepted, true);
  assert.equal(completedAgain.status, 'completed');
});

test('reconciliation recovers orphan running/pausing/paused/queued/retrying Copilots from persisted state', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const { service, repository } = createTestService({ clock });
  const base = { country: 'MA', city: 'Casablanca', keyword: 'dentist' };
  const ids = {
    running: 'orphan-running',
    pausing: 'orphan-pausing',
    pausedAuto: 'orphan-paused-auto',
    pausedUser: 'orphan-paused-user',
    queued: 'orphan-queued',
    retrying: 'orphan-retrying'
  };
  for (const copilotId of Object.values(ids)) {
    await service.registerCopilot({ ...base, copilotId });
    await repository.removeFromQueue(copilotId);
  }
  const retryAfter = new Date(clock.now().getTime() + 5000);
  await repository.updateCopilot(ids.running, { status: 'running', userPaused: false }, { now: now(clock) });
  await repository.updateCopilot(ids.pausing, {
    status: 'pausing', cancelRequested: true, userPaused: false
  }, { now: now(clock) });
  await repository.updateCopilot(ids.pausedAuto, {
    status: 'paused', userPaused: false, pauseReason: 'round_robin_quantum_expired'
  }, { now: now(clock) });
  await repository.updateCopilot(ids.pausedUser, {
    status: 'paused', userPaused: true, pauseReason: 'user_pause'
  }, { now: now(clock) });
  await repository.updateCopilot(ids.queued, { status: 'queued', userPaused: false }, { now: now(clock) });
  await repository.updateCopilot(ids.retrying, {
    status: 'retrying', userPaused: false, retryAfter
  }, { now: now(clock) });

  const result = await service.reconcile({ now: now(clock) });
  assert.equal(result.recoveredRunning, 1);
  assert.equal(result.recoveredPausing, 1);
  assert.equal(result.anomalies, 1);
  assert.equal(result.requeued, 4);

  const recovered = await service.getCopilotDetail(ids.running);
  assert.equal(recovered.status, 'paused');
  assert.equal(recovered.pauseReason, 'reconciled_missing_lease');
  assert.equal(recovered.workState.needsResume, true);
  const anomalies = await service.listCopilotAnomalies(ids.running);
  assert.ok(anomalies.items.some((item) => item.code === 'MISSING_ACTIVE_LEASE'));

  const cancelled = await service.getCopilotDetail(ids.pausing);
  assert.equal(cancelled.status, 'cancelled');
  assert.ok(cancelled.finishedAt);

  const queue = await service.getQueue();
  const queuedIds = queue.items.map((item) => item.copilotId);
  assert.deepEqual(queuedIds.sort(), [
    ids.pausedAuto, ids.queued, ids.retrying, ids.running
  ].sort());
  assert.ok(!queuedIds.includes(ids.pausedUser));
  assert.ok(!queuedIds.includes(ids.pausing));

  const pausedAuto = await repository.getCopilot(ids.pausedAuto);
  assert.equal(pausedAuto.pauseReason, 'round_robin_quantum_expired');
  const retrying = await repository.getCopilot(ids.retrying);
  assert.equal(new Date(retrying.retryAfter).getTime(), retryAfter.getTime());

  const outbox = await repository.listUnpublishedOutbox(100);
  assert.ok(outbox.filter((event) => event.eventType === 'copilot.recovered').length >= 5);
  const events = await repository.listEvents(ids.running, { limit: 100, offset: 0 });
  assert.ok(events.items.some((event) => event.eventType === 'copilot.reconciled'));
  assert.ok(events.items.some((event) => event.eventType === 'copilot.requeued'));
});

test('update rules honor active restrictions and only terminal Copilots can be deleted', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const { service } = createTestService({ clock });
  const copilot = await service.registerCopilot({
    country: 'MA', city: 'Casablanca', keyword: 'dentist'
  });
  const renamed = await service.updateCopilot(copilot.copilotId, { name: 'Casablanca Dentists' });
  assert.equal(renamed.name, 'Casablanca Dentists');
  const rekeyworded = await service.updateCopilot(copilot.copilotId, { keyword: 'orthodontist' });
  assert.equal(rekeyworded.keyword, 'orthodontist');

  await service.tick({ now: now(clock), reason: 'test' });
  await assert.rejects(
    () => service.updateCopilot(copilot.copilotId, { keyword: 'changed' }),
    (error) => error.code === 'COPILOT_ACTIVE' && error.statusCode === 409
  );
  await assert.rejects(
    () => service.deleteCopilot(copilot.copilotId),
    (error) => error.code === 'COPILOT_NOT_TERMINAL' && error.statusCode === 409
  );

  await service.cancelCopilot(copilot.copilotId);
  await service.tick({ now: now(clock), reason: 'cancel' });
  const cancelled = await service.getCopilotDetail(copilot.copilotId);
  assert.equal(cancelled.status, 'cancelled');
  await assert.rejects(
    () => service.updateCopilot(copilot.copilotId, { name: 'Nope' }),
    (error) => error.code === 'INVALID_COPILOT_STATE'
  );
  const deleted = await service.deleteCopilot(copilot.copilotId);
  assert.deepEqual(deleted, { copilotId: copilot.copilotId, deleted: true });
  await assert.rejects(
    () => service.getCopilotDetail(copilot.copilotId),
    (error) => error.code === 'COPILOT_NOT_FOUND' && error.statusCode === 404
  );
});
