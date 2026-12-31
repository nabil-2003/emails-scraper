'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { createTestService, createFixedClock } = require('./helpers');
const { createApp } = require('../src/app');

const scope = { country: 'MA', city: 'Casablanca', keyword: 'dentist',
  completionConditions: { schedulingGroup: 'm09:101' } };

test('quota completion endpoint removes a queued child and recovery never readmits it', async (t) => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const c = createTestService({ clock });
  const app = createApp({ service: c.service, logger: false });
  await app.ready();
  t.after(() => app.close());
  const child = await c.service.registerCopilot(scope);
  const invalid = await app.inject({ method: 'POST', url: `/copilots/${child.copilotId}/complete`,
    payload: { reason: '' } });
  assert.equal(invalid.statusCode, 400);
  assert.equal((await c.repository.getCopilot(child.copilotId)).status, 'queued');
  const response = await app.inject({ method: 'POST', url: `/copilots/${child.copilotId}/complete`,
    payload: { reason: 'quota_reached' } });
  assert.equal(response.statusCode, 200);
  assert.equal(response.json().status, 'completed');
  assert.equal(response.json().completionType, 'external');
  assert.equal(response.json().completionReason, 'quota_reached');
  assert.equal((await c.service.getQueue()).total, 0);
  await c.service.tick({ now: clock.now(), reason: 'after_quota_completion' });
  assert.equal((await c.service.getQueue()).total, 0);
  assert.equal((await c.repository.getActiveLeaseForCopilot(child.copilotId)), null);
  await assert.rejects(() => c.service.resumeCopilot(child.copilotId), /completed/);
});

test('quota completion removes every queued child of a parent when requested for each child', async () => {
  const c = createTestService();
  const first = await c.service.registerCopilot(scope);
  const second = await c.service.registerCopilot({ ...scope, city: 'Rabat' });
  await c.service.completeCopilot(first.copilotId, { reason: 'quota_reached' });
  await c.service.completeCopilot(second.copilotId, { reason: 'quota_reached' });
  assert.equal((await c.service.getQueue()).total, 0);
  await c.service.tick({ reason: 'after_parent_quota' });
  assert.equal((await c.service.getQueue()).total, 0);
  assert.equal((await c.repository.getCopilot(first.copilotId)).status, 'completed');
  assert.equal((await c.repository.getCopilot(second.copilotId)).status, 'completed');
});

test('quota completion without a Maps lease pauses durable enrichment jobs before marking completed', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const c = createTestService({ clock });
  const child = await c.service.registerCopilot(scope);
  const dedupId = 'dedup-quota-job';
  const extractionId = 'extract-quota-job';
  for (const [stage, kind, externalId] of [
    ['deduplication', 'm06.dedup_job', dedupId],
    ['extraction', 'm07.extraction_job', extractionId]
  ]) {
    await c.repository.insertExternalJob({ copilotId: child.copilotId, stage, kind,
      externalId, requestKey: `${stage}:quota`, status: 'running', now: clock.now() });
  }
  const completed = await c.service.completeCopilot(child.copilotId, { reason: 'quota_reached' });
  assert.equal(completed.status, 'completed');
  assert.ok(c.calls.some(call => call.name === 'deduplication.pauseJob' && call.args[0] === dedupId));
  assert.ok(c.calls.some(call => call.name === 'extractor.pauseJob' && call.args[0] === extractionId));
  assert.equal((await c.repository.listExternalJobs(child.copilotId, { stage: 'extraction' })).items[0].status, 'paused');
  assert.equal((await c.service.getQueue()).total, 0);
});

test('quota shutdown keeps a queued child out of admission while an extractor pause is pending', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const c = createTestService({ clock });
  const child = await c.service.registerCopilot(scope);
  await c.repository.insertExternalJob({ copilotId: child.copilotId, stage: 'extraction',
    kind: 'm07.extraction_job', externalId: 'slow-extraction', requestKey: 'extraction:slow',
    status: 'running', now: clock.now() });
  let signalPause;
  let finishPause;
  const pauseStarted = new Promise(resolve => { signalPause = resolve; });
  const pauseDone = new Promise(resolve => { finishPause = resolve; });
  c.clients.extractor.pauseJob = async () => {
    signalPause();
    await pauseDone;
    return { status: 'paused' };
  };
  const completing = c.service.completeCopilot(child.copilotId, { reason: 'quota_reached' });
  await pauseStarted;
  await c.service.tick({ now: clock.now(), reason: 'recovery_during_quota_stop' });
  assert.equal(await c.repository.getActiveLeaseForCopilot(child.copilotId), null);
  assert.equal((await c.repository.getCopilot(child.copilotId)).status, 'pausing');
  finishPause();
  assert.equal((await completing).status, 'completed');
  await c.service.tick({ now: clock.now(), reason: 'after_pending_pause' });
  assert.equal(await c.repository.getActiveLeaseForCopilot(child.copilotId), null);
});

test('failed extractor pause leaves quota completion retryable without readmission', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const c = createTestService({ clock });
  const child = await c.service.registerCopilot(scope);
  await c.repository.insertExternalJob({ copilotId: child.copilotId, stage: 'extraction',
    kind: 'm07.extraction_job', externalId: 'retry-extraction', requestKey: 'extraction:retry',
    status: 'running', now: clock.now() });
  const originalPause = c.clients.extractor.pauseJob;
  c.clients.extractor.pauseJob = async () => { throw new Error('extractor temporarily unavailable'); };
  await assert.rejects(() => c.service.completeCopilot(child.copilotId, { reason: 'quota_reached' }),
    /extractor temporarily unavailable/);
  assert.equal((await c.repository.getCopilot(child.copilotId)).status, 'pausing');
  await c.service.tick({ now: clock.now(), reason: 'failed_quota_stop' });
  assert.equal(await c.repository.getActiveLeaseForCopilot(child.copilotId), null);
  c.clients.extractor.pauseJob = originalPause;
  assert.equal((await c.service.completeCopilot(child.copilotId, { reason: 'quota_reached' })).status, 'completed');
});

test('active quota completion cooperatively releases ownership and records completed outcome', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const c = createTestService({ clock });
  const child = await c.service.registerCopilot(scope);
  await c.service.tick({ now: clock.now(), reason: 'initial' });
  const lease = await c.repository.getActiveLeaseForCopilot(child.copilotId);
  assert.equal(lease.state, 'active');
  c.clientState.worker = { status: 'running', active: true, planId: c.ids.plan,
    currentExecutionId: c.ids.execution, lastError: null };
  await c.repository.insertExternalJob({ copilotId: child.copilotId, stage: 'extraction',
    kind: 'm07.extraction_job', externalId: 'active-extraction', requestKey: 'extraction:active',
    status: 'running', now: clock.now() });
  const requested = await c.service.completeCopilot(child.copilotId, { reason: 'quota_reached' });
  assert.equal(requested.status, 'pausing');
  assert.equal((await c.repository.getLease(lease.leaseId)).state, 'releasing');
  await c.service.tick({ now: clock.now(), reason: 'quota_release' });
  const completed = await c.repository.getCopilot(child.copilotId);
  assert.equal(completed.status, 'completed');
  assert.equal(completed.completionType, 'external');
  assert.equal(completed.completionReason, 'quota_reached');
  assert.equal((await c.repository.getLease(lease.leaseId)).state, 'released');
  assert.ok(c.calls.some(call => call.name === 'mapsWorker.pause'));
  assert.ok(c.calls.some(call => call.name === 'mapsWorker.release' && call.args[0] === c.ids.plan));
  assert.ok(c.calls.some(call => call.name === 'extractor.pauseJob' && call.args[0] === 'active-extraction'));
  assert.equal(c.clientState.worker.active, false);
  assert.equal((await c.repository.getActiveLeaseForCopilot(child.copilotId)), null);
  assert.equal((await c.service.getQueue()).total, 0);
  const checkpoint = await c.repository.getCheckpoint(child.copilotId, `pause:${lease.leaseId}`);
  assert.equal(checkpoint.cursor.target, 'completed');
  assert.equal(checkpoint.cursor.workerReleased, true);
  const events = await c.repository.listEvents(child.copilotId);
  assert.ok(events.items.some(event => event.eventType === 'copilot.completed'));
  const outbox = await c.repository.listUnpublishedOutbox();
  assert.ok(outbox.some(event => event.copilotId === child.copilotId && event.eventType === 'copilot.completed'));
  await c.service.tick({ now: clock.now(), reason: 'after_quota_release' });
  assert.equal((await c.repository.getActiveLeaseForCopilot(child.copilotId)), null);
});

test('quota completion supersedes a pending round-robin release without readmitting the child', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const c = createTestService({ clock });
  const first = await c.service.registerCopilot(scope);
  const other = await c.service.registerCopilot({ country: 'FR', city: 'Paris', keyword: 'dentist' });
  await c.service.scheduler.tick(clock.now());
  const lease = await c.repository.getActiveLeaseForCopilot(first.copilotId);
  await c.repository.markLeaseExecutionStarted({ leaseId: lease.leaseId,
    quantumMs: 600000, now: clock.now() });
  clock.advance(600001);
  await c.service.scheduler.tick(clock.now());
  assert.equal((await c.repository.getLease(lease.leaseId)).state, 'releasing');
  const accepted = await c.service.completeCopilot(first.copilotId, { reason: 'quota_reached' });
  assert.equal(accepted.accepted, true);
  await c.service.tick({ now: clock.now(), reason: 'release_after_quota' });
  assert.equal((await c.repository.getCopilot(first.copilotId)).status, 'completed');
  assert.equal((await c.repository.getLease(lease.leaseId)).state, 'released');
  await c.service.scheduler.tick(clock.now());
  assert.ok(await c.repository.getActiveLeaseForCopilot(other.copilotId));
  assert.equal((await c.repository.getActiveLeaseForCopilot(first.copilotId)), null);
});
