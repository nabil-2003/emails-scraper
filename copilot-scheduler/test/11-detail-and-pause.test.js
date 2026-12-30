'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { createTestService } = require('./helpers');

async function fixture() {
  const c = createTestService();
  const copilot = await c.service.registerCopilot({ country: 'MA', city: 'Casablanca', keyword: 'Dentist' });
  for (const stage of ['geographic', 'search_plan', 'coverage']) {
    await c.repository.updateStage(copilot.copilotId, stage, { status: 'completed',
      externalId: stage === 'coverage' ? c.ids.coverage : c.ids.plan,
      checkpoint: stage === 'coverage' ? { coverageMode: 'm05' } : {} }, { now: c.clock.now() });
  }
  await c.repository.updateCopilot(copilot.copilotId, { status: 'running' }, { now: c.clock.now() });
  c.clientState.businesses = [{ businessId: c.ids.business1 }];
  return { ...c, copilot, advance: () => c.service.pipeline.advance({ copilotId: copilot.copilotId, enrichmentOnly: true, now: c.clock.now() }) };
}

test('isolated failed details retain diagnostics while successful businesses reach extraction', async () => {
  const c = await fixture();
  c.clients.mapsWorker.detailMetrics = async () => ({ completed: 29, failed: 1, pending: 0 });
  await c.advance();
  for (const job of c.clientState.dedupJobs.values()) job.status = 'completed';
  await c.advance();
  await c.advance();
  assert.equal((await c.repository.getStage(c.copilot.copilotId, 'deduplication')).status, 'completed_with_anomalies');
  assert.equal(c.clientState.extractionJobs.size, 1);
  assert.equal((await c.repository.listActiveBlockingConditions(c.copilot.copilotId)).length, 0);
  assert.equal(c.repository.state.anomalies.filter(a => a.code === 'DETAIL_TASKS_FAILED').length, 1);
});

test('provider-blocked detail queue still blocks with the correct M04 attribution', async () => {
  const c = await fixture();
  c.clients.mapsWorker.detailMetrics = async () => ({ blocked: 1 });
  const result = await c.advance();
  assert.equal(result.status, 'blocked');
  assert.equal(result.code, 'DETAIL_TASKS_BLOCKED');
  assert.match(result.message, /M04/);
});

test('pause without Maps lease stops every extraction batch even when its cursor is missing; resume reuses them', async () => {
  const c = await fixture();
  for (let i = 0; i < 2; i++) {
    const remote = await c.clients.extractor.createJob({ filters: { businessId: c.ids.business1 } });
    await c.repository.insertExternalJob({ copilotId: c.copilot.copilotId, stage: 'extraction', kind: 'm07.extraction_job',
      requestKey: `pause-batch-${i}`, requestPayload: { filters: { businessId: c.ids.business1 } }, externalId: remote.jobId,
      status: 'running', now: c.clock.now() });
  }
  const pausedPlans = [];
  c.clients.mapsWorker.pauseDetails = async ids => pausedPlans.push(...ids);
  await c.service.pauseCopilot(c.copilot.copilotId);
  assert.equal(c.calls.filter(x => x.name === 'extractor.pauseJob').length, 2);
  assert.ok(pausedPlans.includes(c.ids.plan));
  const before = c.calls.length;
  assert.equal((await c.advance()).status, 'paused');
  assert.equal(c.calls.length, before, 'paused advance must not contact downstream services');
  await c.service.resumeCopilot(c.copilot.copilotId);
  await c.advance();
  assert.equal(c.calls.filter(x => x.name === 'extractor.resumeJob').length, 2);
  assert.equal(c.clientState.extractionJobs.size, 2);
});

test('pause with a Maps lease requests external stops during the pause call', async () => {
  const c = createTestService();
  const copilot = await c.service.registerCopilot({ country: 'NL', keyword: 'Dentist' });
  await c.service.scheduler.tick(c.clock.now());
  const stops = [];
  c.service.pipeline.pauseExternalWork = async row => stops.push(row.copilotId);
  await c.service.pauseCopilot(copilot.copilotId);
  assert.deepEqual(stops, [copilot.copilotId]);
  assert.equal((await c.repository.getCopilot(copilot.copilotId)).userPaused, true);
});

test('pause racing an extraction submission pauses the returned job and preserves its ledger ID', async () => {
  const c = await fixture();
  await c.repository.updateStage(c.copilot.copilotId, 'deduplication', { status: 'completed' }, { now: c.clock.now() });
  let entered, finish;
  const started = new Promise(resolve => { entered = resolve; });
  const response = new Promise(resolve => { finish = resolve; });
  const create = c.clients.extractor.createJob;
  c.clients.extractor.createJob = async payload => { entered(); await response; return create(payload); };
  const advance = c.advance();
  await started;
  await c.service.pauseCopilot(c.copilot.copilotId);
  finish();
  assert.equal((await advance).status, 'paused');
  const jobs = await c.repository.listExternalJobs(c.copilot.copilotId, { stage: 'extraction' });
  assert.equal(jobs.total, 1);
  assert.ok(jobs.items[0].externalId);
  assert.equal(jobs.items[0].status, 'paused');
  assert.equal((await c.repository.getCopilot(c.copilot.copilotId)).userPaused, true);
  assert.equal(c.calls.filter(call => call.name === 'extractor.pauseJob').length, 1);
});

test('failed details do not hide pending details or permit premature deduplication completion', async () => {
  const c = await fixture();
  c.clients.mapsWorker.detailMetrics = async () => ({ failed: 1, pending: 2 });
  await c.advance();
  assert.equal((await c.repository.getStage(c.copilot.copilotId, 'deduplication')).status, 'running');
});

test('a stale coverage poll cannot resume Maps coverage after a concurrent user pause', async () => {
  const c = await fixture();
  await c.repository.updateStage(c.copilot.copilotId, 'coverage', { status: 'running' }, { now: c.clock.now() });
  let entered, finish;
  const started = new Promise(resolve => { entered = resolve; });
  const metrics = new Promise(resolve => { finish = resolve; });
  c.clients.coverage.metrics = async () => { entered(); return metrics; };
  const advance = c.service.pipeline.advance({ copilotId: c.copilot.copilotId, now: c.clock.now() });
  await started;
  await c.service.pauseCopilot(c.copilot.copilotId);
  finish({ businesses: 1 });
  assert.equal((await advance).status, 'paused');
  assert.equal(c.calls.filter(call => call.name === 'coverage.resume').length, 0);
});

test('slow detail cancellation cannot delay discovery pause and capacity release', async () => {
  const c = await fixture();
  c.clientState.worker = { active: true, status: 'running', planId: c.ids.plan };
  let finishDetails, discoveryPaused;
  const details = new Promise(resolve => { finishDetails = resolve; });
  const paused = new Promise(resolve => { discoveryPaused = resolve; });
  c.clients.mapsWorker.pauseDetails = async () => details;
  const pause = c.clients.mapsWorker.pause;
  c.clients.mapsWorker.pause = async () => { const result = await pause(); discoveryPaused(); return result; };
  const request = c.service.pauseCopilot(c.copilot.copilotId);
  try { await paused; } finally { finishDetails(); }
  await request;
  assert.ok(c.calls.some(call => call.name === 'mapsWorker.release'));
});

test('stopExternalWork never pauses or releases a Maps Worker plan owned by another Copilot', async () => {
  const c = await fixture();
  await c.repository.updateStage(c.copilot.copilotId, 'coverage', {
    status: 'running', externalId: c.ids.coverage, checkpoint: { coverageMode: 'm05' }
  }, { now: c.clock.now() });
  c.clientState.coverage.city_data = { plans: { Dentist: c.ids.plan } };
  c.clientState.worker = { active: true, status: 'running', planId: 'foreign-copilot-plan' };
  await c.service.pipeline.stopExternalWork(c.copilot, c.clock.now());
  assert.equal(c.calls.filter(call => ['mapsWorker.pause', 'mapsWorker.release'].includes(call.name)).length, 0);
});

test('pauseExternalWork persists needsResume checkpoint even when a downstream stop fails', async () => {
  const c = await fixture();
  await c.repository.updateStage(c.copilot.copilotId, 'coverage', {
    status: 'running', externalId: c.ids.coverage, checkpoint: { coverageMode: 'm05' }
  }, { now: c.clock.now() });
  c.clientState.coverage.city_data = { plans: { Dentist: c.ids.plan } };
  c.clients.coverage.pause = async () => { throw new Error('temporary coverage outage'); };
  await assert.rejects(
    c.service.pipeline.pauseExternalWork(c.copilot, c.clock.now()),
    /temporary coverage outage/
  );
  const work = await c.service.pipeline.getWorkState(c.copilot.copilotId);
  assert.equal(work.needsResume, true);
});

test('delayed pauseCopilot is idempotent while pausing and resumeCopilot rejects PAUSE_IN_PROGRESS', async () => {
  const c = createTestService();
  const copilot = await c.service.registerCopilot({ country: 'NL', keyword: 'Dentist' });
  await c.service.scheduler.tick(c.clock.now());
  const first = await c.service.pauseCopilot(copilot.copilotId);
  assert.equal(first.status, 'pausing');
  assert.equal(first.userPaused, true);
  const second = await c.service.pauseCopilot(copilot.copilotId);
  assert.equal(second.status, 'pausing');
  assert.equal(second.userPaused, true);
  await assert.rejects(
    c.service.resumeCopilot(copilot.copilotId),
    error => error.code === 'PAUSE_IN_PROGRESS'
  );
});

test('enrichment cycle never admits a Copilot while pausing', async () => {
  const c = await fixture();
  await c.repository.updateCopilot(c.copilot.copilotId, {
    status: 'pausing', userPaused: false
  }, { now: c.clock.now() });
  const before = c.calls.length;
  await c.service.enrich({ now: c.clock.now() });
  assert.equal(c.calls.length, before, 'enrichment cycle must not call downstream services while pausing');
  assert.equal((await c.repository.getCopilot(c.copilot.copilotId)).status, 'pausing');
});
