'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { createTestService, testConfig } = require('./helpers');
const { createPipeline } = require('../src/pipeline');
const { createCheckpointManager } = require('../src/checkpoints');
const { loadConfig } = require('../src/config');

async function setup(batchSize = 100) {
  const config = testConfig({ extractionBatchSize: batchSize });
  const c = createTestService({ config });
  const copilot = await c.service.registerCopilot({ country: 'MA', city: 'Marrakech', keyword: 'Dentists' });
  const pipeline = createPipeline({ ...c, config, checkpoints: createCheckpointManager({ repository: c.repository }) });
  for (const stage of ['geographic', 'search_plan', 'coverage', 'deduplication']) {
    await c.repository.updateStage(copilot.copilotId, stage, { status: 'completed',
      externalId: stage === 'coverage' ? c.ids.coverage : c.ids.plan,
      checkpoint: stage === 'coverage' ? { coverageMode: 'm05' } : {} }, { now: c.clock.now() });
  }
  return { ...c, copilot, pipeline,
    advance: () => pipeline.advance({ copilotId: copilot.copilotId, enrichmentOnly: true, now: c.clock.now() }) };
}

test('batch size defaults to 100; all members are processed without a total limit', async () => {
  assert.equal(loadConfig({}).extractionBatchSize, 100);
  const c = await setup();
  c.clientState.businesses = Array.from({ length: 101 }, (_, i) => ({ businessId: `member-${i}` }));
  await c.advance();
  const first = c.calls.find(call => call.name === 'extractor.createJob').args[0];
  assert.equal(first.filters.businessIds.length, 100);
  assert.equal(new Set(first.filters.businessIds).size, 100);
  assert.ok(first.filters.businessIds.every(id => c.clientState.businesses.some(b => b.businessId === id)));
  // Rebuild the pipeline from durable state, dropping its active cursor, as after a crash.
  await c.repository.updateStage(c.copilot.copilotId, 'extraction', { checkpoint: {} }, { now: c.clock.now() });
  await c.advance();
  assert.equal(c.clientState.extractionJobs.size, 1);
  for (const job of c.clientState.extractionJobs.values()) job.status = 'completed';
  await c.advance();
  // A new ID which sorts ahead of the previous batch must not be skipped.
  c.clientState.businesses.unshift({ businessId: '000-late-member' });
  await c.advance();
  const second = c.calls.filter(call => call.name === 'extractor.createJob')[1].args[0];
  assert.equal(second.filters.businessIds.length, 2);
  assert.ok(second.filters.businessIds.includes('000-late-member'));
  assert.ok(second.filters.businessIds.every(id => !first.filters.businessIds.includes(id)));
  for (const job of c.clientState.extractionJobs.values()) job.status = 'completed';
  await c.advance();
  await c.advance();
  const stage = await c.repository.getStage(c.copilot.copilotId, 'extraction');
  assert.equal(stage.status, 'completed');
  assert.equal(stage.metrics.completedBusinesses, 102);
  assert.equal(stage.metrics.pendingBusinesses, 0);
  assert.equal(stage.metrics.activeBatches, 0);
});

test('running legacy single-business job continues and leads refresh before it finishes', async () => {
  const c = await setup();
  c.clientState.businesses = [{ businessId: c.ids.business1 }];
  const requestPayload = { mode: 'incremental', filters: { businessId: c.ids.business1 } };
  const remote = await c.clients.extractor.createJob(requestPayload);
  const { job } = await c.repository.insertExternalJob({ copilotId: c.copilot.copilotId,
    stage: 'extraction', kind: 'm07.extraction_job', externalId: remote.jobId,
    requestKey: `extract:business:${c.ids.business1}`, status: 'running', requestPayload, now: c.clock.now() });
  await c.repository.updateStage(c.copilot.copilotId, 'extraction', { checkpoint: {
    activeJobId: job.externalJobId, activeBusinessId: c.ids.business1, businessOffset: 999
  } }, { now: c.clock.now() });
  c.clientState.leads = [{ businessId: c.ids.business1, preferredEmail: {
    emailId: c.ids.email1, email: 'contact@example.test', validationStatus: 'domain_valid' } },
    { businessId: 'unrelated', preferredEmail: { emailId: 'other', email: 'other@example.test' } }];
  await c.advance();
  assert.equal(c.clientState.extractionJobs.size, 1);
  assert.equal(await c.repository.countLeadMembers(c.copilot.copilotId), 1);
  c.clientState.extractionJobs.get(remote.jobId).status = 'completed';
  await c.advance();
  await c.advance();
  assert.equal(c.clientState.extractionJobs.size, 1);
  assert.equal((await c.repository.getStage(c.copilot.copilotId, 'extraction')).metrics.completedBusinesses, 1);
});

test('terminal discovery releases its slot before enrichment completes and another Copilot acquires it', async () => {
  const c = await setup();
  // Acquire a lease using the real scheduler before declaring discovery done.
  await c.repository.updateStage(c.copilot.copilotId, 'coverage', { status: 'pending' }, { now: c.clock.now() });
  await c.service.tick({ now: c.clock.now() });
  const lease = (await c.service.getCopilotDetail(c.copilot.copilotId)).activeLease;
  assert.ok(lease);
  await c.repository.updateStage(c.copilot.copilotId, 'coverage', { status: 'completed', externalId: c.ids.coverage,
    checkpoint: { coverageMode: 'm05' } }, { now: c.clock.now() });
  c.clientState.worker = { active: true, planId: c.ids.plan };
  assert.equal(await c.pipeline.releaseDiscovery(await c.repository.getCopilot(c.copilot.copilotId), lease, c.clock.now()), false);
  c.clientState.worker = { active: false, status: 'idle', planId: c.ids.plan };
  assert.equal(await c.pipeline.releaseDiscovery(await c.repository.getCopilot(c.copilot.copilotId), lease, c.clock.now()), true);
  assert.equal((await c.repository.getLease(lease.leaseId)).state, 'released');
  const next = await c.service.registerCopilot({ country: 'MA', city: 'Rabat', keyword: 'Dentists' });
  await c.service.tick({ now: c.clock.now() });
  assert.ok((await c.service.getCopilotDetail(next.copilotId)).activeLease);
  assert.equal(c.calls.filter(call => call.name === 'mapsWorker.start').length, 0);
});

test('enrichment without a Maps lease observes retry backoff and resumes the same batch', async () => {
  const c = await setup();
  c.clientState.businesses = [{ businessId: c.ids.business1 }];
  const original = c.clients.extractor.createJob;
  let submissions = 0;
  c.clients.extractor.createJob = async payload => {
    submissions++;
    if (submissions === 1) {
      throw Object.assign(new Error('temporary dependency failure'), { code: 'ECONNRESET' });
    }
    return original(payload);
  };
  await c.service.enrich({ now: c.clock.now() });
  assert.equal((await c.repository.getCopilot(c.copilot.copilotId)).status, 'retrying');
  await c.service.enrich({ now: c.clock.now() });
  assert.equal(submissions, 1);
  c.clock.advance(1001);
  await c.service.enrich({ now: c.clock.now() });
  assert.equal(submissions, 2);
  const ledger = await c.repository.listExternalJobs(c.copilot.copilotId, { stage: 'extraction' });
  assert.equal(ledger.total, 1);
  assert.ok(ledger.items[0].externalId);
  assert.equal((await c.repository.getCopilot(c.copilot.copilotId)).status, 'running');
  assert.equal((await c.service.getCopilotDetail(c.copilot.copilotId)).activeLease, null);
});

test('system-paused enrichment with terminal discovery resumes without another Maps search', async () => {
  const c = await setup();
  c.clientState.businesses = [{ businessId: c.ids.business1 }];
  await c.repository.updateCopilot(c.copilot.copilotId, {
    status: 'paused', userPaused: false, pauseReason: 'lease_expired'
  }, { now: c.clock.now() });
  await c.service.enrich({ now: c.clock.now() });
  assert.equal(c.clientState.extractionJobs.size, 1);
  assert.equal(c.calls.filter(call => call.name === 'mapsWorker.start').length, 0);
});

test('exhausted enrichment retries without a Maps lease become terminal', async () => {
  const c = await setup();
  c.clientState.businesses = [{ businessId: c.ids.business1 }];
  let requests = 0;
  c.clients.extractor.createJob = async () => {
    requests++;
    throw Object.assign(new Error('unavailable'), { code: 'ECONNRESET' });
  };
  for (let attempt = 0; attempt < 3; attempt++) {
    await c.service.enrich({ now: c.clock.now() });
    c.clock.advance(11000);
  }
  assert.equal((await c.repository.getCopilot(c.copilot.copilotId)).status, 'failed');
  await c.service.enrich({ now: c.clock.now() });
  assert.equal(requests, 3);
  assert.equal((await c.repository.listExternalJobs(c.copilot.copilotId, { stage: 'extraction' })).total, 1);
});
