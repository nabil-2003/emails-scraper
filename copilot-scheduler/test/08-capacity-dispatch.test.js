'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { createTestService, testConfig } = require('./helpers');
const { createPipeline } = require('../src/pipeline');
const { createCheckpointManager } = require('../src/checkpoints');

async function setup(capacity = 4) {
  const config = testConfig({
    extractionBatchSize: 2,
    extractionWorkerCapacity: capacity
  });
  const c = createTestService({ config });
  const copilot = await c.service.registerCopilot({ country: 'NL', city: 'Amsterdam', keyword: 'Dentists' });
  const pipeline = createPipeline({
    ...c,
    config,
    checkpoints: createCheckpointManager({ repository: c.repository })
  });
  for (const stage of ['geographic', 'search_plan', 'coverage', 'deduplication']) {
    await c.repository.updateStage(copilot.copilotId, stage, {
      status: 'completed',
      externalId: stage === 'coverage' ? c.ids.coverage : c.ids.plan,
      checkpoint: stage === 'coverage' ? { coverageMode: 'm05' } : {}
    }, { now: c.clock.now() });
  }
  return {
    ...c,
    copilot,
    pipeline,
    advance: () => pipeline.advance({ copilotId: copilot.copilotId, enrichmentOnly: true, now: c.clock.now() })
  };
}

test('a slow running batch does not block dispatch while worker slots are free', async () => {
  const c = await setup(4);
  c.clientState.businesses = [
    { businessId: 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa1', updatedAt: '2026-01-01T00:00:00.000Z' },
    { businessId: 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa2', updatedAt: '2026-01-01T00:00:00.000Z' },
    { businessId: 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa3', updatedAt: '2026-01-01T00:00:00.000Z' },
    { businessId: 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa4', updatedAt: '2026-01-01T00:00:00.000Z' }
  ];
  await c.advance();
  assert.equal(c.clientState.extractionJobs.size, 1);
  const [firstId, firstJob] = [...c.clientState.extractionJobs.entries()][0];
  firstJob.status = 'running';
  firstJob.metrics = {
    activeWebsiteWorkers: 1,
    availableWebsiteSlots: 3,
    websiteWorkerCapacity: 4,
    deferredWebsiteTasks: 1
  };
  await c.advance();
  assert.equal(c.clientState.extractionJobs.size, 2, 'a second batch must start while the slow job is still running');
  const payloads = c.calls.filter((call) => call.name === 'extractor.createJob').map((call) => call.args[0]);
  const seen = payloads.flatMap((body) => body.filters.businessIds || [body.filters.businessId]);
  assert.equal(new Set(seen).size, seen.length, 'businesses must not be dispatched twice');
  assert.equal(seen.length, 4);
  assert.ok(c.clientState.extractionJobs.has(firstId));
  const stage = await c.repository.getStage(c.copilot.copilotId, 'extraction');
  assert.ok((stage.checkpoint.activeJobIds || []).length >= 2);
  assert.equal(stage.metrics.activeBatches, 2);
});

test('completed batch members are not redispatched and leads are not duplicated', async () => {
  const c = await setup(4);
  const ids = [
    'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbb1',
    'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbb2'
  ];
  c.clientState.businesses = ids.map((businessId) => ({ businessId, updatedAt: '2026-01-01T00:00:00.000Z' }));
  await c.advance();
  const job = [...c.clientState.extractionJobs.values()][0];
  job.status = 'completed';
  job.metrics = { activeWebsiteWorkers: 0, availableWebsiteSlots: 4, websiteWorkerCapacity: 4 };
  c.clientState.leads = [{
    businessId: ids[0],
    preferredEmail: { emailId: c.ids.email1, email: 'a@example.test', validationStatus: 'domain_valid' }
  }];
  await c.advance();
  await c.advance();
  const seen = c.calls.filter((call) => call.name === 'extractor.createJob')
    .flatMap((call) => call.args[0].filters.businessIds || [call.args[0].filters.businessId]);
  assert.equal(seen.filter((id) => id === ids[0]).length, 1);
  assert.equal(await c.repository.countLeadMembers(c.copilot.copilotId), 1);
  const syncCalls = c.calls.filter((call) => call.name === 'deduplication.listBusinesses');
  assert.ok(syncCalls.some((call) => call.args[0].updatedSince), 'later member sync must be incremental');
});
