'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { createTestService } = require('./helpers');
const { createPipeline } = require('../src/pipeline');
const { createCheckpointManager } = require('../src/checkpoints');
const { createResourceManager } = require('../src/resources');
const { testConfig } = require('./helpers');

async function fixture() {
  const ctx = createTestService();
  const copilot = await ctx.service.registerCopilot({ country: 'MA', city: 'Marrakech', keyword: 'Dentists' });
  const pipeline = createPipeline({ ...ctx, config: testConfig(),
    checkpoints: createCheckpointManager({ repository: ctx.repository }) });
  return { ...ctx, copilot, pipeline };
}

test('historical membership uses only M05 verified plans, paginates and is idempotent and isolated', async () => {
  const c = await fixture();
  c.clientState.coverage.city_data = { plans: { Dentists: c.ids.plan } };
  const rows = Array.from({ length: 1001 }, (_, i) => ({ businessId: `business-${i}` }));
  c.clients.deduplication.listBusinesses = async ({ coverageId, planId, limit, offset }) => {
    if (coverageId) return { total: 0, items: [] };
    assert.equal(planId, c.ids.plan);
    return { total: rows.length, items: rows.slice(offset, offset + limit) };
  };
  await c.pipeline.refreshBusinessMembers(c.copilot, c.ids.coverage, 'unverified-plan', c.clock.now());
  await c.pipeline.refreshBusinessMembers(c.copilot, c.ids.coverage, 'unverified-plan', c.clock.now());
  assert.equal(await c.repository.countBusinessMembers(c.copilot.copilotId), 1001);
  assert.equal(await c.repository.countBusinessMembers('another-copilot'), 0);
});

test('zero new observations still imports historical members and city extraction uses business scope', async () => {
  const c = await fixture();
  const now = c.clock.now();
  c.clientState.businesses = [{ businessId: c.ids.business1 }];
  c.clients.deduplication.listBusinesses = async ({ coverageId, planId, limit, offset }) => {
    if (coverageId) return { total: 0, items: [] };
    assert.equal(planId, c.ids.plan);
    return { total: 1, items: c.clientState.businesses.slice(offset, offset + limit) };
  };
  for (const name of ['geographic', 'search_plan']) {
    await c.repository.updateStage(c.copilot.copilotId, name, { status: 'completed', externalId: c.ids.plan }, { now });
  }
  await c.repository.updateStage(c.copilot.copilotId, 'coverage', {
    status: 'completed', externalId: c.ids.coverage,
    checkpoint: { coverageMode: 'm05', coverageId: c.ids.coverage, coverageMetrics: { businesses: 0 } }
  }, { now });
  const result = await c.pipeline.advance({ copilotId: c.copilot.copilotId, enrichmentOnly: true, now });
  assert.equal(result.status, 'running');
  assert.equal(c.clientState.dedupJobs.size, 0);
  assert.equal((await c.repository.listActiveRetries(c.copilot.copilotId)).length, 0);
  assert.equal(await c.repository.countBusinessMembers(c.copilot.copilotId), 1);
  const requests = c.calls.filter(call => call.name === 'extractor.createJob');
  assert.equal(requests.length, 1);
  assert.equal(requests[0].args[0].filters.businessId, c.ids.business1);
  assert.equal(requests[0].args[0].filters.sourceSessionId, undefined);
  await c.pipeline.advance({ copilotId: c.copilot.copilotId, enrichmentOnly: true, now });
  assert.equal(c.calls.filter(call => call.name === 'extractor.createJob').length, 1);
  assert.equal(c.calls.filter(call => call.name === 'mapsWorker.start' || call.name === 'coverage.resume').length, 0);
});

test('Maps allocation does not consume deduplication or extraction capacity', () => {
  const manager = createResourceManager({ config: testConfig({ mapsWorkerSlots: 2, browserCapacity: 2,
    dedupConcurrency: 1, extractionConcurrency: 1 }), resourceProvider: { freeMemoryRatio: () => 1 } });
  const available = manager.checkAvailability([{ state: 'active', slotKey: 'maps-worker-1',
    resources: { maps: 1, browser: 1, dedup: 0, extraction: 0 } }]);
  assert.equal(available.available, true);
  assert.equal(available.used.dedup, 0);
  assert.equal(available.used.extraction, 0);
});

test('Maps rotation releases discovery without pausing enrichment jobs', async () => {
  const c = await fixture();
  const now = c.clock.now();
  await c.repository.updateStage(c.copilot.copilotId, 'search_plan', {
    status: 'completed', externalId: c.ids.plan
  }, { now });
  await c.repository.updateStage(c.copilot.copilotId, 'coverage', {
    status: 'running', externalId: c.ids.coverage, checkpoint: { coverageMode: 'm05' }
  }, { now });
  c.clientState.coverage.city_data = { plans: { Dentists: c.ids.plan } };
  c.clientState.worker = { active: false, planId: null, status: 'idle' };
  // handleReleasing checkpoints before finalizing; a repository failure at finalization
  // must not affect the invariant that rotation never pauses M06/M07.
  c.repository.finalizeLease = async () => ({ lease: null });
  await c.pipeline.handleReleasing(c.copilot, {
    leaseId: 'rotation', releaseReason: 'round_robin_quantum_expired'
  }, now);
  assert.equal(c.calls.filter(call => ['deduplication.pauseJob', 'extractor.pauseJob'].includes(call.name)).length, 0);
  assert.equal(c.calls.filter(call => call.name === 'coverage.pause').length, 1);
  assert.equal(c.calls.filter(call => call.name === 'planner.pausePlan').length, 0);
});

test('legacy persisted Maps leases no longer reserve enrichment pools', () => {
  const manager = createResourceManager({ config: testConfig({ mapsWorkerSlots: 2, browserCapacity: 2 }),
    resourceProvider: { freeMemoryRatio: () => 1 } });
  assert.equal(manager.checkAvailability([{ state: 'active', slotKey: 'maps-worker-1',
    resources: { maps: 1, browser: 1, dedup: 1, extraction: 1 } }]).available, true);
});

test('inconsistent Maps ownership triggers reconciliation instead of blind heartbeat renewal', async () => {
  const c = await fixture();
  const now = c.clock.now();
  await c.service.tick({ now });
  await c.repository.updateStage(c.copilot.copilotId, 'coverage', {
    metrics: { runtimeBlocker: { code: 'WORKER_OWNED_BY_OTHER_PLAN' } }
  }, { now });
  const result = await c.service.tick({ now });
  assert.ok(result.actions.some(action => action.type === 'runtime_reconciliation_required'));
  const anomalies = await c.repository.listAnomalies(c.copilot.copilotId, { limit: 100, offset: 0 });
  assert.ok(anomalies.items.some(item => item.code === 'RUNTIME_STATE_INCONSISTENT'));
});
