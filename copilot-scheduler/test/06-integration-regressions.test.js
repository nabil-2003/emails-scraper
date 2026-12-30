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

async function detailWaveFixture() {
  const c = await fixture();
  const now = c.clock.now();
  c.clientState.coverage.city_data = { plans: { Dentists: c.ids.plan } };
  c.clientState.businesses = [{ businessId: c.ids.business1 }];
  c.clients.deduplication.listBusinesses = async ({ limit, offset }) => ({
    total: 1, items: c.clientState.businesses.slice(offset, offset + limit)
  });
  let metrics = { completed: 0, pending: 0, running: 0, retrying: 0, blocked: 0, failed: 0 };
  c.clients.mapsWorker.detailMetrics = async (planId) => {
    assert.equal(planId, c.ids.plan);
    return { ...metrics };
  };
  for (const name of ['geographic', 'search_plan']) {
    await c.repository.updateStage(c.copilot.copilotId, name, { status: 'completed', externalId: c.ids.plan }, { now });
  }
  await c.repository.updateStage(c.copilot.copilotId, 'coverage', {
    status: 'completed', externalId: c.ids.coverage,
    checkpoint: { coverageMode: 'm05', coverageId: c.ids.coverage, coverageMetrics: { businesses: 0 } }
  }, { now });
  return { ...c, now, get metrics() { return metrics; }, set metrics(value) { metrics = value; } };
}

test('same business count with completed detail work starts an M06 wave', async () => {
  const c = await detailWaveFixture();
  c.metrics = { completed: 1, pending: 0, running: 0, retrying: 0, blocked: 0, failed: 0 };
  await c.pipeline.advance({ copilotId: c.copilot.copilotId, enrichmentOnly: true, now: c.now });
  assert.equal(c.clientState.dedupJobs.size, 1);
  assert.equal((await c.repository.getStage(c.copilot.copilotId, 'deduplication')).checkpoint.activeDetails, 1);
});

test('unchanged detail counters do not start an additional M06 wave', async () => {
  const c = await detailWaveFixture();
  c.metrics = { completed: 1, pending: 0, running: 0, retrying: 0, blocked: 0, failed: 0 };
  await c.pipeline.advance({ copilotId: c.copilot.copilotId, enrichmentOnly: true, now: c.now });
  const job = [...c.clientState.dedupJobs.values()][0];
  job.status = 'completed';
  await c.pipeline.advance({ copilotId: c.copilot.copilotId, enrichmentOnly: true, now: c.now });
  await c.pipeline.advance({ copilotId: c.copilot.copilotId, enrichmentOnly: true, now: c.now });
  assert.equal(c.clientState.dedupJobs.size, 1);
});

test('detail updates during an active M06 wave start a subsequent wave', async () => {
  const c = await detailWaveFixture();
  c.metrics = { completed: 1, pending: 0, running: 0, retrying: 0, blocked: 0, failed: 0 };
  await c.pipeline.advance({ copilotId: c.copilot.copilotId, enrichmentOnly: true, now: c.now });
  const first = [...c.clientState.dedupJobs.values()][0];
  c.metrics = { completed: 2, pending: 0, running: 0, retrying: 0, blocked: 0, failed: 0 };
  first.status = 'completed';
  await c.pipeline.advance({ copilotId: c.copilot.copilotId, enrichmentOnly: true, now: c.now });
  await c.pipeline.advance({ copilotId: c.copilot.copilotId, enrichmentOnly: true, now: c.now });
  assert.equal(c.clientState.dedupJobs.size, 2);
});

test('pending detail tasks prevent M06 completion', async () => {
  const c = await detailWaveFixture();
  await c.repository.updateStage(c.copilot.copilotId, 'deduplication', {
    status: 'running', started: true, checkpoint: { completedWaves: 1, processedInput: 0, processedDetails: 0 }
  }, { now: c.now });
  c.metrics = { completed: 0, pending: 1, running: 0, retrying: 0, blocked: 0, failed: 0 };
  await c.pipeline.advance({ copilotId: c.copilot.copilotId, enrichmentOnly: true, now: c.now });
  assert.notEqual((await c.repository.getStage(c.copilot.copilotId, 'deduplication')).status, 'completed');
});

async function extractionIdentityFixture() {
  const c = await detailWaveFixture();
  c.clientState.businesses[0].websiteUrlPrimary = 'https://first.example/';
  c.metrics = { completed: 0, pending: 1, running: 0, retrying: 0, blocked: 0, failed: 0 };
  await c.pipeline.advance({ copilotId: c.copilot.copilotId, enrichmentOnly: true, now: c.now });
  assert.equal(c.clientState.extractionJobs.size, 1);
  return c;
}

test('changed website redispatches a processed business and preserves the M07 request contract', async () => {
  const c = await extractionIdentityFixture();
  [...c.clientState.extractionJobs.values()][0].status = 'completed';
  await c.pipeline.advance({ copilotId: c.copilot.copilotId, enrichmentOnly: true, now: c.now });
  c.clientState.businesses[0].websiteUrlPrimary = 'https://second.example/';
  await c.pipeline.advance({ copilotId: c.copilot.copilotId, enrichmentOnly: true, now: c.now });
  assert.equal(c.clientState.extractionJobs.size, 2);
  const requests = c.calls.filter(call => call.name === 'extractor.createJob');
  assert.equal(requests[0].args[0].memberIdentities, undefined);
  assert.equal(requests[1].args[0].memberIdentities, undefined);
  assert.notEqual(requests[0].args[0].idempotencyKey, requests[1].args[0].idempotencyKey);
});

test('unchanged website does not create another extraction batch', async () => {
  const c = await extractionIdentityFixture();
  [...c.clientState.extractionJobs.values()][0].status = 'completed';
  await c.pipeline.advance({ copilotId: c.copilot.copilotId, enrichmentOnly: true, now: c.now });
  await c.pipeline.advance({ copilotId: c.copilot.copilotId, enrichmentOnly: true, now: c.now });
  assert.equal(c.clientState.extractionJobs.size, 1);
});

test('website changed during an active extraction batch remains pending afterward', async () => {
  const c = await extractionIdentityFixture();
  c.clientState.businesses[0].websiteUrlPrimary = 'https://during.example/';
  await c.pipeline.advance({ copilotId: c.copilot.copilotId, enrichmentOnly: true, now: c.now });
  [...c.clientState.extractionJobs.values()][0].status = 'completed';
  await c.pipeline.advance({ copilotId: c.copilot.copilotId, enrichmentOnly: true, now: c.now });
  await c.pipeline.advance({ copilotId: c.copilot.copilotId, enrichmentOnly: true, now: c.now });
  assert.equal(c.clientState.extractionJobs.size, 2);
});

test('restart uses persisted extraction identities to redispatch a changed website', async () => {
  const c = await extractionIdentityFixture();
  [...c.clientState.extractionJobs.values()][0].status = 'completed';
  await c.pipeline.advance({ copilotId: c.copilot.copilotId, enrichmentOnly: true, now: c.now });
  c.clientState.businesses[0].websiteUrlPrimary = 'https://after-restart.example/';
  const restarted = createPipeline({ ...c, config: testConfig(),
    checkpoints: createCheckpointManager({ repository: c.repository }) });
  await restarted.advance({ copilotId: c.copilot.copilotId, enrichmentOnly: true, now: c.now });
  assert.equal(c.clientState.extractionJobs.size, 2);
});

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

test('M08 releases an orphan scheduled foreign plan and can reassign after confirmation', async () => {
  const c = await fixture();
  const now = c.clock.now();
  await c.repository.updateStage(c.copilot.copilotId, 'search_plan', {
    status: 'completed', externalId: c.ids.plan
  }, { now });
  c.clientState.worker = { active: true, planId: 'orphan-scheduled-plan', status: 'running' };
  c.repository.orphanedScheduledPlan = async planId => planId === 'orphan-scheduled-plan' ? 'other-copilot' : null;
  const lease = { leaseId: 'quarantined', releaseReason: 'worker_ownership_reconciliation' };
  assert.equal((await c.pipeline.handleReleasing(c.copilot, lease, now)).reason,
    'orphaned_scheduled_worker_releasing');
  assert.equal(c.calls.filter(call => call.name === 'mapsWorker.pause').length, 1);
  assert.equal((await c.pipeline.handleReleasing(c.copilot, lease, now)).reason,
    'orphaned_scheduled_worker_releasing');
  assert.equal(c.calls.filter(call => call.name === 'mapsWorker.release').length, 1);
  assert.equal((await c.pipeline.handleReleasing(c.copilot, lease, now)).status, 'finalized');
});

test('M08 preserves an unrelated standalone foreign plan during reconciliation', async () => {
  const c = await fixture();
  const now = c.clock.now();
  await c.repository.updateStage(c.copilot.copilotId, 'search_plan', {
    status: 'completed', externalId: c.ids.plan
  }, { now });
  c.clientState.worker = { active: true, planId: 'standalone-plan', status: 'running' };
  c.repository.orphanedScheduledPlan = async () => null;
  const result = await c.pipeline.handleReleasing(c.copilot,
    { leaseId: 'quarantined', releaseReason: 'worker_ownership_reconciliation' }, now);
  assert.equal(result.reason, 'worker_plan_foreign');
  assert.equal(c.calls.filter(call => ['mapsWorker.pause', 'mapsWorker.release'].includes(call.name)).length, 0);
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

test('M08 never classifies a Copilot own plan as an orphaned foreign plan during releasing', async () => {
  const c = await fixture();
  const now = c.clock.now();
  await c.repository.updateStage(c.copilot.copilotId, 'search_plan', {
    status: 'completed', externalId: c.ids.plan
  }, { now });
  await c.repository.updateStage(c.copilot.copilotId, 'coverage', {
    status: 'running', externalId: c.ids.coverage, checkpoint: { coverageMode: 'm05' }
  }, { now });
  // Simulate city_data.plans missing the planId while the search_plan stage owns it.
  c.clientState.coverage.city_data = { plans: {} };
  c.clientState.worker = { active: true, planId: c.ids.plan, status: 'running' };
  let orphanCalled = false;
  c.repository.orphanedScheduledPlan = async () => {
    orphanCalled = true;
    return c.copilot.copilotId;
  };
  const lease = { leaseId: 'own-release', releaseReason: 'round_robin_quantum_expired' };
  const result = await c.pipeline.handleReleasing(c.copilot, lease, now);
  assert.equal(orphanCalled, false);
  assert.equal(result.status, 'finalized');
  assert.equal(c.calls.filter(call => call.name === 'mapsWorker.pause').length, 1);
});

test('M08 passes excludeCopilotId and now to orphanedScheduledPlan and handles 409 conflicts safely', async () => {
  const c = await fixture();
  const now = c.clock.now();
  await c.repository.updateStage(c.copilot.copilotId, 'search_plan', {
    status: 'completed', externalId: c.ids.plan
  }, { now });
  c.clientState.worker = { active: false, planId: 'orphan-plan', status: 'paused' };
  let captured = null;
  c.repository.orphanedScheduledPlan = async (planId, opts) => {
    captured = { planId, opts };
    return 'other-copilot';
  };
  const { DependencyError } = require('../src/errors');
  c.clients.mapsWorker.release = async () => {
    throw new DependencyError('plan mismatch', {
      service: 'maps-worker', statusCode: 409, dependsOnCode: 'PLAN_MISMATCH'
    });
  };
  const lease = { leaseId: 'orphan-conflict', releaseReason: 'worker_ownership_reconciliation' };
  const result = await c.pipeline.handleReleasing(c.copilot, lease, now);
  assert.deepEqual(captured, {
    planId: 'orphan-plan',
    opts: { excludeCopilotId: c.copilot.copilotId, now }
  });
  assert.equal(result.reason, 'worker_plan_mismatch');
});

test('M08 orphanedScheduledPlan SQL protects releasing leases, matches checkpoints, and excludes caller', async () => {
  const { CopilotSchedulerRepository } = require('../src/repository');
  let capturedSql = '';
  let capturedParams = null;
  const repo = new CopilotSchedulerRepository({
    query: async (sql, params) => {
      capturedSql = sql;
      capturedParams = params;
      return { rows: [] };
    }
  });
  const now = new Date('2026-12-30T00:00:00Z');
  const result = await repo.orphanedScheduledPlan('plan-123', {
    excludeCopilotId: 'copilot-self',
    now
  });
  assert.equal(result, null);
  assert.match(capturedSql, /state IN \('active', 'releasing'\)/);
  assert.match(capturedSql, /checkpoint->>'planId'/);
  assert.match(capturedSql, /checkpoint->>'coverageId'/);
  assert.match(capturedSql, /s\.copilot_id <> \$2/);
  assert.match(capturedSql, /COALESCE\(\$3::timestamptz, NOW\(\)\)/);
  assert.deepEqual(capturedParams, ['plan-123', 'copilot-self', now]);
});

test('M08 startWorkerForPlan refuses to overwrite an inactive foreign plan and resumes own paused plan', async () => {
  const c = await fixture();
  const countryCopilot = { ...c.copilot, city: null };
  const now = c.clock.now();
  await c.repository.updateStage(countryCopilot.copilotId, 'search_plan', {
    status: 'completed', externalId: c.ids.plan
  }, { now });
  await c.pipeline.setWorkState(countryCopilot.copilotId, { needsResume: true }, now);
  const stages = Object.fromEntries((await c.repository.getStages(countryCopilot.copilotId)).map(s => [s.stage, s]));
  c.clientState.plan = { ...(c.clientState.plan || {}), status: 'running', pendingJobs: 1, runningJobs: 0, failedJobs: 0 };
  c.clientState.worker = { active: false, planId: 'other-plan', status: 'paused' };
  await assert.rejects(
    c.pipeline.performResume(countryCopilot, stages, now),
    error => error.dependsOnCode === 'WORKER_BUSY'
  );
  assert.equal(c.calls.filter(call => call.name === 'mapsWorker.start').length, 0);

  c.clientState.worker = { active: false, planId: c.ids.plan, status: 'paused' };
  let resumed = false;
  c.clients.mapsWorker.resume = async () => {
    resumed = true;
    c.clientState.worker = { active: true, planId: c.ids.plan, status: 'running' };
    return c.clientState.worker;
  };
  await c.pipeline.performResume(countryCopilot, stages, now);
  assert.equal(resumed, true);
  assert.equal(c.calls.filter(call => call.name === 'mapsWorker.start').length, 0);
});
