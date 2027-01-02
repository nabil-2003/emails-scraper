'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { createService } = require('../src/service');
const { createRemoteClient } = require('../src/client');
const { createMockEmailCopilot } = require('../src/mock-backend');
const { createMemoryRepository } = require('./memory-repository');

function clockAt(start = '2026-01-01T00:00:00.000Z') {
  let current = new Date(start);
  return {
    now: () => new Date(current),
    advance(ms) { current = new Date(current.getTime() + ms); }
  };
}

function lead(id, overrides = {}) {
  return {
    businessId: `business-${id}`,
    emailId: `00000000-0000-4000-8000-${String(id).padStart(12, '0')}`,
    companyName: `Company ${id}`,
    email: `info${id}@example.nl`,
    ...overrides
  };
}

function createHarness({ copilots, apiKey = 'super-secret-key', extractor = null } = {}) {
  const time = clockAt();
  const repository = createMemoryRepository();
  const mock = createMockEmailCopilot({ apiKey, copilots, now: time.now });
  const config = {
    enabled: true,
    apiKey,
    baseUrl: 'http://mock.local',
    requestTimeoutMs: 1000,
    statusPollIntervalMs: 0,
    pollIntervalMs: 1000,
    deliveryBatchSize: 100,
    leadPageSize: 50,
    leadPagesPerTick: 10,
    retryBaseMs: 1000,
    retryMaxDelayMs: 60000,
    includeSocial: true,
    schedulerUrl: 'http://scheduler',
    extractorUrl: 'http://extractor'
  };
  const scheduler = {
    calls: { register: [], pause: [], resume: [] },
    copilots: new Map(),
    leads: new Map(),
    async registerCopilot(body) {
      this.calls.register.push(body);
      const existing = this.copilots.get(body.copilotId);
      if (existing) return { ...existing, created: false };
      const copilot = {
        copilotId: body.copilotId,
        country: body.country,
        city: body.city || null,
        status: 'queued',
        startedAt: null,
        finishedAt: null,
        completionConditions: body.completionConditions
      };
      this.copilots.set(body.copilotId, copilot);
      return { ...copilot, created: true };
    },
    async getCopilot(id) { return this.copilots.get(id) || null; },
    async listLeads(id, { limit = 50, afterEmailId = null } = {}) {
      const items = (this.leads.get(id) || [])
        .filter((item) => !afterEmailId || item.emailId > afterEmailId)
        .sort((a, b) => a.emailId.localeCompare(b.emailId));
      const page = items.slice(0, limit);
      return { items: page, total: items.length, nextAfterEmailId: page.at(-1)?.emailId || null };
    },
    async pauseCopilot(id) {
      this.calls.pause.push(id);
      const copilot = this.copilots.get(id);
      if (copilot) copilot.status = 'paused';
      return { accepted: true };
    },
    async resumeCopilot(id) {
      this.calls.resume.push(id);
      return { accepted: true };
    },
    start(id) {
      const copilot = this.copilots.get(id);
      copilot.status = 'running';
      copilot.startedAt = time.now().toISOString();
    },
    finish(id) {
      const copilot = this.copilots.get(id);
      copilot.status = 'completed';
      copilot.finishedAt = time.now().toISOString();
    }
  };
  const remote = createRemoteClient({ config, fetchImpl: mock.fetchImpl });
  const service = createService({
    repository, remote, scheduler, extractor, config, clock: time.now
  });
  return { service, repository, scheduler, remote, mock, time, config };
}

test('active and running copilots map to deterministic M08 children with one scheduling group', async () => {
  const harness = createHarness({
    copilots: [
      {
        id: 42,
        status: 'active',
        targetAudience: {
          searchQuery: 'Gardening',
          locations: [
            { country: 'France', city: 'Paris' },
            { country: 'Morocco', city: '' },
            { country: 'Netherlands', city: 'Amsterdam' }
          ]
        },
        subscription: { id: 7, planId: 'starter', limits: { emailsPerMonth: 1000 }, usage: { emailsRemaining: 875 } }
      },
      {
        id: 43,
        status: 'running',
        targetAudience: { searchQuery: 'accountants', country: 'Netherlands', city: 'Amsterdam', locations: ['Amsterdam'] },
        subscription: { id: 7, planId: 'starter', limits: { emailsPerMonth: 1000 }, usage: { emailsSent: 10 } }
      }
    ]
  });
  await harness.service.tick();
  const children = await harness.repository.listChildren();
  assert.equal(children.length, 4);
  assert.equal(new Set(children.filter((child) => child.externalId === '42').map((child) => child.schedulingGroup)).size, 1);
  assert.ok(harness.scheduler.calls.register.every((call) => call.completionConditions.schedulingGroup.startsWith('m09:')));
  const subscriptions = await harness.repository.listSubscriptions();
  assert.equal(subscriptions.length, 1);
  assert.deepEqual(subscriptions[0].externalIds.sort(), ['42', '43']);
  assert.equal(JSON.stringify(subscriptions).includes('super-secret-key'), false);
});

test('quota completion waits for an ambiguous earlier delivery acknowledgement', async () => {
  const harness = createHarness({ copilots: [{
    id: 77, status: 'active',
    targetAudience: { searchQuery: 'Dentists', country: 'Morocco', city: 'Rabat', locations: [] }
  }] });
  await harness.service.tick();
  const parent = harness.repository.state.externals.get('77');
  parent.quotaExhaustedAt = harness.time.now();
  harness.repository.state.batches.set('ambiguous-batch', {
    batchId: 'ambiguous-batch', externalId: '77', status: 'retry', attempt: 1,
    error: { category: 'ambiguous', ambiguous: true },
    nextAttemptAt: harness.time.now(), requestBody: { leads: [] }
  });
  await harness.service.tick();
  assert.equal((await harness.repository.getExternalCopilot('77')).completedAnnouncedAt, undefined);
  assert.equal(harness.mock.state.complete.length, 0);
  assert.equal(await harness.repository.countAmbiguousQuotaBatches('77'), 1);
});

test('unchanged M08 lead revision skips full M09 scans and a new revision resumes scanning', async () => {
  const harness = createHarness({ copilots: [{
    id: 78, status: 'active',
    targetAudience: { searchQuery: 'Dentists', country: 'Morocco', city: 'Rabat', locations: [] }
  }] });
  let revision = '0';
  let scans = 0;
  const listLeads = harness.scheduler.listLeads.bind(harness.scheduler);
  harness.scheduler.listLeads = async (...args) => { scans += 1; return listLeads(...args); };
  harness.scheduler.getLeadRevision = async () => ({ revision });
  await harness.service.tick();
  const firstScanCount = scans;
  assert.ok(firstScanCount > 0);
  await harness.service.tick();
  assert.equal(scans, firstScanCount, 'same committed revision must not scan the collection again');
  const childId = 'm09:78:MA:rabat';
  harness.scheduler.leads.set(childId, [lead(78)]);
  revision = '1';
  await harness.service.tick();
  assert.ok(scans > firstScanCount);
  assert.equal((await harness.repository.listCandidates('78')).length, 1);
  const afterChange = scans;
  await harness.service.tick();
  assert.equal(scans, afterChange);
});

test('more than 100 leads are delivered in batches and duplicate scopes are not sent twice', async () => {
  const harness = createHarness({
    copilots: [{
      id: 42,
      status: 'running',
      targetAudience: {
        searchQuery: 'Gardening',
        locations: [
          { country: 'NL', city: 'Amsterdam' },
          { country: 'NL', city: 'Rotterdam' }
        ]
      },
      subscription: { id: 7, planId: 'starter', limits: {}, usage: {} }
    }]
  });
  await harness.service.tick();
  const children = await harness.repository.listChildren('42');
  const amsterdam = children.find((child) => child.city === 'Amsterdam').m08CopilotId;
  const rotterdam = children.find((child) => child.city === 'Rotterdam').m08CopilotId;
  const leads = Array.from({ length: 101 }, (_, index) => lead(index + 1));
  harness.scheduler.leads.set(amsterdam, leads);
  harness.scheduler.leads.set(rotterdam, [lead(1, { companyName: 'Same business' })]);
  harness.scheduler.start(amsterdam);
  harness.scheduler.start(rotterdam);
  await harness.service.tick();
  await harness.service.tick();
  assert.equal((await harness.repository.listBatches('42')).length, 1);
  harness.time.advance(60000);
  await harness.service.tick();
  const candidates = await harness.repository.listCandidates('42');
  assert.equal(candidates.length, 101);
  const batches = await harness.repository.listBatches('42');
  assert.equal(batches.length, 2);
  assert.ok(batches.every((batch) => batch.status === 'acknowledged'));
  assert.equal(batches.reduce((sum, batch) => sum + batch.requestBody.leads.length, 0), 101);
  assert.equal(harness.mock.state.leads.reduce((sum, call) => sum + call.leads.length, 0), 101);
  const parent = await harness.repository.getExternalCopilot('42');
  assert.ok(parent.runningAnnouncedAt);
  assert.equal(parent.completedAnnouncedAt || null, null);
});

test('partial batch waits 60 seconds from the persisted oldest candidate across restart', async () => {
  const h = createHarness({ copilots: [{ id: 42, status: 'running',
    targetAudience: { searchQuery: 'Gardening', country: 'NL', locations: [] } }] });
  await h.service.tick();
  const child = (await h.repository.listChildren('42'))[0];
  h.scheduler.leads.set(child.m08CopilotId, [lead(1)]);
  h.scheduler.start(child.m08CopilotId);
  await h.service.tick();
  assert.equal((await h.repository.listBatches('42')).length, 0);
  h.time.advance(59999);
  await h.service.tick();
  assert.equal((await h.repository.listBatches('42')).length, 0);
  const restarted = createService({ repository: h.repository, remote: h.remote,
    scheduler: h.scheduler, config: h.config, clock: h.time.now });
  h.time.advance(1);
  await restarted.tick();
  assert.equal((await h.repository.listBatches('42')).length, 1);
});

test('finished children flush a partial batch immediately', async () => {
  const h = createHarness({ copilots: [{ id: 42, status: 'running',
    targetAudience: { searchQuery: 'Gardening', country: 'NL', locations: [] } }] });
  await h.service.tick();
  const child = (await h.repository.listChildren('42'))[0];
  h.scheduler.leads.set(child.m08CopilotId, [lead(1)]);
  h.scheduler.start(child.m08CopilotId);
  await h.service.tick();
  h.scheduler.finish(child.m08CopilotId);
  await h.service.tick();
  assert.equal((await h.repository.listBatches('42')).length, 1);
});

test('stopped parents do not flush and each active parent has its own timer', async () => {
  const h = createHarness({ copilots: [
    { id: 42, status: 'running', targetAudience: { searchQuery: 'Gardening', country: 'NL', locations: [] } },
    { id: 43, status: 'running', targetAudience: { searchQuery: 'Gardening', country: 'FR', locations: [] } }
  ] });
  await h.service.tick();
  const a = (await h.repository.listChildren('42'))[0];
  const b = (await h.repository.listChildren('43'))[0];
  h.scheduler.leads.set(a.m08CopilotId, [lead(1)]);
  h.scheduler.start(a.m08CopilotId);
  await h.service.tick();
  h.time.advance(30000);
  h.scheduler.leads.set(b.m08CopilotId, [lead(2)]);
  h.scheduler.start(b.m08CopilotId);
  await h.service.tick();
  h.mock.setStatus('42', 'stopped');
  h.time.advance(30000);
  await h.service.tick();
  assert.equal((await h.repository.listBatches('42')).length, 0);
  assert.equal((await h.repository.listBatches('43')).length, 0);
  h.time.advance(30000);
  await h.service.tick();
  assert.equal((await h.repository.listBatches('43')).length, 1);
});

test('partial responses and network failures do not lose leads or complete the parent', async () => {
  const harness = createHarness({
    copilots: [{
      id: 42,
      status: 'running',
      targetAudience: { searchQuery: 'Gardening', country: 'NL', city: '', locations: [] },
      subscription: { id: 1, planId: 'starter', limits: {}, usage: {} }
    }]
  });
  await harness.service.tick();
  const child = (await harness.repository.listChildren('42'))[0];
  harness.scheduler.leads.set(child.m08CopilotId, [lead(1), lead(2)]);
  harness.scheduler.start(child.m08CopilotId);
  harness.mock.setFailure('network');
  await harness.service.tick();
  harness.time.advance(60000);
  await harness.service.tick();
  harness.mock.setFailure(null);
  let candidates = await harness.repository.listCandidates('42');
  assert.equal(candidates.length, 2);
  assert.equal(candidates.every((item) => item.status !== 'acknowledged'), true);
  const retrying = await harness.repository.listBatches('42');
  assert.equal(retrying.length, 1);
  assert.equal(retrying[0].status, 'retry');
  const retryAt = new Date(retrying[0].nextAttemptAt).getTime();
  assert.ok(retryAt > harness.time.now().getTime());
  await harness.service.tick();
  assert.equal((await harness.repository.listBatches('42'))[0].status, 'retry');
  harness.time.advance(retryAt - harness.time.now().getTime());
  harness.mock.setFailure('partial');
  await harness.service.tick();
  const partial = await harness.repository.listBatches('42');
  assert.equal(partial[0].status, 'partial');
  assert.equal((await harness.repository.listCandidates('42')).every((item) => item.status === 'held_partial'), true);
  harness.scheduler.finish(child.m08CopilotId);
  await harness.service.tick();
  const parent = await harness.repository.getExternalCopilot('42');
  assert.equal(parent.completedAnnouncedAt || null, null);
  assert.equal(harness.mock.state.complete.length, 0);
});

test('remote stop pauses only the parent children and timeout or disappearance does not cancel', async () => {
  const harness = createHarness({
    copilots: [
      { id: 42, status: 'running', targetAudience: { searchQuery: 'Gardening', country: 'NL', locations: [] }, subscription: { id: 1, planId: 'starter', limits: {}, usage: {} } },
      { id: 43, status: 'active', targetAudience: { searchQuery: 'Gardening', country: 'FR', city: 'Paris', locations: ['Paris'] }, subscription: { id: 2, planId: 'starter', limits: {}, usage: {} } }
    ]
  });
  await harness.service.tick();
  const unrelated = 'm08-unrelated';
  harness.scheduler.copilots.set(unrelated, { copilotId: unrelated, status: 'running' });
  harness.mock.setStatus('42', 'stopped');
  await harness.service.tick();
  const stoppedChildren = await harness.repository.listChildren('42');
  assert.ok(stoppedChildren.every((child) => child.remotePaused));
  assert.equal(harness.scheduler.calls.pause.includes(unrelated), false);
  assert.ok(harness.scheduler.calls.pause.every((id) => stoppedChildren.some((child) => child.m08CopilotId === id)));
  const before = harness.scheduler.calls.pause.length;
  harness.mock.setCopilots(harness.mock.state.copilots.filter((item) => String(item.id) !== '43'));
  harness.mock.failRoute('/copilots/43/status', 'timeout');
  await harness.service.tick();
  const other = await harness.repository.getExternalCopilot('43');
  assert.equal(other.remoteStoppedAt || null, null);
  assert.equal(harness.scheduler.calls.pause.length, before);
  const anomalies = await harness.repository.listAnomalies({ externalId: '43' });
  assert.ok(anomalies.some((item) => item.code === 'remote_status_timeout'));
  assert.equal(JSON.stringify(anomalies).includes('super-secret-key'), false);
});

test('parent completion waits for every child and every acknowledged delivery', async () => {
  const harness = createHarness({
    copilots: [{
      id: 42,
      status: 'running',
      targetAudience: {
        searchQuery: 'Gardening',
        locations: [{ country: 'NL', city: 'Amsterdam' }, { country: 'FR', city: 'Paris' }]
      },
      subscription: { id: 3, planId: 'starter', limits: {}, usage: { emailsRemaining: 1 } }
    }]
  });
  await harness.service.tick();
  const children = await harness.repository.listChildren('42');
  harness.scheduler.start(children[0].m08CopilotId);
  await harness.service.tick();
  assert.equal(harness.mock.state.complete.length, 0);
  harness.scheduler.finish(children[0].m08CopilotId);
  await harness.service.tick();
  assert.equal(harness.mock.state.complete.length, 0);
  harness.scheduler.finish(children[1].m08CopilotId);
  await harness.service.tick();
  assert.equal(harness.mock.state.complete.length, 1);
  await harness.service.tick();
  assert.equal(harness.mock.state.complete.length, 1);
});

test('disabled integration does not call Abdul or M08', async () => {
  const repository = createMemoryRepository();
  let called = false;
  const service = createService({
    repository,
    remote: { listCopilots: async () => { called = true; return { data: [] }; } },
    scheduler: { registerCopilot: async () => { called = true; } },
    config: { enabled: false },
    clock: () => new Date()
  });
  const result = await service.tick();
  assert.equal(result.enabled, false);
  assert.equal(called, false);
});

test('mock backend rejects a missing bearer token', async () => {
  const mock = createMockEmailCopilot({ apiKey: 'super-secret-key', copilots: [] });
  const response = await mock.fetchImpl('http://mock.local/copilots', { method: 'GET', headers: {} });
  assert.equal(response.status, 401);
  assert.equal(mock.state.unauthorized, 1);
});

test('paused parent stops existing children even when its target audience is malformed and status polling fails', async () => {
  const harness = createHarness({ copilots: [{ id: 42, status: 'running', targetAudience: {
    searchQuery: 'Dentist', locations: [{ country: 'MA', city: 'Casablanca' }]
  } }] });
  await harness.service.tick();
  const children = await harness.repository.listChildren('42');
  harness.mock.setCopilots([{ id: 42, status: 'paused', targetAudience: null }]);
  harness.mock.failRoute('/status', { status: 503, body: { message: 'unavailable' } });
  await harness.service.tick();
  assert.deepEqual(harness.scheduler.calls.pause, children.map(child => child.m08CopilotId));
  assert.equal(harness.scheduler.calls.register.length, children.length);
  assert.equal(harness.scheduler.calls.resume.length, 0);
});

test('deliverDue interleaves due batches across competing parents in round-robin order', async () => {
  const submitted = [];
  const harness = createHarness({
    copilots: [
      { id: 1, status: 'running', targetAudience: { searchQuery: 'Bakery', locations: [{ country: 'NL' }] } },
      { id: 2, status: 'running', targetAudience: { searchQuery: 'Bakery', locations: [{ country: 'FR' }] } }
    ]
  });
  await harness.service.tick();
  const children1 = await harness.repository.listChildren('1');
  const children2 = await harness.repository.listChildren('2');
  const now = new Date('2026-01-01T00:00:00.000Z');
  const mkCand = (ext, childId, idx) => ({
    externalId: ext, childId, businessId: `${ext}-b${idx}`, emailId: `${ext}-e${idx}`,
    dedupeKey: `${ext}-k${idx}`, companyName: `Co ${ext}-${idx}`, email: `a${idx}@ex${ext}.test`,
    payload: { companyName: `Co ${ext}-${idx}`, email: `a${idx}@ex${ext}.test` }, now
  });
  const c1a = (await harness.repository.insertCandidate(mkCand('1', children1[0].childId, 1))).candidate;
  const c1b = (await harness.repository.insertCandidate(mkCand('1', children1[0].childId, 2))).candidate;
  const c2a = (await harness.repository.insertCandidate(mkCand('2', children2[0].childId, 1))).candidate;
  await harness.repository.createBatch({ externalId: '1', candidates: [c1a], now });
  await harness.repository.createBatch({ externalId: '1', candidates: [c1b], now });
  await harness.repository.createBatch({ externalId: '2', candidates: [c2a], now });

  harness.service = require('../src/service').createService({
    repository: harness.repository,
    remote: {
      listCopilots: async () => ({ data: [] }),
      getStatus: async () => ({ status: 'running' }),
      markRunning: async () => ({}),
      markComplete: async () => ({}),
      submitLeads: async (ext, leads) => {
        submitted.push(ext);
        return { imported: leads.length, duplicates: 0 };
      }
    },
    scheduler: { getCopilot: async () => ({ status: 'running' }), listLeads: async () => ({ items: [] }) },
    config: harness.config || { enabled: true, deliveryBatchSize: 100, retryBaseMs: 1000, retryMaxDelayMs: 10000, statusPollIntervalMs: 60000, leadPagesPerTick: 1, leadPageSize: 100, includeSocial: false },
    clock: () => now
  });
  await harness.service.tick();
  assert.deepEqual(submitted, ['1', '2', '1']);
});

test('permanent 400 delivery error marks batch failed without retrying forever', async () => {
  const now = new Date('2026-01-01T00:00:00.000Z');
  const harness = createHarness({
    copilots: [{ id: 10, status: 'running', targetAudience: { searchQuery: 'Clinic', locations: [{ country: 'DE' }] } }]
  });
  await harness.service.tick();
  const children = await harness.repository.listChildren('10');
  const cand = (await harness.repository.insertCandidate({
    externalId: '10', childId: children[0].childId, businessId: 'b1', emailId: 'e1',
    dedupeKey: 'k1', companyName: 'Clinic A', email: 'info@clinica.test',
    payload: { companyName: 'Clinic A', email: 'info@clinica.test' }, now
  })).candidate;
  const batch = await harness.repository.createBatch({ externalId: '10', candidates: [cand], now });
  const { DependencyError } = require('../src/errors');
  const svc = require('../src/service').createService({
    repository: harness.repository,
    remote: {
      listCopilots: async () => ({ data: [] }),
      getStatus: async () => ({ status: 'running' }),
      markRunning: async () => ({}),
      markComplete: async () => ({}),
      submitLeads: async () => {
        throw new DependencyError('bad payload', { code: 'DEPENDENCY_HTTP', statusCode: 400, retryable: false, details: { status: 400 } });
      }
    },
    scheduler: { getCopilot: async () => ({ status: 'running' }), listLeads: async () => ({ items: [] }) },
    config: { enabled: true, deliveryBatchSize: 100, retryBaseMs: 1000, retryMaxDelayMs: 10000, statusPollIntervalMs: 60000, leadPagesPerTick: 1, leadPageSize: 100, includeSocial: false },
    clock: () => now
  });
  await svc.tick();
  const saved = harness.repository.state.batches.get(batch.batchId);
  assert.equal(saved.status, 'failed');
  assert.equal(saved.error.category, 'permanent');
  assert.ok(harness.repository.state.anomalies.some(a => a.code === 'delivery_permanent_failure'));
});

test('ambiguous timeout preserves batch identity and records delivery_ambiguous_timeout anomaly', async () => {
  const now = new Date('2026-01-01T00:00:00.000Z');
  const harness = createHarness({
    copilots: [{ id: 11, status: 'running', targetAudience: { searchQuery: 'Clinic', locations: [{ country: 'ES' }] } }]
  });
  await harness.service.tick();
  const children = await harness.repository.listChildren('11');
  const cand = (await harness.repository.insertCandidate({
    externalId: '11', childId: children[0].childId, businessId: 'b1', emailId: 'e1',
    dedupeKey: 'k1', companyName: 'Clinic B', email: 'info@clinicb.test',
    payload: { companyName: 'Clinic B', email: 'info@clinicb.test' }, now
  })).candidate;
  const batch = await harness.repository.createBatch({ externalId: '11', candidates: [cand], now });
  const { DependencyError } = require('../src/errors');
  const svc = require('../src/service').createService({
    repository: harness.repository,
    remote: {
      listCopilots: async () => ({ data: [] }),
      getStatus: async () => ({ status: 'running' }),
      markRunning: async () => ({}),
      markComplete: async () => ({}),
      submitLeads: async () => {
        throw new DependencyError('request timed out', { code: 'DEPENDENCY_TIMEOUT', statusCode: 504, retryable: true, details: { status: 504 } });
      }
    },
    scheduler: { getCopilot: async () => ({ status: 'running' }), listLeads: async () => ({ items: [] }) },
    config: { enabled: true, deliveryBatchSize: 100, retryBaseMs: 1000, retryMaxDelayMs: 10000, statusPollIntervalMs: 60000, leadPagesPerTick: 1, leadPageSize: 100, includeSocial: false },
    clock: () => now
  });
  await svc.tick();
  const saved = harness.repository.state.batches.get(batch.batchId);
  assert.equal(saved.status, 'retry');
  assert.equal(saved.error.ambiguous, true);
  assert.equal(saved.error.category, 'ambiguous');
  assert.ok(harness.repository.state.anomalies.some(a => a.code === 'delivery_ambiguous_timeout'));
});

test('remote client preserves actual HTTP status and classifies 408/504/ETIMEDOUT as DEPENDENCY_TIMEOUT', async () => {
  const { createRemoteClient } = require('../src/client');
  const client504 = createRemoteClient({
    config: { baseUrl: 'http://mock', apiKey: 'secret', requestTimeoutMs: 1000 },
    fetchImpl: async () => ({ status: 504, text: async () => JSON.stringify({ message: 'gateway timeout' }) })
  });
  await assert.rejects(client504.submitLeads('1', []), error => error.code === 'DEPENDENCY_TIMEOUT' && error.statusCode === 504 && error.retryable === true);

  const client408 = createRemoteClient({
    config: { baseUrl: 'http://mock', apiKey: 'secret', requestTimeoutMs: 1000 },
    fetchImpl: async () => ({ status: 408, text: async () => JSON.stringify({ message: 'timeout' }) })
  });
  await assert.rejects(client408.submitLeads('1', []), error => error.code === 'DEPENDENCY_TIMEOUT' && error.statusCode === 408 && error.retryable === true);

  const clientNet = createRemoteClient({
    config: { baseUrl: 'http://mock', apiKey: 'secret', requestTimeoutMs: 1000 },
    fetchImpl: async () => { const e = new Error('timed out'); e.code = 'ETIMEDOUT'; throw e; }
  });
  await assert.rejects(clientNet.submitLeads('1', []), error => error.code === 'DEPENDENCY_TIMEOUT' && error.statusCode === 504 && error.retryable === true);
});

test('delivery acknowledgement log includes batchAgeMs, dueBatchCount, durationMs and classification', async () => {
  const logs = [];
  const createdAt = new Date('2026-01-01T00:00:00.000Z');
  const now = new Date('2026-01-01T00:00:15.000Z');
  const harness = createHarness({
    copilots: [{ id: 12, status: 'running', targetAudience: { searchQuery: 'Clinic', locations: [{ country: 'NL' }] } }]
  });
  await harness.service.tick();
  const children = await harness.repository.listChildren('12');
  const cand = (await harness.repository.insertCandidate({
    externalId: '12', childId: children[0].childId, businessId: 'b1', emailId: 'e1',
    dedupeKey: 'k1', companyName: 'Clinic C', email: 'info@clinicc.test',
    payload: { companyName: 'Clinic C', email: 'info@clinicc.test' }, now: createdAt
  })).candidate;
  await harness.repository.createBatch({ externalId: '12', candidates: [cand], now: createdAt });
  const svc = require('../src/service').createService({
    repository: harness.repository,
    remote: {
      listCopilots: async () => ({ data: [] }),
      getStatus: async () => ({ status: 'running' }),
      markRunning: async () => ({}),
      markComplete: async () => ({}),
      submitLeads: async (_ext, leads) => ({ imported: leads.length, duplicates: 0 })
    },
    scheduler: { getCopilot: async () => ({ status: 'running' }), listLeads: async () => ({ items: [] }) },
    config: { enabled: true, deliveryBatchSize: 100, retryBaseMs: 1000, retryMaxDelayMs: 10000, statusPollIntervalMs: 60000, leadPagesPerTick: 1, leadPageSize: 100, includeSocial: false },
    clock: () => now,
    logger: { info: (fields, msg) => logs.push({ fields, msg }), warn: () => {}, error: () => {}, debug: () => {} }
  });
  await svc.tick();
  const ack = logs.find(entry => entry.fields?.classification === 'acknowledged');
  assert.ok(ack);
  assert.equal(ack.fields.service, 'email-copilot');
  assert.equal(ack.fields.eventCategory, 'delivery');
  assert.equal(ack.fields.batchAgeMs, 15000);
  assert.equal(ack.fields.dueBatchCount, 1);
  assert.equal(ack.fields.imported, 1);
  assert.equal(typeof ack.fields.durationMs, 'number');
});
