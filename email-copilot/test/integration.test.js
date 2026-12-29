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
