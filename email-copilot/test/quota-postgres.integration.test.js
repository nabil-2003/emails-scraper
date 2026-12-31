'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { Pool } = require('pg');
const { EmailCopilotRepository } = require('../src/repository');
const { createMockEmailCopilot } = require('../src/mock-backend');
const { createRemoteClient } = require('../src/client');
const { createService } = require('../src/service');

const DATABASE_URL = process.env.TEST_DATABASE_URL || '';

function makeLead(n, prefix = 'lead') {
  return {
    businessId: `00000000-0000-4000-8000-${String(n).padStart(12, '0')}`,
    emailId: `10000000-0000-4000-8000-${String(n).padStart(12, '0')}`,
    companyName: `${prefix} Co ${n}`,
    email: `${prefix}-${n}@example.test`
  };
}

async function applyMigrations(pool) {
  await pool.query('CREATE SCHEMA IF NOT EXISTS email_copilot');
  const dir = path.join(__dirname, '..', 'db', 'migrations');
  const files = fs.readdirSync(dir).filter((f) => f.endsWith('.sql')).sort();
  for (const file of files) {
    const sql = fs.readFileSync(path.join(dir, file), 'utf8');
    await pool.query(sql);
  }
}

function makeFakeScheduler(leadMap, { failComplete = new Set() } = {}) {
  const registered = new Map();
  const completed = [];
  const resumed = [];
  return {
    registered,
    completed,
    resumed,
    failComplete,
    async registerCopilot(body) {
      registered.set(body.copilotId, { ...body, status: 'running', startedAt: new Date().toISOString() });
      return { copilotId: body.copilotId, status: 'running' };
    },
    async getCopilot(id) {
      return registered.get(id) || null;
    },
    async listLeads(id, { afterEmailId = null } = {}) {
      const list = leadMap.get(id) || [];
      const filtered = afterEmailId ? list.filter((l) => l.emailId > afterEmailId) : list;
      return { items: filtered };
    },
    async pauseCopilot(id) {
      const item = registered.get(id);
      if (item) item.status = 'paused';
      return { copilotId: id, status: 'paused' };
    },
    async resumeCopilot(id) {
      resumed.push(id);
      const item = registered.get(id);
      if (item) item.status = 'running';
      return { copilotId: id, status: 'running' };
    },
    async completeCopilot(id, { reason = null } = {}) {
      if (failComplete.has(id)) {
        throw new Error('transient M08 complete failure');
      }
      const item = registered.get(id);
      if (item) {
        item.status = 'completed';
        item.completionType = 'external';
        item.completionReason = reason;
      }
      completed.push({ id, reason });
      return { copilotId: id, status: 'completed', completionType: 'external', completionReason: reason };
    }
  };
}

test('T14.3 real PostgreSQL quota completion lifecycle: exact, partial, retry, restart, no reopen', {
  skip: !DATABASE_URL && 'TEST_DATABASE_URL not set'
}, async () => {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 't143-quota-'));
  const stateFile = path.join(tmpDir, 'mock-state.json');
  const pool = new Pool({ connectionString: DATABASE_URL });
  await applyMigrations(pool);
  const repo = new EmailCopilotRepository(pool);

  try {
    const t0 = new Date('2026-12-30T23:55:00Z');
    let now = t0;

    // Parent 101: exact quota completion (3 leads, quota 3 -> quotaRejected = 0, quotaExhausted = true)
    // Parent 102: partial batch (4 leads, quota 2 -> imported = 2, quotaRejected = 2) + transient M08 complete failure + transient backend complete failure
    // Parent 103: unrelated parent with high quota (stays running, unaffected)
    const mock = createMockEmailCopilot({
      apiKey: 'test-key',
      defaultQuota: 100,
      quotas: { '101': 3, '102': 2, '103': 100 },
      stateFile,
      copilots: [
        { id: 101, status: 'active', targetAudience: { searchQuery: 'Gardening', country: 'Netherlands', city: '', locations: [] } },
        { id: 102, status: 'active', targetAudience: { searchQuery: 'Dentiste', country: 'Morocco', city: 'Casablanca', locations: [] } },
        { id: 103, status: 'active', targetAudience: { searchQuery: 'Hotel', country: 'Spain', city: 'Madrid', locations: [] } }
      ]
    });

    const leadMap = new Map([
      ['m09:101:NL:*', [makeLead(1, 'nl'), makeLead(2, 'nl'), makeLead(3, 'nl')]],
      ['m09:102:MA:casablanca', [makeLead(11, 'ma'), makeLead(12, 'ma'), makeLead(13, 'ma'), makeLead(14, 'ma')]],
      ['m09:103:ES:madrid', [makeLead(21, 'es'), makeLead(22, 'es')]]
    ]);
    const scheduler = makeFakeScheduler(leadMap, { failComplete: new Set(['m09:102:MA:casablanca']) });
    const remote = createRemoteClient({
      config: { baseUrl: 'http://mock.local', apiKey: 'test-key', requestTimeoutMs: 5000 },
      fetchImpl: mock.fetchImpl
    });
    const config = {
      enabled: true,
      deliveryBatchSize: 100,
      leadPageSize: 200,
      leadPagesPerTick: 5,
      pollIntervalMs: 1000,
      statusPollIntervalMs: 1000,
      retryBaseMs: 100,
      retryMaxDelayMs: 1000,
      includeSocial: true
    };

    const service = createService({ repository: repo, remote, scheduler, config, clock: () => now });
    await service.tick();
    now = new Date(t0.getTime() + 65000);
    await service.tick();

    // Parent 101: exact quota completion -> child completed with quota_reached + backend completed=true
    const ext101 = await repo.getExternalCopilot('101');
    assert.ok(ext101.quotaExhaustedAt, 'Parent 101 must persist quotaExhaustedAt');
    assert.ok(ext101.completedAnnouncedAt, 'Parent 101 must persist completedAnnouncedAt');
    assert.equal(ext101.quotaLimit, 3);
    assert.equal(ext101.quotaImported, 3);
    assert.equal(ext101.quotaRemaining, 0);
    assert.ok(mock.state.complete.some((e) => e.id === '101'), 'Mock backend must report 101 completed=true');
    const c101 = await repo.listChildren('101');
    assert.equal(c101[0].status, 'completed');
    assert.equal(scheduler.registered.get('m09:101:NL:*').completionReason, 'quota_reached');
    assert.equal(scheduler.registered.get('m09:101:NL:*').completionType, 'external');

    // Parent 102: partial batch -> held_partial candidates, transient M08 complete failure leaves child uncompleted for retry
    const ext102 = await repo.getExternalCopilot('102');
    assert.ok(ext102.quotaExhaustedAt);
    assert.equal(ext102.completedAnnouncedAt, null, '102 must NOT announce complete while child is still finishing');
    const b102 = await repo.listBatches('102');
    assert.equal(b102[0].status, 'partial');
    assert.equal(b102[0].imported, 2);
    assert.equal(b102[0].quotaRejected, 2);
    const cand102 = await repo.listCandidates('102');
    assert.ok(cand102.every((c) => c.status === 'held_partial'));

    // Unrelated Parent 103 stays running and uncompleted
    const ext103 = await repo.getExternalCopilot('103');
    assert.equal(ext103.quotaExhaustedAt, null);
    assert.equal(ext103.completedAnnouncedAt, null);
    assert.equal(scheduler.registered.get('m09:103:ES:madrid').status, 'running');

    // Simulate M09 restart + mock backend reload + transient remote.markComplete failure on 102
    scheduler.failComplete.delete('m09:102:MA:casablanca');
    const mockReloaded = createMockEmailCopilot({
      apiKey: 'test-key',
      defaultQuota: 100,
      quotas: { '101': 3, '102': 2, '103': 100 },
      stateFile,
      copilots: [
        { id: 101, status: 'active', targetAudience: { searchQuery: 'Gardening', country: 'Netherlands', city: '', locations: [] } },
        { id: 102, status: 'active', targetAudience: { searchQuery: 'Dentiste', country: 'Morocco', city: 'Casablanca', locations: [] } },
        { id: 103, status: 'active', targetAudience: { searchQuery: 'Hotel', country: 'Spain', city: 'Madrid', locations: [] } }
      ]
    });
    mockReloaded.failRoute('/copilots/102/complete', 'network');
    const remoteReloaded = createRemoteClient({
      config: { baseUrl: 'http://mock.local', apiKey: 'test-key', requestTimeoutMs: 5000 },
      fetchImpl: mockReloaded.fetchImpl
    });
    const service2 = createService({ repository: repo, remote: remoteReloaded, scheduler, config, clock: () => now });
    now = new Date(t0.getTime() + 70000);
    await service2.tick();

    // Child 102 is now completed, but backend notify failed transiently so completedAnnouncedAt stays null
    const c102 = await repo.listChildren('102');
    assert.equal(c102[0].status, 'completed');
    assert.equal(scheduler.registered.get('m09:102:MA:casablanca').completionReason, 'quota_reached');
    const ext102Mid = await repo.getExternalCopilot('102');
    assert.equal(ext102Mid.completedAnnouncedAt, null);

    // Clear route failure: next tick retries remote.markComplete('102') and succeeds idempotently!
    mockReloaded.failRoute('/copilots/102/complete', null);
    now = new Date(t0.getTime() + 75000);
    await service2.tick();
    const ext102Done = await repo.getExternalCopilot('102');
    assert.ok(ext102Done.completedAnnouncedAt, '102 must announce complete on retry');
    assert.ok(mockReloaded.state.complete.some((e) => e.id === '102'));

    // Subsequent quota increase for Parent 101 must NOT reopen completed workload!
    mockReloaded.setQuota('101', 50);
    now = new Date(t0.getTime() + 80000);
    await service2.tick();
    const ext101Final = await repo.getExternalCopilot('101');
    assert.ok(ext101Final.completedAnnouncedAt, 'Completed 101 must stay completed after quota increase');
    assert.ok(ext101Final.quotaExhaustedAt, 'Completed 101 must not silently clear quotaExhaustedAt');
    assert.equal(scheduler.resumed.includes('m09:101:NL:*'), false, 'Completed 101 must NEVER be resumed automatically');

    // No quota-rejected batch was retried
    const b102Final = await repo.listBatches('102');
    assert.equal(b102Final[0].attempt, 1, 'Quota-rejected batch must not be retried');
  } finally {
    await pool.end();
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});
