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

function makeFakeScheduler(leadMap, { failPauseOnce = new Set() } = {}) {
  const registered = new Map();
  const paused = [];
  const resumed = [];
  return {
    registered,
    paused,
    resumed,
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
      if (failPauseOnce.has(id)) {
        failPauseOnce.delete(id);
        throw new Error('transient M08 pause failure');
      }
      paused.push(id);
      const item = registered.get(id);
      if (item) item.status = 'paused';
      return { copilotId: id, status: 'paused' };
    },
    async resumeCopilot(id) {
      resumed.push(id);
      const item = registered.get(id);
      if (item) item.status = 'running';
      return { copilotId: id, status: 'running' };
    }
  };
}

test('real PostgreSQL quota lifecycle: exact, partial, pause recovery, restart, resume, isolation', {
  skip: !DATABASE_URL && 'TEST_DATABASE_URL not set'
}, async () => {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 't14-quota-'));
  const stateFile = path.join(tmpDir, 'mock-state.json');
  const pool = new Pool({ connectionString: DATABASE_URL });
  await applyMigrations(pool);
  const repo = new EmailCopilotRepository(pool);

  try {
    const t0 = new Date('2026-12-30T22:00:00Z');
    let now = t0;

    // Parent 101: exact quota completion (3 leads, quota 3 -> quotaRejected = 0, quotaExhausted = true)
    // Parent 102: partial batch (4 leads, quota 2 -> imported = 2, quotaRejected = 2) + transient pause failure
    // Parent 103: unrelated parent with high quota (should never be paused)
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
    const scheduler = makeFakeScheduler(leadMap, { failPauseOnce: new Set(['m09:102:MA:casablanca']) });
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
    // Tick 1: sync list, register children, ingest leads, create batches? (partial waits 60s)
    const tick1 = await service.tick();
    assert.ok(tick1, 'tick1 must complete');
    // Advance past partial batch wait window (60s) and deliver
    now = new Date(t0.getTime() + 65000);
    const tick2 = await service.tick();
    assert.ok(tick2, 'tick2 must complete');

    // Verify Parent 101 (exact quota completion with quotaRejected = 0)
    const ext101 = await repo.getExternalCopilot('101');
    assert.ok(ext101, `ext101 missing; externals=${JSON.stringify((await repo.listExternalCopilots()).map(e => e.externalId))}, anomalies=${JSON.stringify(await repo.listAnomalies())}`);
    assert.ok(ext101.quotaExhaustedAt, 'Parent 101 should have quotaExhaustedAt persisted');
    assert.equal(ext101.quotaLimit, 3);
    assert.equal(ext101.quotaImported, 3);
    assert.equal(ext101.quotaRemaining, 0);
    assert.equal(ext101.completedAnnouncedAt, null, 'Quota exhaustion must NOT mark completed_announced_at');
    const c101 = await repo.listChildren('101');
    assert.equal(c101[0].remotePaused, true);
    assert.equal(c101[0].status, 'quota_paused');

    // Verify Parent 102 (partial batch: 2 imported, 2 quotaRejected, held_partial candidates)
    const ext102 = await repo.getExternalCopilot('102');
    assert.ok(ext102.quotaExhaustedAt, 'Parent 102 should have quotaExhaustedAt persisted');
    assert.equal(ext102.quotaLimit, 2);
    assert.equal(ext102.quotaImported, 2);
    assert.equal(ext102.quotaRemaining, 0);
    const b102 = await repo.listBatches('102');
    assert.equal(b102[0].status, 'partial');
    assert.equal(b102[0].imported, 2);
    assert.equal(b102[0].quotaRejected, 2);
    const cand102 = await repo.listCandidates('102');
    assert.ok(cand102.every((c) => c.status === 'held_partial'), 'Partial quota batch candidates must stay recoverable (held_partial)');
    // Because pause failed once on 102, child should NOT be marked remotePaused yet
    let c102 = await repo.listChildren('102');
    assert.equal(c102[0].remotePaused, false);

    // Verify Parent 103 (unrelated parent) was NOT paused
    const ext103 = await repo.getExternalCopilot('103');
    assert.equal(ext103.quotaExhaustedAt, null);
    const c103 = await repo.listChildren('103');
    assert.equal(c103[0].remotePaused, false);

    // Simulate M09 restart: new service instance + same PostgreSQL + mock state reloaded from stateFile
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
    assert.equal(mockReloaded.getQuotaState('101').imported, 3, 'Mock state must survive restart');
    assert.equal(mockReloaded.getQuotaState('102').imported, 2, 'Mock state must survive restart');
    assert.equal(mockReloaded.getQuotaState('102').quotaRejected, 2, 'Mock rejected count must survive restart');

    const remoteReloaded = createRemoteClient({
      config: { baseUrl: 'http://mock.local', apiKey: 'test-key', requestTimeoutMs: 5000 },
      fetchImpl: mockReloaded.fetchImpl
    });
    const service2 = createService({ repository: repo, remote: remoteReloaded, scheduler, config, clock: () => now });
    now = new Date(t0.getTime() + 70000);
    await service2.tick();

    // Pause recovery should have completed on Parent 102 after M09 restart!
    c102 = await repo.listChildren('102');
    assert.equal(c102[0].remotePaused, true, 'M09 restart recovery must finish pausing child 102');
    assert.equal(c102[0].status, 'quota_paused');

    // Increase quota for Parent 101 only; Parent 102 stays exhausted
    mockReloaded.setQuota('101', 10);
    now = new Date(t0.getTime() + 75000);
    await service2.tick();

    const ext101After = await repo.getExternalCopilot('101');
    assert.equal(ext101After.quotaExhaustedAt, null, 'Parent 101 quotaExhaustedAt must clear after quota increase');
    assert.equal(ext101After.quotaLimit, 10);
    assert.equal(ext101After.quotaRemaining, 7);
    const c101After = await repo.listChildren('101');
    assert.equal(c101After[0].remotePaused, false, 'Parent 101 quota_paused child must resume');

    const ext102After = await repo.getExternalCopilot('102');
    assert.ok(ext102After.quotaExhaustedAt, 'Parent 102 must remain exhausted');
  } finally {
    await pool.end();
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});
