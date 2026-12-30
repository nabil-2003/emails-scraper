'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { loadConfig } = require('../src/config');
const { ExtractionService } = require('../src/service');
const { AdaptiveSemaphore } = require('../src/concurrency');
const { DohResolver } = require('../src/doh-resolver');
const { BrowserManager } = require('../src/browser');
const { EmailExtractorRepository } = require('../src/repository');

const tick = () => new Promise(resolve => setImmediate(resolve));

test('recovery dispatch keeps only resource-sized job state while draining a large durable queue', async () => {
  let issued = 0;
  let completed = 0;
  let peak = 0;
  const total = 1200;
  const repository = {
    async recoverJobs({ limit }) { assert.equal(limit, 2); return ['initial-0', 'initial-1']; },
    async listRunnableJobIds(limit) {
      return Array.from({ length: Math.min(limit, total - issued) }, () => `job-${issued++}`);
    },
    async reclaimExpiredRunningTasks() {}
  };
  const config = loadConfig({ EXTRACTOR_HTTP_CONCURRENCY: '2', EXTRACTOR_DNS_CONCURRENCY: '2',
    EXTRACTOR_DATABASE_POOL_SIZE: '2', EXTRACTOR_ADAPTIVE_CONCURRENCY: 'false' });
  const service = new ExtractionService({ repository, config, loadProvider: () => ({ heapRatio: 0.2, memoryRatio: 0.2 }) });
  service.runJob = async () => {
    peak = Math.max(peak, service.jobLoops.size);
    await tick();
    completed++;
  };
  try {
    await service.start();
    for (let i = 0; i < 4000 && completed < total; i++) await tick();
    assert.equal(completed, total);
    assert.ok(peak <= 2);
    assert.equal(service.jobLoops.size, 0);
    assert.equal(service.jobControls.size, 0);
  } finally { await service.stop(); }
});

test('heap pressure blocks admission and recovers automatically at lower utilization', () => {
  let ratio = 0.81;
  const service = Object.create(ExtractionService.prototype);
  Object.assign(service, { loadProvider: () => ({ heapRatio: ratio, memoryRatio: 0.4 }),
    memoryPaused: false, logger: null });
  assert.equal(service.shouldAdmitWork(), false);
  ratio = 0.74;
  assert.equal(service.shouldAdmitWork(), false);
  ratio = 0.68;
  assert.equal(service.shouldAdmitWork(), true);
});

test('adaptive worker capacity falls and recovers while idle after heap pressure', () => {
  let now = 0;
  const load = { cpuRatio: 0.2, memoryRatio: 0.4, heapRatio: 0.9,
    latencyBudgetMs: 10000 };
  const pool = new AdaptiveSemaphore({ max: 8, min: 1, intervalMs: 1000,
    clock: () => now, loadProvider: () => load });
  now += 1000;
  pool.maybeAdjust();
  assert.ok(pool.snapshot().limit < 8);
  load.heapRatio = 0.3;
  now += 1000;
  pool.maybeAdjust();
  assert.ok(pool.snapshot().limit > 6);
});

test('DoH acceleration cache evicts old entries without capping total domains', () => {
  const resolver = new DohResolver({ config: { dnsCacheTtlSeconds: 3600,
    httpConcurrency: 1, dnsConcurrency: 1 } });
  for (let i = 0; i < 4000; i++) resolver.store(`domain-${i}.example`, 'A', ['8.8.8.8'], 3600);
  assert.ok(resolver.cache.size <= resolver.maxCacheEntries);
  assert.ok(resolver.cache.has('A:domain-3999.example'));
  assert.ok(!resolver.cache.has('A:domain-0.example'));
});

test('expired DoH cache entries are released even when lookup traffic stops', () => {
  let now = 1000;
  const resolver = new DohResolver({ config: { dnsCacheTtlSeconds: 10 }, clock: () => now });
  resolver.store('expired.example', 'A', ['8.8.8.8'], 1);
  now += 2000;
  resolver.prune();
  assert.equal(resolver.cache.size, 0);
});

test('browser abort listeners and contexts are released after every page', async () => {
  const controller = new AbortController();
  let listeners = 0;
  const add = controller.signal.addEventListener.bind(controller.signal);
  const remove = controller.signal.removeEventListener.bind(controller.signal);
  controller.signal.addEventListener = (...args) => { listeners++; return add(...args); };
  controller.signal.removeEventListener = (...args) => { listeners--; return remove(...args); };
  let contextsClosed = 0;
  const page = { setDefaultNavigationTimeout() {}, setDefaultTimeout() {},
    goto: async () => ({ status: () => 200, headers: () => ({}) }),
    waitForLoadState: async () => {}, url: () => 'https://fixture.ma/',
    content: async () => '<html><body>contact@fixture.ma</body></html>' };
  const manager = new BrowserManager({ config: { browserLocale: 'en-US',
    browserNavigationTimeoutMs: 1000, browserSettleMs: 0 },
  guard: { validateUrl: async () => ({ ok: true }) } });
  manager.getBrowser = async () => ({ newContext: async () => ({
    route: async () => {}, newPage: async () => page,
    close: async () => { contextsClosed++; }
  }) });
  for (let i = 0; i < 100; i++) {
    const result = await manager.fetchPage('https://fixture.ma/', { signal: controller.signal });
    assert.equal(result.ok, true);
    assert.equal(listeners, 0);
    assert.equal(manager.contexts.size, 0);
  }
  assert.equal(contextsClosed, 100);
});

test('disabled adaptive mode does not retain one latency entry per request forever', async () => {
  const pool = new AdaptiveSemaphore({ max: 1, adaptive: false });
  for (let i = 0; i < 2000; i++) await pool.run(async () => {});
  assert.ok(pool.latencies.length <= 256);
});

test('periodic lease recovery updates expired work without materializing every job', async () => {
  const statements = [];
  const repository = new EmailExtractorRepository({ query: async sql => {
    statements.push(sql);
    return { rowCount: 1 };
  } });
  assert.equal(await repository.reclaimExpiredRunningTasks(), 2);
  assert.equal(statements.length, 2);
  for (const sql of statements) {
    assert.match(sql, /^UPDATE email_extractor\./);
    assert.match(sql, /lease_expires_at < NOW\(\)/);
    assert.match(sql, /status IN \('queued', 'running'\)/);
  }
});

test('social page cleanup scans an unlimited frontier in bounded database pages', async () => {
  const pages = Array.from({ length: 601 }, (_, index) => ({
    page_task_id: String(index).padStart(4, '0'),
    normalized_url: `https://instagram.com/explore/${index}`
  }));
  let largestBatch = 0;
  let skipped = 0;
  const service = Object.create(ExtractionService.prototype);
  Object.assign(service, { stats: { socialPagesSkipped: 0 }, config: { workerId: 'worker' },
    repository: {
      listOpenPageTasks: async (_task, { afterId, limit }) => {
        const batch = pages.filter(page => !afterId || page.page_task_id > afterId).slice(0, limit);
        largestBatch = Math.max(largestBatch, batch.length);
        return batch;
      },
      skipPageTasks: async ids => { skipped += ids.length; return ids.length; },
      updateWebsiteTaskProgress: async () => {}, recordAnomaly: async () => {}
    } });
  assert.equal(await service.skipOutsideSocialProfile({ job_id: 'job' }, {
    task_id: 'website', website_id: 'web', normalized_url: 'https://instagram.com/acme',
    lease_generation: 1, checkpoint: {}
  }), 601);
  assert.equal(skipped, 601);
  assert.equal(largestBatch, 250);
});
