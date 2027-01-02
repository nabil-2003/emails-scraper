'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { AdaptiveSemaphore, DomainScheduler, Semaphore } = require('../src/concurrency');
const { replenishWebsites } = require('../src/website-workers');
const { ExtractionService } = require('../src/service');

test('domain polling removes abort listeners and expires idle domain state', async () => {
  let now = 1000;
  const scheduler = new DomainScheduler({ maxConcurrentPerDomain: 1,
    minDelayMs: 0, clock: () => now });
  const held = scheduler.tryAcquire('busy.example');
  const controller = new AbortController();
  let listeners = 0;
  const add = controller.signal.addEventListener.bind(controller.signal);
  const remove = controller.signal.removeEventListener.bind(controller.signal);
  controller.signal.addEventListener = (...args) => { listeners++; return add(...args); };
  controller.signal.removeEventListener = (...args) => { listeners--; return remove(...args); };
  const waiting = scheduler.acquire('busy.example', { signal: controller.signal, pollMs: 10 });
  await new Promise(resolve => setTimeout(resolve, 45));
  assert.ok(listeners <= 1, 'polling must not retain previous abort listeners');
  controller.abort();
  await waiting;
  assert.equal(listeners, 0);
  held();
  now += 61000;
  scheduler.prune();
  assert.equal(scheduler.snapshot().domains, 0);
});

test('adaptive capacity reacts to V8 heap pressure and recovers', async () => {
  let now = 0;
  const load = { cpuRatio: 0.2, memoryRatio: 0.4, heapRatio: 0.9, latencyBudgetMs: 10000 };
  const pool = new AdaptiveSemaphore({ max: 8, min: 2, intervalMs: 1,
    clock: () => now, loadProvider: () => load });
  for (let i = 0; i < 4; i++) { now += 2; await pool.run(async () => {}); }
  assert.ok(pool.semaphore.max < 8);
  const reduced = pool.semaphore.max;
  load.heapRatio = 0.3;
  for (let i = 0; i < 4; i++) { now += 2; await pool.run(async () => {}); }
  assert.ok(pool.semaphore.max > reduced);
});

test('quality recomputation processes large jobs in bounded pages across lifecycles', async () => {
  const service = Object.create(ExtractionService.prototype);
  let maximumPage = 0;
  let updates = 0;
  service.repository = {
    async getJobQualityInputs(_jobId, _ids, { limit, offset }) {
      maximumPage = Math.max(maximumPage, limit);
      return Array.from({ length: Math.max(0, Math.min(limit, 1200 - offset)) }, (_, i) => ({
        email_id: `email-${offset + i}`, website_id: 'website', source_url: 'https://example.com/contact',
        normalized_email: `contact${offset + i}@example.com`, local_part: 'contact', domain: 'example.com',
        registered_domain: 'example.com', role: 'generic', validation_status: 'domain_valid',
        hostname: 'example.com', website_registered_domain: 'example.com', website_path: '/',
        extraction_method: 'visible_text'
      }));
    },
    async updateEmailQualityExact() { updates++; },
    async updateWebsiteEmailQuality() { updates++; },
    async updateBusinessEmailQuality() { updates++; },
    async getJobQualityCounts() { return { emails: 1200, websiteEmails: 1200, businessEmails: 0 }; }
  };
  for (let job = 0; job < 3; job++) {
    assert.deepEqual(await service.recomputeJobQuality(`job-${job}`),
      { emails: 1200, websiteEmails: 1200, businessEmails: 0 });
  }
  assert.equal(maximumPage, 500);
  assert.equal(updates, 7200);
});

test('domain backoff is reported immediately and does not occupy a waiter', async () => {
  let now = 1_000;
  const scheduler = new DomainScheduler({
    maxConcurrentPerDomain: 1,
    minDelayMs: 0,
    rateLimitBackoffMs: 5_000,
    clock: () => now
  });
  const started = Date.now();
  scheduler.recordRateLimit('slow.example', 30_000);
  const release = scheduler.tryAcquire('slow.example');
  assert.equal(release, null);
  assert.equal(scheduler.delayMs('slow.example'), 30_000);
  assert.ok(Date.now() - started < 200);
  now += 30_000;
  const acquired = scheduler.tryAcquire('slow.example');
  assert.equal(typeof acquired, 'function');
  acquired();
});

test('domain backoff deferral does not consume a page attempt', async () => {
  const releases = [];
  const failures = [];
  const service = Object.create(ExtractionService.prototype);
  Object.assign(service, {
    clock: () => 1000,
    config: { workerId: 'worker-1', cacheFreshnessHours: 0 },
    reserveDomain: () => ({ delayMs: 5000 }),
    repository: {
      releasePageTask: async (id, options) => releases.push({ id, options }),
      failPageTask: async (id, options) => failures.push({ id, options })
    }
  });

  const outcome = await service.processPageTask(
    { job_id: 'job-1' },
    { task_id: 'site-1', website_id: 'website-1', hostname: 'slow.example', registered_domain: 'slow.example' },
    { page_task_id: 'page-1', normalized_url: 'https://slow.example/', lease_generation: 7 },
    { abort: new AbortController(), refresh: false }
  );

  assert.deepEqual(outcome, { deferred: true });
  assert.deepEqual(releases, [{
    id: 'page-1',
    options: {
      decrementAttempt: true,
      nextAttemptAt: '1970-01-01T00:00:06.000Z',
      metadata: { retryDelayMs: 5000, deferred: true },
      workerId: 'worker-1',
      leaseGeneration: 7
    }
  }]);
  assert.deepEqual(failures, []);
});

test('browser fallback deferral caches the HTTP result and releases its attempt', async () => {
  const releases = [];
  const failures = [];
  const cacheWrites = [];
  const service = Object.create(ExtractionService.prototype);
  Object.assign(service, {
    clock: () => 1000,
    config: { workerId: 'worker-1' },
    fetchWithBrowser: async () => ({
      deferred: true,
      retryAfterMs: 5000,
      reason: 'domain_backoff'
    }),
    writeCacheSuccess: async (input) => cacheWrites.push(input),
    repository: {
      releasePageTask: async (id, options) => releases.push({ id, options }),
      failPageTask: async (id, options) => failures.push({ id, options })
    }
  });
  const pageTask = {
    page_task_id: 'page-1',
    normalized_url: 'https://slow.example/',
    lease_generation: 7,
    page_kind: 'homepage'
  };
  const httpResult = { ok: true, status: 200, html: '<html></html>' };

  const outcome = await service.maybeRenderWithBrowser({
    job: { job_id: 'job-1' },
    websiteTask: { task_id: 'site-1' },
    pageTask,
    control: { abort: new AbortController() },
    hostname: 'slow.example',
    extractOptions: {},
    result: httpResult,
    extraction: {},
    fetchMethod: 'http',
    isJsRendered: false,
    browserFallbackPending: true
  });

  assert.deepEqual(outcome, { deferred: true, retryAfterMs: 5000 });
  assert.equal(cacheWrites.length, 1);
  assert.equal(cacheWrites[0].result, httpResult);
  assert.deepEqual(releases, [{
    id: 'page-1',
    options: {
      decrementAttempt: true,
      workerId: 'worker-1',
      leaseGeneration: 7,
      nextAttemptAt: '1970-01-01T00:00:06.000Z',
      metadata: {
        browserFallbackPending: true,
        retryDelayMs: 5000,
        deferred: true,
        reason: 'domain_backoff'
      }
    }
  }]);
  assert.deepEqual(failures, []);
});

test('shared website slots stay bounded across two extraction loops', async () => {
  const slots = new Semaphore(1);
  let active = 0;
  let maximum = 0;
  const gate = () => {
    let resolve;
    const promise = new Promise((done) => { resolve = done; });
    return { promise, resolve };
  };
  const slow = gate();
  const secondStarted = gate();
  const run = (name) => {
    let claimed = false;
    return replenishWebsites({
      capacity: 2,
      acquireSlot: () => slots.tryAcquire(),
      claim: async (count) => {
        if (!count || claimed) return [];
        claimed = true;
        return [name];
      },
      shouldStop: () => false,
      idle: async () => false,
      onActive() {},
      process: async () => {
        active += 1;
        maximum = Math.max(maximum, active);
        if (name === 'slow') {
          secondStarted.resolve();
          await slow.promise;
        }
        active -= 1;
      }
    });
  };
  const first = run('slow');
  await secondStarted.promise;
  const second = run('other');
  await new Promise((resolve) => setTimeout(resolve, 30));
  assert.equal(maximum, 1);
  assert.equal(slots.snapshot().active, 1);
  slow.resolve();
  await Promise.all([first, second]);
});

test('a page cap does not close a frontier that still has pending pages', () => {
  const service = Object.create(ExtractionService.prototype);
  assert.equal(service.crawlFrontierOpen({ total: 25, pending: 3, completed: 22 }), true);
  assert.equal(service.crawlFrontierOpen({ total: 40, pending: 0, running: 0, deferred: 1, completed: 39 }), true);
  assert.equal(service.crawlFrontierOpen({ total: 40, pending: 0, running: 0, deferred: 0, completed: 40 }), false);
});

test('HTTP 429 schedules the provider delay without waiting in the caller', async () => {
  const writes = [];
  const service = Object.create(ExtractionService.prototype);
  Object.assign(service, {
    clock: () => Date.parse('2026-01-01T00:00:00Z'),
    stopping: false,
    config: { workerId: 'worker-1', retryBaseMs: 1000, maxRetryDelayMs: 5000, maxAttempts: 3 },
    repository: {
      recordCacheFailure: async () => {},
      failPageTask: async (id, patch) => { writes.push({ id, patch }); return { page_task_id: id }; },
      recordAnomaly: async () => {}
    }
  });
  const started = Date.now();
  await service.handlePageFailure(
    { job_id: 'job' },
    { task_id: 'site' },
    { page_task_id: 'page', attempts: 1, max_attempts: 3, lease_generation: 4, normalized_url: 'https://slow.example/' },
    { status: 429, temporary: true, retryable: true, retryAfterMs: 45_000, errorReason: 'rate_limited', restrictionReason: 'rate_limited', restricted: true },
    { paused: false, abort: new AbortController() },
    {}
  );
  assert.ok(Date.now() - started < 200);
  assert.equal(writes[0].patch.status, 'pending');
  assert.equal(writes[0].patch.nextAttemptAt, '2026-01-01T00:00:45.000Z');
  assert.equal(writes[0].patch.leaseGeneration, 4);
  assert.equal(writes[0].patch.workerId, 'worker-1');
});

test('AdaptiveSemaphore excludes queue wait from latency and recovers from min concurrency under backlog', async () => {
  let now = 0;
  const logs = [];
  const pool = new AdaptiveSemaphore({
    name: 'http',
    max: 20,
    min: 4,
    adaptive: true,
    intervalMs: 5000,
    clock: () => now,
    loadProvider: () => ({ cpuRatio: 0.2, memoryRatio: 0.4, latencyBudgetMs: 10000 }),
    logger: { info: (fields, msg) => logs.push({ fields, msg }) }
  });
  pool.semaphore.setMax(4);
  pool.limit = 4;

  // Simulate 10s of queue wait followed by fast 500ms execution for 10 requests.
  const tasks = [];
  for (let i = 0; i < 10; i += 1) {
    tasks.push(pool.run(async () => {
      await Promise.resolve();
      now += 500;
    }));
  }
  // Advance clock while queued so queued tasks see large wait time if measured before acquire.
  now = 12000;
  await Promise.all(tasks);
  pool.maybeAdjust(now);

  assert.ok(pool.limit > 4, `expected pool to recover above min (4), got ${pool.limit}`);
  assert.ok(pool.limit <= 20);
  const log = logs.find(entry => entry.fields?.pool === 'http');
  assert.ok(log);
  assert.equal(log.fields.previousLimit, 4);
  assert.equal(log.fields.limit, pool.limit);
  assert.ok(['healthy_backlog_recovery', 'healthy_headroom'].includes(log.fields.reason));
  assert.equal(typeof log.fields.sample, 'number');
  assert.equal(typeof log.fields.medianLatencyMs, 'number');
  assert.equal(typeof log.fields.avgQueueWaitMs, 'number');
  assert.equal(typeof log.fields.failureRate, 'number');
  assert.equal(typeof log.fields.queued, 'number');
});

test('AdaptiveSemaphore ignores isolated slow sites and single-site 429s, but reduces on systemic overload and recovers', () => {
  let now = 0;
  const load = { cpuRatio: 0.2, memoryRatio: 0.4, latencyBudgetMs: 10000 };
  const pool = new AdaptiveSemaphore({
    name: 'http',
    max: 20,
    min: 4,
    adaptive: true,
    intervalMs: 5000,
    clock: () => now,
    loadProvider: () => load
  });
  pool.semaphore.setMax(4);
  pool.limit = 4;

  // 1 slow outlier (60s) + 9 fast healthy sites (500ms) + 1 isolated 429 -> should still recover.
  pool.latencies = [60000, 500, 500, 500, 500, 500, 500, 500, 500, 500];
  pool.totalLatencyMs = pool.latencies.reduce((a, b) => a + b, 0);
  pool.completed = 10;
  pool.noteRateLimited();

  // Reading snapshot must NOT reset controller counters.
  const snap = pool.snapshot();
  assert.equal(snap.completed, 10);
  assert.equal(snap.medianLatencyMs, 500);
  assert.equal(snap.rateLimitErrors, 1);

  now = 5000;
  pool.maybeAdjust(now);
  assert.equal(pool.limit, 6, 'isolated slow site and single 429 must not block recovery');

  // Systemic failure wave (>25%) reduces concurrency.
  pool.latencies = [500, 500, 500, 500, 500, 500, 500, 500];
  pool.totalLatencyMs = 4000;
  pool.completed = 8;
  pool.failures = 4;
  now = 10000;
  pool.maybeAdjust(now);
  assert.ok(pool.limit < 6, `expected reduction on systemic failures, got ${pool.limit}`);
  assert.ok(pool.limit >= 4);

  // Subsequent healthy window recovers automatically.
  const reduced = pool.limit;
  pool.latencies = [300, 300, 300, 300, 300, 300];
  pool.totalLatencyMs = 1800;
  pool.completed = 6;
  pool.failures = 0;
  now = 15000;
  pool.maybeAdjust(now);
  assert.ok(pool.limit > reduced, `expected recovery above ${reduced}, got ${pool.limit}`);
});
