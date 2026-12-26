'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { DomainScheduler, Semaphore } = require('../src/concurrency');
const { replenishWebsites } = require('../src/website-workers');
const { ExtractionService } = require('../src/service');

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
