'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { replenishWebsites } = require('../src/website-workers');
const { ExtractionService } = require('../src/service');
const gate = () => { let resolve; const promise = new Promise(r => { resolve = r; }); return { promise, resolve }; };

test('a finished worker claims more work while an earlier website is still slow', async () => {
  const slow = gate();
  const third = gate();
  const tasks = [1, 2, 3];
  let active = 0;
  let maximum = 0;
  const loop = replenishWebsites({ capacity: 2, claim: async slots => tasks.splice(0, slots),
    shouldStop: () => false, idle: async () => false, onActive: n => { maximum = Math.max(maximum, n); },
    process: async task => {
      active++;
      if (task === 1) await slow.promise;
      if (task === 3) { assert.equal(active, 2); third.resolve(); }
      active--;
    } });
  try { await third.promise; assert.equal(maximum, 2); } finally { slow.resolve(); }
  await loop;
  assert.equal(tasks.length, 0);
});

test('pause drains in-flight workers and does not claim another website', async () => {
  let stopped = false;
  const tasks = [1, 2];
  let processed = 0;
  await replenishWebsites({ capacity: 1, claim: async n => tasks.splice(0, n), shouldStop: () => stopped,
    idle: async () => false, onActive() {}, process: async () => { processed++; stopped = true; } });
  assert.equal(processed, 1);
  assert.deepEqual(tasks, [2]);
});

test('DNS quality publishes before another slow validation finishes', async () => {
  const slow = gate();
  const published = gate();
  const writes = [];
  const service = Object.create(ExtractionService.prototype);
  Object.assign(service, { config: { dnsConcurrency: 2 }, stopping: false,
    repository: { getPendingEmailsForJob: async () => [
      { email_id: 'slow', normalized_email: 'slow@example.test' },
      { email_id: 'fast', normalized_email: 'fast@example.test' }],
      updateEmailValidation: async id => { writes.push(id); } },
    dnsValidator: { validateEmail: async email => { if (email.startsWith('slow')) await slow.promise; return { status: 'domain_valid' }; } },
    recomputeJobQuality: async (_jobId, ids) => { if (ids[0] === 'fast') published.resolve(); } });
  const work = service.validateJobEmails('job', { abort: new AbortController() });
  try { await published.promise; assert.deepEqual(writes, ['fast']); } finally { slow.resolve(); }
  assert.equal((await work).validated, 2);
});

test('restart finalization drains persisted validation candidates before completion', async () => {
  const events = [];
  let pending = true;
  const service = Object.create(ExtractionService.prototype);
  Object.assign(service, { config: {}, clock: () => 1000, stats: {}, stopping: false,
    repository: { getJob: async () => ({ status: 'running' }),
      getPendingEmailsForJob: async () => pending ? [{ email_id: 'recovered' }] : [],
      getJobLiveMetrics: async () => ({ websites_total: 0 }),
      markJobCompleted: async () => { events.push('complete'); return {}; } },
    validateJobEmails: async () => { events.push('validate'); pending = false; return { validated: 1, aborted: false }; },
    recomputeJobQuality: async () => events.push('quality'),
    workerMetrics: () => ({}), getPoolSnapshots: () => ({}) });
  await service.finalizeJob('job', { startedAt: 0 });
  assert.deepEqual(events, ['validate', 'quality', 'complete']);
});

test('a deferred website becomes eligible while an unrelated website remains slow', { timeout: 3000 }, async () => {
  const slow = gate();
  const deferredStarted = gate();
  let first = true;
  let eligible = false;
  const work = replenishWebsites({ capacity: 2,
    claim: async slots => {
      if (!slots) return [];
      if (first) { first = false; return ['slow']; }
      if (eligible) { eligible = false; return ['deferred']; }
      return [];
    }, shouldStop: () => false, idle: async () => false, onActive() {},
    process: async task => {
      if (task === 'slow') { eligible = true; await slow.promise; }
      else deferredStarted.resolve();
    } });
  try { await deferredStarted.promise; } finally { slow.resolve(); }
  await work;
});
