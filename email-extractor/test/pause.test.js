'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { ExtractionService } = require('../src/service');
const { EmailExtractorRepository } = require('../src/repository');
const gate = () => { let resolve; const promise = new Promise(r => { resolve = r; }); return { promise, resolve }; };

test('resume waits for the aborted loop to release capacity before replacing its control', async () => {
  const oldLoop = gate();
  const service = Object.create(ExtractionService.prototype);
  const control = { paused: true, abort: new AbortController() };
  control.abort.abort();
  let resumed = false, scheduled = false;
  Object.assign(service, { started: true, jobLoops: new Map([['job', oldLoop.promise]]), jobControls: new Map([['job', control]]),
    repository: { resumeJob: async () => { resumed = true; return { job_id: 'job' }; } },
    scheduleJob: () => { scheduled = true; } });
  const resume = service.resumeJob('job');
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(control.abort.signal.aborted, true);
  assert.equal(resumed, false);
  service.jobControls.delete('job');
  service.jobLoops.delete('job');
  oldLoop.resolve();
  await resume;
  assert.equal(scheduled, true);
});

test('SQL refuses website and page claims once the owning extraction job is paused', async () => {
  const statements = [];
  const repository = new EmailExtractorRepository({ query: async sql => { statements.push(sql); return { rows: [] }; } });
  await repository.claimWebsiteTasks('job', 1, 'worker', 60);
  await repository.claimNextPageTask('website', 'worker', 60);
  for (const sql of statements) assert.match(sql, /j.status = 'running'/);
});

test('pause aborts an in-flight HTTP extraction and releases the page with its lease fence for resume', async () => {
  const { Semaphore } = require('../src/concurrency');
  const entered = gate();
  const releases = [];
  const control = { paused: false, abort: new AbortController() };
  const service = Object.create(ExtractionService.prototype);
  Object.assign(service, { clock: () => 1000, stopping: false,
    config: { workerId: 'worker', cacheFreshnessHours: 0 }, stats: {},
    jobControls: new Map([['job', control]]),
    httpPool: new Semaphore(1),
    reserveDomain: () => ({ release() {} }),
    fetcher: { fetchPage: async (_url, { signal }) => {
      entered.resolve();
      return new Promise(resolve => signal.addEventListener('abort', () => resolve({ aborted: true }), { once: true }));
    } },
    repository: { pauseJob: async () => ({ job_id: 'job', status: 'paused' }),
      releasePageTask: async (id, patch) => releases.push({ id, patch }) }
  });
  const task = { page_task_id: 'page', normalized_url: 'https://example.test/', lease_generation: 7 };
  const running = service.processPageTask({ job_id: 'job' }, { task_id: 'site', website_id: 'website',
    normalized_url: 'https://example.test/', hostname: 'example.test', registered_domain: 'example.test' }, task, control);
  await entered.promise;
  await service.pauseJob('job');
  await running;
  assert.equal(service.httpPool.snapshot().active, 0);
  assert.deepEqual(releases, [{ id: 'page', patch: { decrementAttempt: true, workerId: 'worker', leaseGeneration: 7 } }]);
});

test('DNS rejection after pause preserves pending validation without recording a failure', async () => {
  const entered = gate(), failed = gate();
  const writes = [];
  const control = { paused: false, abort: new AbortController() };
  const service = Object.create(ExtractionService.prototype);
  Object.assign(service, { stopping: false, config: { dnsConcurrency: 1 },
    repository: { getPendingEmailsForJob: async () => [{ email_id: 'email', normalized_email: 'info@example.test' }],
      recordAnomaly: async () => writes.push('anomaly'), updateEmailValidation: async () => writes.push('validation') },
    dnsValidator: { validateEmail: async () => { entered.resolve(); await failed.promise; throw new Error('DNS timed out'); } }
  });
  const work = service.validateJobEmails('job', control);
  await entered.promise;
  control.paused = true;
  control.abort.abort();
  failed.resolve();
  assert.deepEqual(await work, { validated: 0, aborted: true });
  assert.deepEqual(writes, []);
  assert.equal(control.activeValidations, 0);
});

test('paused DNS validation releases the caller while a shared resolver finishes later', async () => {
  const { DnsValidator } = require('../src/dns');
  const entered = gate(), finish = gate();
  let cacheWrites = 0;
  const validator = new DnsValidator({ config: { dnsTimeoutMs: 1000, dnsConcurrency: 1,
    dnsMinConcurrency: 1, adaptiveConcurrency: false, adaptiveIntervalMs: 5000,
    dnsCacheTtlSeconds: 100, dnsNegativeTtlSeconds: 10, dnsTempTtlSeconds: 1 },
    resolver: { resolveMx: async () => { entered.resolve(); await finish.promise; return [{ priority: 10, exchange: 'mail.example.test' }]; } },
    repository: { upsertDnsCache: async () => { cacheWrites++; } } });
  const abort = new AbortController();
  const validation = validator.validateEmail('info@company.ma', { signal: abort.signal });
  await entered.promise;
  abort.abort();
  await assert.rejects(validation, { code: 'ECANCELLED' });
  finish.resolve();
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(cacheWrites, 0);
});
