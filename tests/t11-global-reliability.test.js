'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { profileResources, formatEnvFile, parseCpusetCount } = require('../scripts/resource-profiler');
const { BrowserManager } = require('../maps-worker/src/browser');
const { AdaptiveSemaphore } = require('../email-extractor/src/concurrency');
const { createTestService, createFixedClock, testConfig } = require('../copilot-scheduler/test/helpers');

const MiB = 1024 * 1024;
const GiB = 1024 * MiB;

test('T11.0 resource profiler scales across low, medium, and high capacity environments', () => {
  const low = profileResources({
    hostCpus: 2, hostTotalBytes: 4 * GiB, availableBytes: 3.5 * GiB, diskAvailableBytes: 20 * GiB
  });
  const med = profileResources({
    hostCpus: 4, hostTotalBytes: 12 * GiB, availableBytes: 10 * GiB, diskAvailableBytes: 50 * GiB
  });
  const high = profileResources({
    hostCpus: 16, hostTotalBytes: 64 * GiB, availableBytes: 56 * GiB, diskAvailableBytes: 200 * GiB
  });
  assert.equal(low.feasible, true);
  assert.equal(med.feasible, true);
  assert.equal(high.feasible, true);
  assert.ok(Number(high.env.EXTRACTOR_HTTP_CONCURRENCY) >= Number(med.env.EXTRACTOR_HTTP_CONCURRENCY));
  assert.ok(Number(med.env.EXTRACTOR_HTTP_CONCURRENCY) >= Number(low.env.EXTRACTOR_HTTP_CONCURRENCY));
  assert.ok(Number(low.env.EXTRACTOR_HTTP_MIN_CONCURRENCY) <= Number(low.env.EXTRACTOR_HTTP_CONCURRENCY));
  assert.ok(Number(med.env.MAPS_DETAIL_CONCURRENCY) >= Number(low.env.MAPS_DETAIL_CONCURRENCY));
  assert.ok(high.budgetsMiB.reassignedToM07 > 0, 'unused M04 budget must be reassigned to M07 on high-capacity hosts');
  assert.ok(high.budgetsMiB.totalAllocated <= high.detected.effectiveMemoryMiB);
  const compose = require('node:fs').readFileSync('compose.yaml', 'utf8');
  for (const key of Object.keys(med.env)) {
    assert.ok(compose.includes(`\${${key}:`), `compose.yaml must propagate ${key}`);
  }
  const envText = formatEnvFile(med);
  assert.match(envText, /EXTRACTOR_HTTP_CONCURRENCY=/);
  const assignments = envText.split('\n').filter((line) => line && !line.startsWith('#')).join('\n');
  assert.doesNotMatch(assignments, /PASSWORD|API_KEY|SECRET/i);
});

test('T11.0 resource profiler respects cgroup CPU quota, cpuset, memory limits, and rejects infeasible hosts', () => {
  assert.equal(parseCpusetCount('0-3,6,8-9'), 7);
  const restricted = profileResources({
    hostCpus: 16, cgroupCpuQuota: 2, cpusetCount: 3,
    hostTotalBytes: 64 * GiB, cgroupMemoryLimitBytes: 6 * GiB, cgroupMemoryUsedBytes: 1 * GiB
  });
  assert.equal(restricted.feasible, true);
  assert.equal(restricted.detected.effectiveCpus, 2);
  assert.equal(restricted.detected.effectiveMemoryMiB, 6144);
  assert.equal(restricted.detected.usableMemoryMiB, 5120);

  const tiny = profileResources({
    hostCpus: 1, hostTotalBytes: 1 * GiB, availableBytes: 512 * MiB
  });
  assert.equal(tiny.feasible, false);
  assert.match(tiny.reason, /below minimum required/);
});

test('T11.2 retry transition keeps lease releasing instead of freeing slot when M04 retains a plan', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const c = createTestService({ clock, config: testConfig({ leaseMs: 3600000, retryBaseMs: 5000 }) });
  const copilot = await c.service.registerCopilot({ country: 'MA', city: 'Casablanca', keyword: 'dentist' });
  await c.repository.updateStage(copilot.copilotId, 'search_plan', {
    status: 'completed', externalId: c.ids.plan
  }, { now: clock.now() });
  await c.repository.updateStage(copilot.copilotId, 'coverage', {
    status: 'running', externalId: c.ids.coverage, checkpoint: { coverageMode: 'm05' }
  }, { now: clock.now() });
  await c.service.scheduler.tick(clock.now());
  const lease = await c.repository.getActiveLeaseForCopilot(copilot.copilotId);
  assert.ok(lease);

  c.clientState.worker = { active: true, status: 'running', planId: c.ids.plan };
  c.service.pipeline.advance = async () => ({
    status: 'retry',
    stage: 'coverage',
    retry: { nextAttemptAt: new Date(clock.now().getTime() + 5000) },
    error: { code: 'DEPENDENCY_TIMEOUT', message: 'timeout' }
  });
  await c.service.tick({ now: clock.now() });
  const after = await c.repository.getLease(lease.leaseId);
  assert.equal(after.state, 'releasing', 'lease must stay releasing while M04 retains a plan');
});

test('T11.3 retry deadline uses actual failure-handling clock time, not stale pre-advance timestamp', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const c = createTestService({ clock, config: testConfig({ leaseMs: 3600000, retryBaseMs: 5000 }) });
  const copilot = await c.service.registerCopilot({ country: 'MA', city: 'Casablanca', keyword: 'dentist' });
  await c.service.scheduler.tick(clock.now());
  const lease = await c.repository.getActiveLeaseForCopilot(copilot.copilotId);
  const staleNow = clock.now();
  c.service.pipeline.advance = async () => {
    // Simulate a slow downstream call taking 12 seconds before failing.
    clock.advance(12000);
    return {
      status: 'retry',
      stage: 'geographic',
      retry: { nextAttemptAt: new Date(staleNow.getTime() + 5000) },
      error: { code: 'DEPENDENCY_TIMEOUT', message: 'timeout' }
    };
  };
  await c.service.tick({ now: staleNow });
  const updated = await c.repository.getCopilot(copilot.copilotId);
  assert.ok(updated.retryAfter);
  assert.ok(
    new Date(updated.retryAfter).getTime() >= clock.now().getTime() + 5000,
    'retryAfter must be in the future relative to actual failure time'
  );
  assert.equal((await c.repository.getLease(lease.leaseId)).state, 'released');
});

test('T11.4 getLastServedByGroup excludes leases where execution never started', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const c = createTestService({ clock, config: testConfig({ leaseMs: 3600000 }) });
  const a = await c.service.registerCopilot({
    country: 'NL', city: 'Amsterdam', keyword: 'service-a',
    completionConditions: { schedulingGroup: 'unstarted-group' }
  });
  await c.service.scheduler.tick(clock.now());
  const lease = await c.repository.getActiveLeaseForCopilot(a.copilotId);
  clock.advance(10000);
  await c.repository.finalizeLease({
    leaseId: lease.leaseId, copilotStatus: 'paused', reason: 'worker_busy', now: clock.now()
  });
  const served = await c.repository.getLastServedByGroup();
  assert.equal(served.has('unstarted-group'), false);

  // Verify SQL query includes executionStartedAt guard.
  const { CopilotSchedulerRepository } = require('../copilot-scheduler/src/repository');
  let sql = '';
  const repo = new CopilotSchedulerRepository({ query: async (q) => { sql = q; return { rows: [] }; } });
  await repo.getLastServedByGroup();
  assert.match(sql, /executionStartedAt/);
});

test('T11.5 AdaptiveSemaphore responds to active swap and I/O PSI pressure and recovers when healthy', () => {
  let now = 0;
  let load = { cpuRatio: 0.4, memoryRatio: 0.5, activeSwapPressure: true, ioPressureSomeAvg10: 75, latencyBudgetMs: 10000 };
  const pool = new AdaptiveSemaphore({
    name: 'http', max: 20, min: 4, adaptive: true, intervalMs: 5000,
    clock: () => now, loadProvider: () => load
  });
  pool.semaphore.setMax(10);
  pool.limit = 10;
  pool.latencies = [500, 500, 500, 500];
  pool.totalLatencyMs = 2000;
  pool.completed = 4;
  now = 5000;
  pool.maybeAdjust(now);
  assert.ok(pool.limit < 10, `expected throttle under swap/IO pressure, got ${pool.limit}`);

  const throttled = pool.limit;
  load = { cpuRatio: 0.55, memoryRatio: 0.5, activeSwapPressure: false, ioPressureSomeAvg10: 10, latencyBudgetMs: 10000 };
  pool.latencies = [500, 500, 500, 500];
  pool.totalLatencyMs = 2000;
  pool.completed = 4;
  now = 10000;
  pool.maybeAdjust(now);
  assert.ok(pool.limit > throttled, `expected recovery once pressure clears, got ${pool.limit}`);
});

test('T11.6 BrowserManager bounds idle detail contexts and recycles after maxDetailPagesPerContext', async () => {
  let closed = 0;
  let created = 0;
  const fakeChromium = {
    launch: async () => ({
      isConnected: () => true,
      once: () => {},
      close: async () => {},
      newContext: async () => {
        created += 1;
        return {
          newPage: async () => ({
            isClosed: () => false,
            setDefaultNavigationTimeout: () => {},
            setDefaultTimeout: () => {}
          }),
          close: async () => { closed += 1; }
        };
      }
    })
  };
  const manager = new BrowserManager({
    installChromiumDohPolicy: false,
    locale: 'en-US',
    navigationTimeoutMs: 1000,
    loadingTimeoutMs: 1000,
    detailConcurrency: 1,
    maxIdleDetailPages: 1,
    maxDetailPagesPerContext: 2
  }, fakeChromium);

  const s1 = await manager.borrowDetailPage();
  assert.equal(s1.uses, 1);
  manager.releaseDetailPage(s1);
  const s2 = await manager.borrowDetailPage();
  assert.equal(s2, s1);
  assert.equal(s2.uses, 2);
  manager.releaseDetailPage(s2);
  await new Promise((resolve) => setTimeout(resolve, 10));
  assert.equal(closed, 1, 'context must be closed/recycled after maxDetailPagesPerContext uses');
  assert.equal(manager.idleDetailPages.length, 0);

  // Also ensure excess idle pages above maxIdleDetailPages are closed.
  const a = await manager.borrowDetailPage();
  const b = await manager.borrowDetailPage();
  manager.releaseDetailPage(a);
  manager.releaseDetailPage(b);
  await new Promise((resolve) => setTimeout(resolve, 10));
  assert.equal(manager.idleDetailPages.length, 1);
  assert.equal(closed, 2);
  assert.equal(created, 3);
  await manager.close();
});

test('T11.4 stale yielded child does not exclude its eligible sibling once other group was served more recently', () => {
  const { pickFairEligible } = require('../copilot-scheduler/src/scheduler');
  const groupById = new Map([
    ['child-a1', 'parent-a'],
    ['child-a2', 'parent-a'],
    ['child-b1', 'parent-b']
  ]);
  const eligible = [
    { copilotId: 'child-a1', position: 1, copilot: { status: 'paused', pauseReason: 'preparation_yield' } },
    { copilotId: 'child-a2', position: 2, copilot: { status: 'queued' } },
    { copilotId: 'child-b1', position: 3, copilot: { status: 'queued' } }
  ];
  // Once parent-b has been served more recently (500 > 100), parent-a is NOT excluded.
  const picked = pickFairEligible(eligible, groupById, new Set(), {
    lastServedAtByGroup: new Map([['parent-a', 100], ['parent-b', 500]])
  });
  assert.equal(picked.copilotId, 'child-a1');
  // When both are equally recently served (100 === 100), parent-a yields to parent-b.
  const yieldedPick = pickFairEligible(eligible, groupById, new Set(), {
    lastServedAtByGroup: new Map([['parent-a', 100], ['parent-b', 100]])
  });
  assert.equal(yieldedPick.copilotId, 'child-b1');
});
