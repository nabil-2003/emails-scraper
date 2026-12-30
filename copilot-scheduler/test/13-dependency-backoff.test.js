'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { createTestService, createFixedClock, testConfig } = require('./helpers');

test('shared M07 deadline survives scheduler restart and allows one recovery probe', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00Z');
  const c = createTestService({ clock, config: testConfig({ retryMaxDelayMs: 300000 }) });
  const ids = [];
  for (const city of ['Casablanca', 'Rabat']) {
    const copilot = await c.service.registerCopilot({ country: 'MA', city, keyword: 'dentist' });
    ids.push(copilot.copilotId);
    for (const stage of ['geographic', 'search_plan', 'coverage']) {
      await c.repository.updateStage(copilot.copilotId, stage, { status: 'completed',
        externalId: stage === 'coverage' ? c.ids.coverage : c.ids.plan,
        checkpoint: stage === 'coverage' ? { coverageMode: 'm05', coverageId: c.ids.coverage } : {} }, { now: clock.now() });
    }
  }
  const next = new Date(clock.now().getTime() + 300000);
  await c.repository.deferDependency('email-extractor', next, { code: 'DEPENDENCY_UNAVAILABLE' }, clock.now());
  let probes = 0;
  c.clients.extractor.health = async () => { probes++; return { status: 'ok' }; };
  const restarted = createTestService({ clock, repository: c.repository, clients: c.clients,
    config: testConfig({ retryMaxDelayMs: 300000 }) });
  for (const id of ids) {
    const result = await restarted.service.pipeline.advance({ copilotId: id, enrichmentOnly: true, now: clock.now() });
    assert.equal(result.status, 'retry');
    assert.equal(new Date(result.retry.nextAttemptAt).getTime(), next.getTime());
  }
  assert.equal(probes, 0);
  clock.advance(300001);
  await restarted.service.pipeline.advance({ copilotId: ids[0], enrichmentOnly: true, now: clock.now() });
  assert.equal(probes, 1);
  assert.equal(await c.repository.getDependencyBackoff('email-extractor'), null);
});

test('prolonged shared outage schedules one probe per deadline without per-Copilot retry increments', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00Z');
  const c = createTestService({ clock, config: testConfig({ retryMaxDelayMs: 300000 }) });
  const ids = [];
  for (const city of ['Casablanca', 'Rabat']) {
    const item = await c.service.registerCopilot({ country: 'MA', city, keyword: 'dentist' });
    ids.push(item.copilotId);
    for (const stage of ['geographic', 'search_plan', 'coverage']) {
      await c.repository.updateStage(item.copilotId, stage, { status: 'completed',
        externalId: stage === 'coverage' ? c.ids.coverage : c.ids.plan,
        checkpoint: stage === 'coverage' ? { coverageMode: 'm05', coverageId: c.ids.coverage } : {} }, { now: clock.now() });
    }
  }
  await c.repository.deferDependency('email-extractor', new Date(clock.now().getTime() + 300000), {}, clock.now());
  let probes = 0;
  c.clients.extractor.health = async () => { probes++; throw new Error('offline'); };
  for (let cycle = 0; cycle < 3; cycle++) {
    for (const id of ids) {
      const result = await c.service.pipeline.advance({ copilotId: id, enrichmentOnly: true, now: clock.now() });
      assert.equal(result.status, 'retry');
      assert.equal(await c.repository.getRetryState(`${id}:extraction`), null);
    }
    clock.advance(300001);
  }
  assert.equal(probes, 2);
});

test('releasing lease waits for shared M07 probe and reconciles after recovery', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00Z');
  const c = createTestService({ clock, config: testConfig({ retryMaxDelayMs: 300000 }) });
  const item = await c.service.registerCopilot({ country: 'MA', city: 'Rabat', keyword: 'dentist' });
  await c.service.scheduler.tick(clock.now());
  const lease = await c.repository.getActiveLeaseForCopilot(item.copilotId);
  await c.repository.insertExternalJob({ copilotId: item.copilotId, stage: 'extraction',
    kind: 'm07.extraction_job', requestKey: 'test', status: 'running', now: clock.now() });
  await c.repository.markLeaseReleasing({ leaseId: lease.leaseId, reason: 'user_pause', now: clock.now() });
  await c.repository.deferDependency('email-extractor', new Date(clock.now().getTime() + 300000), {}, clock.now());
  let releases = 0;
  c.service.pipeline.handleReleasing = async () => { releases++; return { status: 'pending' }; };
  await c.service.tick({ now: clock.now(), reason: 'outage' });
  assert.equal(releases, 0);
  clock.advance(300001);
  let probes = 0;
  c.clients.extractor.health = async () => { probes++; return { status: 'ok' }; };
  await c.service.tick({ now: clock.now(), reason: 'restored' });
  assert.equal(probes, 1);
  assert.equal(releases, 1);
});
