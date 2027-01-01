'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { createTestService, createFixedClock } = require('./helpers');
const { DependencyError } = require('../src/errors');

test('quota wait releases the lease, preserves attempts, admits another Copilot and resumes on deadline', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const { service, clients, repository } = createTestService({ clock });
  const realDiscover = clients.geographic.discoverCity;
  const retryAt = new Date(clock.now().getTime() + 3_600_000);
  clients.geographic.discoverCity = async ({ city, country }) => {
    if (city === 'Rabat') {
      throw new DependencyError('GeoNames quota exceeded', {
        service: 'geographic-discovery', statusCode: 503,
        dependsOnCode: 'PROVIDER_QUOTA_EXCEEDED',
        details: { retryAt: retryAt.toISOString(), providerCode: 19 }
      });
    }
    return realDiscover({ city, country });
  };
  const waiting = await service.registerCopilot({ country: 'MA', city: 'Rabat', keyword: 'dentist' });
  const healthy = await service.registerCopilot({ country: 'MA', city: 'Casablanca', keyword: 'dentist' });
  await service.tick({ now: clock.now(), reason: 'quota' });
  let detail = await service.getCopilotDetail(waiting.copilotId);
  assert.equal(detail.status, 'retrying');
  assert.equal(detail.activeLease, null);
  assert.equal(new Date(detail.retryAfter).getTime(), retryAt.getTime());
  const stage = await repository.getStage(waiting.copilotId, 'geographic');
  assert.equal(stage.status, 'waiting_for_dependencies');
  assert.equal(stage.attemptCount, 0);
  await service.tick({ now: clock.now(), reason: 'healthy' });
  const healthyDetail = await service.getCopilotDetail(healthy.copilotId);
  assert.equal(healthyDetail.stages.find((item) => item.stage === 'geographic').status, 'completed');
  assert.equal((await service.getCopilotDetail(waiting.copilotId)).status, 'retrying');
  await service.pauseCopilot(healthy.copilotId);
  await service.tick({ now: clock.now(), reason: 'release-healthy' });
  clients.geographic.discoverCity = realDiscover;
  clock.advance(3_600_001);
  await service.tick({ now: clock.now(), reason: 'provider-recovered' });
  detail = await service.getCopilotDetail(waiting.copilotId);
  assert.equal(detail.stages.find((item) => item.stage === 'geographic').status, 'completed');
  assert.equal((await repository.getStage(waiting.copilotId, 'geographic')).attemptCount, 0);
});

test('unpublished partial country discovery never starts M03', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const { service, clientState, repository } = createTestService({ clock });
  clientState.geographicStatus = 'partial';
  const copilot = await service.registerCopilot({ country: 'MA', keyword: 'dentist' });
  await service.tick({ now: clock.now(), reason: 'partial-discovery' });
  const geographic = await repository.getStage(copilot.copilotId, 'geographic');
  const planner = await repository.getStage(copilot.copilotId, 'search_plan');
  assert.notEqual(geographic.status, 'completed');
  assert.equal(planner.startedAt, null);
  assert.equal((await service.getCopilotDetail(copilot.copilotId)).status, 'retrying');
});

test('country discovery quota wait releases its lease without starting M03 or consuming retries', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const { service, clientState, repository } = createTestService({ clock });
  clientState.geographicStatus = 'waiting_provider';
  clientState.geographicRetryAt = new Date(clock.now().getTime() + 3_600_000).toISOString();
  const copilot = await service.registerCopilot({ country: 'MA', keyword: 'dentist' });
  await service.tick({ now: clock.now(), reason: 'country-quota' });
  const detail = await service.getCopilotDetail(copilot.copilotId);
  assert.equal(detail.status, 'retrying');
  assert.equal(detail.activeLease, null);
  assert.equal(new Date(detail.retryAfter).toISOString(), clientState.geographicRetryAt);
  assert.equal((await repository.getStage(copilot.copilotId, 'geographic')).attemptCount, 0);
  assert.equal((await repository.getStage(copilot.copilotId, 'search_plan')).startedAt, null);
});
