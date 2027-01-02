'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { DependencyError } = require('../src/errors');
const { createTestService, createFixedClock } = require('./helpers');

const retryAt = '2026-01-01T00:01:00.000Z';

test('country quota wait releases its lease, does not retry, and resumes the same M01 job after eligibility', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const c = createTestService({ clock });
  let countryStatus = 'waiting_quota';
  const statusJobIds = [];
  c.clients.geographic.getJobStatus = async (jobId) => {
    statusJobIds.push(jobId);
    return {
      jobId,
      status: countryStatus,
      quotaWait: countryStatus === 'waiting_quota'
        ? { reason: 'PROVIDER_QUOTA_WAIT', period: 'hourly', retryAt }
        : undefined
    };
  };
  const waiting = await c.service.registerCopilot({ country: 'MA', keyword: 'dentist' });

  await c.service.tick({ now: clock.now(), reason: 'country-quota-wait' });

  let detail = await c.service.getCopilotDetail(waiting.copilotId);
  let geographic = detail.stages.find((stage) => stage.stage === 'geographic');
  assert.equal(detail.status, 'waiting_for_dependencies');
  assert.equal(detail.retryAfter, retryAt);
  assert.equal(detail.activeLease, null);
  assert.equal(geographic.status, 'waiting_for_dependencies');
  assert.equal(geographic.attemptCount, 0);
  assert.equal(geographic.checkpoint.geographicJobId, c.ids.job);
  assert.deepEqual(geographic.checkpoint.quotaWait, {
    reason: 'PROVIDER_QUOTA_WAIT',
    period: 'hourly',
    providerCode: null,
    retryAt
  });
  assert.equal((await c.repository.listActiveRetries(waiting.copilotId)).length, 0);
  assert.equal(statusJobIds.length, 1);
  assert.equal((await c.repository.getQueue()).some((entry) => entry.copilotId === waiting.copilotId), true);

  // The due wait is skipped while another Copilot is eligible.
  c.clientState.cityResult = { status: 'ambiguous', candidateCount: 2, warnings: [] };
  const other = await c.service.registerCopilot({
    country: 'FR', city: 'Paris', keyword: 'bakery'
  });
  await c.service.tick({ now: clock.now(), reason: 'run-other-copilot' });
  assert.ok(c.calls.some((call) =>
    call.name === 'geographic.discoverCity' && call.args[0].city === 'Paris'));
  assert.equal(statusJobIds.length, 1, 'M01 must not be polled before retryAt');
  assert.equal((await c.repository.getCopilot(other.copilotId)).status, 'blocked');

  countryStatus = 'complete';
  clock.advance(60000);
  await c.service.tick({ now: clock.now(), reason: 'resume-country-discovery' });
  detail = await c.service.getCopilotDetail(waiting.copilotId);
  geographic = detail.stages.find((stage) => stage.stage === 'geographic');
  assert.deepEqual(statusJobIds, [c.ids.job, c.ids.job]);
  assert.equal(geographic.status, 'completed');
  assert.equal(geographic.checkpoint.geographicJobId, c.ids.job);
  assert.equal(geographic.checkpoint.quotaWait, undefined);
  assert.ok(c.calls.some((call) => call.name === 'planner.createPlan'),
    'completed geography must continue through M03');
  assert.equal((await c.repository.listActiveRetries(waiting.copilotId)).length, 0);
});

test('city quota wait survives an M08 service restart and resumes the existing M01 job', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const first = createTestService({ clock });
  let cityStatusCalls = [];
  let cityPostCalls = 0;
  let cityStatus = 'waiting_quota';
  first.clients.geographic.discoverCity = async () => {
    cityPostCalls += 1;
    throw new DependencyError('GeoNames quota unavailable', {
      service: 'geographic-discovery',
      statusCode: 503,
      dependsOnCode: 'PROVIDER_QUOTA_WAIT',
      details: {
        jobId: 'city-discovery-77',
        status: 'waiting_quota',
        quotaWait: { reason: 'PROVIDER_QUOTA_WAIT', period: 'daily', retryAt }
      }
    });
  };
  first.clients.geographic.getCityStatus = async (jobId) => {
    cityStatusCalls.push(jobId);
    return cityStatus === 'waiting_quota'
      ? {
        jobId, status: 'waiting_quota',
        quotaWait: { reason: 'PROVIDER_QUOTA_WAIT', period: 'daily', retryAt }
      }
      : {
        jobId, status: 'resolved',
        resolvedCity: { name: 'Casablanca', geonameId: 2553604, boundary: { available: true } },
        neighborhoods: []
      };
  };
  const copilot = await first.service.registerCopilot({
    country: 'MA', city: 'Casablanca', keyword: 'dentist'
  });
  await first.service.tick({ now: clock.now(), reason: 'city-quota-wait' });

  const second = createTestService({
    clock,
    repository: first.repository,
    clients: first.clients
  });
  await second.service.reconcile({ now: clock.now() });
  await second.service.tick({ now: clock.now(), reason: 'restart-before-eligibility' });
  assert.deepEqual(cityStatusCalls, []);
  let detail = await second.service.getCopilotDetail(copilot.copilotId);
  assert.equal(detail.status, 'waiting_for_dependencies');
  assert.equal(detail.stages.find((stage) => stage.stage === 'geographic')
    .checkpoint.geographicJobId, 'city-discovery-77');
  assert.equal((await second.repository.listActiveRetries(copilot.copilotId)).length, 0);

  cityStatus = 'resolved';
  clock.advance(60000);
  await second.service.tick({ now: clock.now(), reason: 'city-quota-recovered' });
  detail = await second.service.getCopilotDetail(copilot.copilotId);
  assert.deepEqual(cityStatusCalls, ['city-discovery-77']);
  assert.equal(detail.stages.find((stage) => stage.stage === 'geographic').status, 'completed');
  assert.equal(cityPostCalls, 1, 'recovery must poll the saved job instead of creating another');
  assert.ok(first.calls.some((call) => call.name === 'planner.createPlan'),
    'resolved geography must continue through M03');
});

test('partial country results and incomplete city results cannot advance to search planning', async () => {
  const country = createTestService({
    clock: createFixedClock('2026-01-01T00:00:00.000Z')
  });
  country.clients.geographic.getJobStatus = async (jobId) => ({
    jobId, status: 'partial', completedPartitions: 1, pendingPartitions: 2
  });
  const countryCopilot = await country.service.registerCopilot({
    country: 'MA', keyword: 'dentist'
  });
  await country.service.tick({ now: country.clock.now(), reason: 'unpublished-country-result' });
  assert.notEqual((await country.repository.getCopilot(countryCopilot.copilotId)).status, 'completed');
  assert.equal(country.calls.some((call) => call.name === 'planner.createPlan'), false);

  const city = createTestService({
    clock: createFixedClock('2026-01-01T00:00:00.000Z')
  });
  city.clientState.cityResult = { status: 'incomplete', candidateCount: 0, warnings: [] };
  const cityCopilot = await city.service.registerCopilot({
    country: 'MA', city: 'Casablanca', keyword: 'dentist'
  });
  await city.service.tick({ now: city.clock.now(), reason: 'incomplete-city-result' });
  assert.equal((await city.repository.getCopilot(cityCopilot.copilotId)).status, 'blocked');
  assert.equal(city.calls.some((call) => call.name === 'planner.createPlan'), false);
});

test('a refresh waits on its own M01 job instead of accepting an older published dataset', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const c = createTestService({ clock });
  const refreshJobId = 'current-refresh-job';
  const olderPublishedJobId = 'previous-published-job';
  let status = 'waiting_quota';
  c.clients.geographic.discover = async (body) => {
    assert.equal(body.refresh, true);
    return { jobId: refreshJobId, status: 'queued' };
  };
  const polled = [];
  c.clients.geographic.getJobStatus = async (jobId) => {
    polled.push(jobId);
    if (jobId === olderPublishedJobId) return { jobId, status: 'complete' };
    return {
      jobId,
      status,
      quotaWait: status === 'waiting_quota'
        ? { reason: 'PROVIDER_QUOTA_WAIT', period: 'hourly', retryAt }
        : undefined
    };
  };
  const copilot = await c.service.registerCopilot({
    country: 'MA',
    keyword: 'dentist',
    completionConditions: { refresh: true }
  });

  await c.service.tick({ now: clock.now(), reason: 'refresh-quota-wait' });
  let stage = await c.repository.getStage(copilot.copilotId, 'geographic');
  assert.equal(stage.status, 'waiting_for_dependencies');
  assert.equal(stage.checkpoint.geographicJobId, refreshJobId);
  assert.deepEqual(polled, [refreshJobId]);
  assert.equal(c.calls.some((call) => call.name === 'planner.createPlan'), false);

  status = 'complete';
  clock.advance(60000);
  await c.service.tick({ now: clock.now(), reason: 'refresh-quota-recovered' });
  stage = await c.repository.getStage(copilot.copilotId, 'geographic');
  assert.equal(stage.status, 'completed');
  assert.deepEqual(polled, [refreshJobId, refreshJobId]);
  assert.equal(polled.includes(olderPublishedJobId), false);
  assert.ok(c.calls.some((call) => call.name === 'planner.createPlan'));
});
