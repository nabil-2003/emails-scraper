'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { createTestService, createFixedClock, testConfig } = require('./helpers');

function now(clock) {
  return clock.now();
}

function prepareCityCoverage(clientState, ids) {
  clientState.coverage.status = 'converged';
  clientState.coverage.convergenceReason = 'covered';
  clientState.coverageMetrics = { businesses: 2, websites: 3, groups: [] };
  clientState.businesses = [
    {
      businessId: ids.business1,
      canonicalName: 'Alpha Dental',
      countryCode: 'MA',
      city: 'Casablanca',
      websiteUrlPrimary: 'https://alpha-dental.test'
    },
    {
      businessId: ids.business2,
      canonicalName: 'Beta Dental',
      countryCode: 'MA',
      city: 'Casablanca',
      websiteUrlPrimary: 'https://beta-dental.test'
    }
  ];
  clientState.leads = [
    {
      businessId: ids.business1,
      companyName: 'Alpha Dental',
      website: { normalizedUrl: 'https://alpha-dental.test' },
      validationStatus: 'domain_valid',
      qualityScore: 90,
      preferredEmail: {
        emailId: ids.email1,
        email: 'contact@alpha-dental.test',
        sourceUrl: 'https://alpha-dental.test/contact',
        validationStatus: 'domain_valid',
        associationStatus: 'associated',
        qualityScore: 95
      }
    }
  ];
}

function completeRunningJobs(clientState) {
  for (const job of clientState.dedupJobs.values()) {
    if (job.status === 'running') job.status = 'completed';
  }
  for (const job of clientState.extractionJobs.values()) {
    if (job.status === 'running') job.status = 'completed';
  }
}

async function completeCityCopilot(service, clock, clientState, ids, keyword = 'dentist') {
  const registered = await service.registerCopilot({
    country: 'MA', city: 'Casablanca', keyword
  });
  for (let attempt = 0; attempt < 12; attempt += 1) {
    await service.tick({ now: now(clock), reason: 'test' });
    await service.enrich({ now: now(clock) });
    completeRunningJobs(clientState);
    const detail = await service.getCopilotDetail(registered.copilotId);
    if (detail.status === 'completed') return registered.copilotId;
  }
  throw new Error('City Copilot did not complete within the deterministic tick budget');
}

test('city pipeline discovers progressively through M01 -> M03 -> M05/M04 -> M06 -> M07 and completes naturally', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const context = createTestService({ clock });
  const { service, clientState, repository, ids, calls } = context;
  prepareCityCoverage(clientState, ids);
  const copilot = await service.registerCopilot({
    country: 'MA', city: 'Casablanca', keyword: 'dentist'
  });

  // Tick 1: geographic resolution completes and the M03 plan is requested.
  await service.tick({ now: now(clock), reason: 'test' });
  await service.enrich({ now: now(clock) });
  let detail = await service.getCopilotDetail(copilot.copilotId);
  assert.equal(detail.status, 'running');
  assert.equal(detail.stages.find((stage) => stage.stage === 'geographic').status, 'completed');
  assert.equal(detail.stages.find((stage) => stage.stage === 'search_plan').status, 'running');
  assert.ok(calls.some((call) => call.name === 'geographic.discoverCity'));
  assert.ok(calls.some((call) => call.name === 'planner.createPlan'));

  // Tick 2: the plan completes and the M05 city coverage session is created.
  await service.tick({ now: now(clock), reason: 'test' });
  await service.enrich({ now: now(clock) });
  detail = await service.getCopilotDetail(copilot.copilotId);
  assert.equal(detail.stages.find((stage) => stage.stage === 'search_plan').status, 'completed');
  assert.equal(detail.stages.find((stage) => stage.stage === 'coverage').status, 'running');
  assert.ok(calls.some((call) => call.name === 'coverage.create'));
  assert.equal(detail.status, 'running');

  // Tick 3: coverage converges and M06 starts. Existing canonical members
  // already allowed business-scoped M07 enrichment on tick 2.
  await service.tick({ now: now(clock), reason: 'test' });
  await service.enrich({ now: now(clock) });
  detail = await service.getCopilotDetail(copilot.copilotId);
  assert.equal(detail.stages.find((stage) => stage.stage === 'coverage').status, 'completed');
  assert.equal(detail.stages.find((stage) => stage.stage === 'deduplication').status, 'running');
  assert.equal(clientState.dedupJobs.size, 1);
  assert.equal(clientState.extractionJobs.size, 1);
  const historicalExtraction = calls.filter(call => call.name === 'extractor.createJob');
  assert.equal(historicalExtraction.length, 1);
  assert.equal(historicalExtraction[0].args[0].filters.businessId, ids.business1);
  assert.equal(historicalExtraction[0].args[0].filters.sourceSessionId, undefined);
  const firstDedupJobId = [...clientState.dedupJobs.keys()][0];
  const firstDedupStage = await repository.getStage(copilot.copilotId, 'deduplication');
  assert.equal(firstDedupStage.checkpoint.completedWaves || 0, 0);
  assert.equal(firstDedupStage.checkpoint.activeJobExternalId, firstDedupJobId);
  assert.equal(detail.status, 'running');
  assert.equal(detail.completion.safe, false);

  // Tick 4: M06 completes while the existing first-business extraction
  // remains active; membership refresh must not submit a duplicate job.
  clientState.dedupJobs.get(firstDedupJobId).status = 'completed';
  await service.tick({ now: now(clock), reason: 'test' });
  await service.enrich({ now: now(clock) });
  detail = await service.getCopilotDetail(copilot.copilotId);
  assert.equal(detail.counts.businesses, 2);
  // Qualified results refresh while the first M07 job is still running.
  assert.equal(detail.counts.leadMembers, 1);
  assert.equal(clientState.extractionJobs.size, 1);
  const dedupStage = detail.stages.find((stage) => stage.stage === 'deduplication');
  assert.equal(dedupStage.checkpoint.completedWaves, 1);
  assert.equal(dedupStage.checkpoint.processedInput, 2);
  const extractionStage = detail.stages.find((stage) => stage.stage === 'extraction');
  assert.deepEqual(extractionStage.checkpoint.activeBusinessIds, [ids.business1]);
  assert.equal(extractionStage.checkpoint.activeJobExternalId, [...clientState.extractionJobs.keys()][0]);
  assert.equal(detail.status, 'running');

  // Tick 5: extraction wave 1 completes and refreshes lead membership; the
  // completed coverage termination lets M06 finalize.
  const extractionJobId = [...clientState.extractionJobs.keys()][0];
  clientState.extractionJobs.get(extractionJobId).status = 'completed';
  await service.tick({ now: now(clock), reason: 'test' });
  await service.enrich({ now: now(clock) });
  detail = await service.getCopilotDetail(copilot.copilotId);
  assert.equal(detail.counts.leadMembers, 1);
  assert.equal(detail.stages.find((stage) => stage.stage === 'deduplication').status, 'completed');
  assert.equal(detail.stages.find((stage) => stage.stage === 'extraction').status, 'running');
  assert.equal(detail.status, 'running');

  // Tick 6: the second verified member requires its own extraction job.
  await service.tick({ now: now(clock), reason: 'test' });
  await service.enrich({ now: now(clock) });
  detail = await service.getCopilotDetail(copilot.copilotId);
  assert.equal(detail.status, 'running');
  assert.equal(clientState.extractionJobs.size, 2);
  const businessRequests = calls.filter(call => call.name === 'extractor.createJob');
  assert.deepEqual(businessRequests.map(call => call.args[0].filters.businessId),
    [ids.business1, ids.business2]);
  assert.ok(businessRequests.every(call => call.args[0].filters.sourceSessionId === undefined));
  const secondJobId = [...clientState.extractionJobs.keys()][1];
  clientState.extractionJobs.get(secondJobId).status = 'completed';

  // Tick 7 persists the second result and completes all accounted members.
  await service.tick({ now: now(clock), reason: 'test' });
  await service.enrich({ now: now(clock) });
  detail = await service.getCopilotDetail(copilot.copilotId);
  assert.equal(detail.status, 'completed');
  assert.equal(detail.completionType, 'natural');
  assert.equal(detail.completionReason, 'coverage_exhausted');
  assert.equal(detail.activeLease, null);
  assert.equal(detail.completion.safe, true);
  assert.equal(detail.completion.allStagesDone, true);
  assert.equal(detail.completion.activeExternalJobs, 0);
  assert.equal(detail.completion.activeRetries, 0);
  assert.equal(detail.completion.activeBlockingConditions, 0);
  const queue = await service.getQueue();
  assert.equal(queue.total, 0);
});

test('country pipeline schedules M06/M07 progressively while M04 country execution is still running', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const { service, clientState, ids, calls } = createTestService({ clock });
  prepareCityCoverage(clientState, ids); // reuse businesses/leads; coverage is not used for country mode
  clientState.plan = {
    planId: ids.plan, status: 'complete', phase: 'complete',
    pendingJobs: 0, runningJobs: 0, succeededJobs: 2, failedJobs: 0,
    searchJobsGenerated: 2
  };
  const copilot = await service.registerCopilot({
    country: 'MA', keyword: 'dentist'
  });

  // Tick 1: M01 country discovery finishes and M03 plan creation starts.
  await service.tick({ now: now(clock), reason: 'test' });
  await service.enrich({ now: now(clock) });
  let detail = await service.getCopilotDetail(copilot.copilotId);
  assert.equal(detail.stages.find((stage) => stage.stage === 'geographic').status, 'completed');
  assert.equal(detail.stages.find((stage) => stage.stage === 'search_plan').status, 'running');
  assert.ok(calls.some((call) => call.name === 'geographic.discover'));

  // Tick 2: M03 completes and M04 is started directly through the Maps Worker.
  await service.tick({ now: now(clock), reason: 'test' });
  await service.enrich({ now: now(clock) });
  detail = await service.getCopilotDetail(copilot.copilotId);
  assert.equal(detail.stages.find((stage) => stage.stage === 'search_plan').status, 'completed');
  assert.equal(detail.stages.find((stage) => stage.stage === 'coverage').status, 'running');
  assert.ok(calls.some((call) => call.name === 'mapsWorker.start' && call.args[0] === ids.plan));
  assert.equal(clientState.worker.active, true);
  assert.equal(clientState.worker.planId, ids.plan);
  assert.equal(clientState.dedupJobs.size, 0);

  // Tick 3: M04 execution is still active, but observed input triggers M06 wave 1.
  await service.tick({ now: now(clock), reason: 'test' });
  await service.enrich({ now: now(clock) });
  detail = await service.getCopilotDetail(copilot.copilotId);
  const coverage = detail.stages.find((stage) => stage.stage === 'coverage');
  assert.equal(coverage.status, 'running');
  assert.equal(coverage.metrics.completedJobs, 2);
  assert.equal(clientState.worker.active, true);
  assert.equal(clientState.dedupJobs.size, 1);
  assert.equal(detail.status, 'running');
  assert.equal(detail.completion.safe, false);

  // Tick 4: M06 wave 1 completes while M04 is still active; M07 starts
  // extracting the first deduplicated business before country execution ends.
  const dedupJobId = [...clientState.dedupJobs.keys()][0];
  clientState.dedupJobs.get(dedupJobId).status = 'completed';
  await service.tick({ now: now(clock), reason: 'test' });
  await service.enrich({ now: now(clock) });
  detail = await service.getCopilotDetail(copilot.copilotId);
  assert.equal(detail.stages.find((stage) => stage.stage === 'coverage').status, 'running');
  assert.equal(detail.stages.find((stage) => stage.stage === 'deduplication').status, 'running');
  assert.equal(detail.stages.find((stage) => stage.stage === 'extraction').status, 'running');
  assert.equal(clientState.extractionJobs.size, 1);
  const lastExtractionCall = [...calls].reverse().find((call) => call.name === 'extractor.createJob');
  assert.ok(lastExtractionCall);
  assert.equal(lastExtractionCall.args[0].filters.businessId, ids.business1);
  assert.equal(lastExtractionCall.args[0].mode, 'incremental');
  assert.equal(detail.status, 'running');
  assert.equal(detail.completion.safe, false);
});

test('transient dependency error classification distinguishes permanent, transient, ambiguous and ownership', () => {
  const { classifyError } = require('../src/pipeline');
  const { DependencyError } = require('../src/errors');

  const permanent = classifyError(new DependencyError('bad request', {
    service: 'search-planner', statusCode: 400, dependsOnCode: 'INVALID_INPUT', retryable: false
  }));
  assert.equal(permanent.category, 'permanent');
  assert.equal(permanent.retryable, false);

  const transient503 = classifyError(new DependencyError('unavailable', {
    service: 'maps-worker', statusCode: 503, dependsOnCode: 'DEPENDENCY_UNAVAILABLE', retryable: true
  }));
  assert.equal(transient503.category, 'transient');
  assert.equal(transient503.retryable, true);

  const ambiguous = classifyError(new DependencyError('timed out', {
    service: 'maps-worker', statusCode: 504, dependsOnCode: 'DEPENDENCY_TIMEOUT', retryable: true
  }));
  assert.equal(ambiguous.category, 'ambiguous');
  assert.equal(ambiguous.retryable, true);

  const ownership = classifyError(new DependencyError('busy', {
    service: 'maps-worker', statusCode: 409, dependsOnCode: 'WORKER_BUSY', retryable: true
  }));
  assert.equal(ownership.category, 'ownership');
  assert.equal(ownership.retryable, true);
});

test('transient dependency timeouts defer recovery instead of permanently failing a Copilot', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const config = testConfig({ maxRetries: 2, retryBaseMs: 1000, retryMaxDelayMs: 5000 });
  const { service, clients, repository } = createTestService({ clock, config });
  const { DependencyError } = require('../src/errors');
  const originalDiscover = clients.geographic.discoverCity;
  clients.geographic.discoverCity = async () => {
    throw new DependencyError('geo timeout', {
      service: 'geographic-discovery', statusCode: 504,
      dependsOnCode: 'DEPENDENCY_TIMEOUT', retryable: true
    });
  };
  const copilot = await service.registerCopilot({
    country: 'MA', city: 'Casablanca', keyword: 'dentist'
  });

  // Attempt 1 -> retrying
  await service.tick({ now: now(clock), reason: 'attempt-1' });
  let detail = await service.getCopilotDetail(copilot.copilotId);
  assert.notEqual(detail.status, 'failed');

  // Attempt 2 (exhausts maxRetries) -> deferred recovery, NOT permanent failure
  clock.advance(10000);
  await service.tick({ now: now(clock), reason: 'attempt-2' });
  detail = await service.getCopilotDetail(copilot.copilotId);
  assert.notEqual(detail.status, 'failed');
  const geoStage = await repository.getStage(copilot.copilotId, 'geographic');
  assert.equal(geoStage.status, 'waiting_for_dependencies');
  assert.equal(geoStage.checkpoint.recoveryDeferred, true);

  // Dependency recovers -> Copilot resumes and progresses without losing checkpoints.
  clients.geographic.discoverCity = originalDiscover;
  clock.advance(10000);
  await service.tick({ now: now(clock), reason: 'recovered' });
  detail = await service.getCopilotDetail(copilot.copilotId);
  assert.notEqual(detail.status, 'failed');
});

test('permanent HTTP 400 error transitions stage to failed immediately without retry loop', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const config = testConfig({ maxRetries: 5, retryBaseMs: 1000, retryMaxDelayMs: 5000 });
  const { service, clients, repository } = createTestService({ clock, config });
  const { DependencyError } = require('../src/errors');
  let callCount = 0;
  clients.geographic.discoverCity = async () => {
    callCount += 1;
    throw new DependencyError('invalid city', {
      service: 'geographic-discovery', statusCode: 400,
      dependsOnCode: 'INVALID_REQUEST', retryable: false
    });
  };
  const copilot = await service.registerCopilot({
    country: 'MA', city: 'Casablanca', keyword: 'dentist'
  });

  await service.tick({ now: now(clock), reason: 'permanent' });
  assert.equal(callCount, 1);
  const geoStage = await repository.getStage(copilot.copilotId, 'geographic');
  assert.equal(geoStage.status, 'failed');
  assert.equal(geoStage.lastError.category, 'permanent');
  assert.equal(geoStage.lastError.code, 'INVALID_REQUEST');
});

test('retryable stage failures use persisted exponential backoff and fail only after retries are exhausted', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const config = testConfig({ maxRetries: 2, retryBaseMs: 1000, retryMaxDelayMs: 10000 });
  const { service, clientState, repository, calls } = createTestService({ clock, config });
  clientState.coverage.status = 'failed';
  clientState.coverage.error = { message: 'coverage crashed' };
  const copilot = await service.registerCopilot({
    country: 'MA', city: 'Casablanca', keyword: 'dentist'
  });

  await service.tick({ now: now(clock), reason: 'test' }); // geo + plan create
  await service.enrich({ now: now(clock) });
  await service.tick({ now: now(clock), reason: 'test' }); // plan done + coverage create
  await service.enrich({ now: now(clock) });
  await service.tick({ now: now(clock), reason: 'test' }); // coverage failed -> retry 1
  await service.enrich({ now: now(clock) });

  let detail = await service.getCopilotDetail(copilot.copilotId);
  assert.equal(detail.status, 'retrying');
  assert.ok(detail.retryAfter);
  const retryingLease = detail.activeLease;
  assert.equal(retryingLease, null);
  const coverageStage = detail.stages.find((stage) => stage.stage === 'coverage');
  assert.equal(coverageStage.status, 'waiting_for_dependencies');
  assert.equal(coverageStage.lastError.code, 'COVERAGE_FAILED');
  const retries = await repository.listActiveRetries(copilot.copilotId);
  assert.equal(retries.length, 1);
  assert.equal(retries[0].attemptCount, 1);
  assert.equal(retries[0].status, 'retrying');
  const queued = await service.getQueue();
  assert.deepEqual(queued.items.map((item) => item.copilotId), [copilot.copilotId]);
  const retryAt = new Date(retries[0].nextAttemptAt).getTime();

  // Just before backoff expiry the retrying Copilot is not eligible.
  clock.advance(999);
  await service.tick({ now: now(clock), reason: 'test' });
  await service.enrich({ now: now(clock) });
  detail = await service.getCopilotDetail(copilot.copilotId);
  assert.equal(detail.status, 'retrying');
  assert.equal(detail.activeLease, null);

  // At the persisted nextAttemptAt the coverage session is resumed and the
  // pipeline continues from its checkpoint.
  clock.advance(1);
  assert.equal(clock.now().getTime(), retryAt);
  await service.tick({ now: now(clock), reason: 'test' });
  await service.enrich({ now: now(clock) });
  detail = await service.getCopilotDetail(copilot.copilotId);
  assert.equal(detail.status, 'running');
  assert.ok(detail.activeLease);
  assert.ok(calls.some((call) => call.name === 'coverage.resume'));
  assert.ok(calls.some((call) => call.name === 'mapsWorker.start'));
  assert.equal(detail.stages.find((stage) => stage.stage === 'coverage').status, 'running');

  // The next failure exhausts the configured attempts and fails the Copilot
  // after cooperative Maps Worker release completes.
  clientState.coverage.status = 'failed';
  await service.tick({ now: now(clock), reason: 'test' });
  await service.tick({ now: now(clock), reason: 'confirm-release' });
  await service.enrich({ now: now(clock) });
  detail = await service.getCopilotDetail(copilot.copilotId);
  assert.equal(detail.status, 'failed');
  assert.equal(detail.completionReason, 'stage_failed');
  assert.equal(detail.lastError.code, 'COVERAGE_FAILED');
  assert.equal(detail.activeLease, null);
  assert.equal(detail.stages.find((stage) => stage.stage === 'coverage').status, 'failed');
  const exhausted = await repository.listActiveRetries(copilot.copilotId);
  assert.equal(exhausted[0].status, 'exhausted');
  assert.equal(exhausted[0].attemptCount, 2);
  const events = await service.listCopilotEvents(copilot.copilotId);
  assert.ok(events.items.some((event) => event.eventType === 'copilot.retry_scheduled'));
  assert.ok(events.items.some((event) => event.eventType === 'copilot.retry_exhausted'));
});

test('blocked geographic resolution records a blocking condition and blocks the Copilot', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const { service, clientState, repository } = createTestService({ clock });
  clientState.cityResult = {
    status: 'ambiguous',
    resolvedCity: null,
    candidateCount: 2,
    warnings: ['multiple matches']
  };
  const copilot = await service.registerCopilot({
    country: 'MA', city: 'Springfield', keyword: 'dentist'
  });

  await service.tick({ now: now(clock), reason: 'test' });
  await service.enrich({ now: now(clock) });
  const detail = await service.getCopilotDetail(copilot.copilotId);
  assert.equal(detail.status, 'blocked');
  assert.equal(detail.activeLease, null);
  assert.equal(detail.stages.find((stage) => stage.stage === 'geographic').status, 'blocked');
  const blocking = await repository.listActiveBlockingConditions(copilot.copilotId);
  assert.equal(blocking.length, 1);
  assert.equal(blocking[0].code, 'CITY_AMBIGUOUS');
  const events = await service.listCopilotEvents(copilot.copilotId);
  assert.ok(events.items.some((event) => event.eventType === 'copilot.stage_blocked'));
});

test('business and lead membership refresh from M06/M07 without duplicates and are exposed through service views', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const context = createTestService({ clock });
  const { service, clientState, ids, repository } = context;
  prepareCityCoverage(clientState, ids);
  const copilotId = await completeCityCopilot(service, clock, clientState, ids);

  const businesses = await service.listCopilotBusinesses(copilotId, { limit: 10, offset: 0 });
  assert.equal(businesses.total, 2);
  assert.deepEqual(
    businesses.items.map((item) => item.businessId).sort(),
    [ids.business1, ids.business2].sort()
  );
  const leads = await service.listCopilotLeads(copilotId, { limit: 10, offset: 0 });
  assert.equal(leads.total, 1);
  assert.equal(leads.items[0].businessId, ids.business1);
  assert.equal(leads.items[0].email, 'contact@alpha-dental.test');
  assert.equal(leads.items[0].validationStatus, 'domain_valid');

  const metrics = await service.getCopilotMetrics(copilotId);
  assert.equal(metrics.members.businesses, 2);
  assert.equal(metrics.members.leads, 1);
  assert.equal(metrics.completionType, 'natural');
  assert.equal(metrics.completion.safe, true);
  const stageRows = await repository.getStages(copilotId);
  assert.equal(stageRows.length, 5);
});
