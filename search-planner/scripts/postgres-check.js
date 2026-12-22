'use strict';

const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { Pool } = require('pg');
const { loadConfig } = require('../src/config');
const { PlannerRepository, runMigrations } = require('../src/repository');
const { createPlannerService, normalizeGeographicPlace } = require('../src/service');
const { createApp } = require('../src/app');
const { GeographicServiceError } = require('../src/geographic-client');

const records = [
  place(800001, 'Alpha', 500, 'Region A'),
  place(800002, 'Alpha', 500, 'Region B'),
  place(800003, 'North', 500, 'Region A'),
  place(800004, 'Beta', 100, 'Region A'),
  place(800005, 'Unknown', null, null)
];

function place(geonameId, name, population, adminName1) {
  return {
    geonameId,
    name,
    toponymName: name,
    countryCode: 'MA',
    countryName: 'Morocco',
    latitude: 31 + geonameId % 10,
    longitude: -7,
    population,
    featureClass: 'P',
    featureCode: 'PPL',
    adminCode1: adminName1 ? `R${geonameId % 3}` : null,
    adminName1,
    adminCode2: null,
    adminCode3: null,
    adminCode4: null,
    adminName2: null
  };
}

function makeCityRecord(geonameId, name, code, countryName, population, featureCode) {
  return {
    geonameId,
    name,
    toponymName: name,
    countryCode: code,
    countryName,
    latitude: 33.5,
    longitude: -7.6,
    population,
    featureClass: 'P',
    featureCode,
    adminCode1: '06',
    adminName1: 'Fixture Region',
    region: 'Fixture Region',
    adminCode2: null,
    adminCode3: null,
    adminCode4: null
  };
}

function createFixtureGeographic() {
  const calls = [];
  let failNextCode = null;
  let delayMs = 0;
  const city = makeCityRecord(900001, 'Casablanca', 'MA', 'Morocco', 3000000, 'PPLA');
  city.boundary = {
    type: 'bounding_box',
    source: 'fixture only',
    north: 34,
    south: 33,
    east: -7,
    west: -8,
    accuracyLevel: 0
  };
  const neighborhoods = [
    makeCityRecord(900011, 'Fixture Quarter A', 'MA', 'Morocco', 100, 'PPLX'),
    makeCityRecord(900012, 'Fixture Quarter B', 'MA', 'Morocco', null, 'PPLX')
  ];

  return {
    calls,
    set failNextCode(value) { failNextCode = value; },
    set delayMs(value) { delayMs = value; },
    async health() {
      return { status: 'ok' };
    },
    async countryPlaces(countryCode, offset) {
      calls.push({ method: 'countryPlaces', countryCode, offset });
      if (delayMs) await new Promise((resolve) => setTimeout(resolve, delayMs));
      if (failNextCode === countryCode) {
        failNextCode = null;
        throw new GeographicServiceError('fixture Geographic Discovery outage', {
          statusCode: 503,
          code: 'GEOGRAPHIC_SERVICE_UNAVAILABLE'
        });
      }
      const countryName = countryCode === 'NL' ? 'Netherlands' :
        countryCode === 'TR' ? 'Turkey' : countryCode === 'US' ? 'United States' : 'Morocco';
      const items = records.map((record) => ({
        ...record,
        countryCode,
        countryName
      }));
      const limit = 2;
      const geographicJobId = countryCode === 'MA'
        ? '00000000-0000-4000-8000-000000000001'
        : countryCode === 'NL'
          ? '00000000-0000-4000-8000-000000000002'
          : countryCode === 'TR'
            ? '00000000-0000-4000-8000-000000000003'
            : '00000000-0000-4000-8000-000000000004';
      return {
        jobId: geographicJobId,
        countryCode,
        countryName,
        status: 'complete_with_anomalies',
        total: items.length,
        offset,
        nextOffset: offset + limit < items.length ? offset + limit : null,
        places: items.slice(offset, offset + limit),
        reconciliation: {
          countsAloneEstablishCompleteness: false,
          providerReportedTotal: items.length,
          uniqueValidRecords: items.length
        }
      };
    },
    async anomalies(jobId, offset) {
      calls.push({ method: 'anomalies', jobId, offset });
      const fixtures = [
        {
          anomaly_type: 'fixture_foreign_record',
          partition_key: 'fixture-1',
          geoname_id: 7001,
          details: { countryCode: 'XX' },
          created_at: '2026-01-01T00:00:00.000Z'
        },
        {
          anomaly_type: 'fixture_invalid_record',
          partition_key: 'fixture-2',
          geoname_id: null,
          details: { reason: 'fixture' },
          created_at: '2026-01-01T00:00:01.000Z'
        }
      ];
      return fixtures.slice(offset, offset + 2);
    },
    async discoverCity(cityName, countryCode) {
      calls.push({ method: 'discoverCity', cityName, countryCode });
      if (cityName.toLowerCase() === 'springfield') {
        return {
          city: cityName,
          countryCode,
          status: 'ambiguous',
          candidateCount: 2,
          candidatesComplete: true,
          candidates: [
            { geonameId: 910001, name: cityName, countryCode, latitude: 1, longitude: 2 },
            { geonameId: 910002, name: cityName, countryCode, latitude: 3, longitude: 4 }
          ],
          resolvedCity: null,
          neighborhoods: [],
          boundaryStatus: { available: false, type: 'unavailable' }
        };
      }
      return {
        city: cityName,
        countryCode,
        status: 'resolved',
        candidateCount: 1,
        candidatesComplete: true,
        candidates: [city],
        resolvedCity: { ...city, name: cityName, countryCode },
        boundaryStatus: { available: true, type: 'bounding_box' },
        neighborhoods,
        neighborhoodStatus: { available: true, complete: true, count: neighborhoods.length },
        warnings: []
      };
    }
  };
}

async function waitForPlan(service, planId, statuses = ['complete', 'failed', 'paused', 'needs_resolution']) {
  const deadline = Date.now() + 20000;
  while (Date.now() < deadline) {
    const plan = await service.getPlan(planId);
    if (statuses.includes(plan.status)) return plan;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error(`Timed out waiting for plan ${planId}`);
}

async function waitForCondition(predicate, message) {
  const deadline = Date.now() + 10000;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  throw new Error(message);
}

async function inject(app, method, url, payload) {
  const response = await app.inject({ method, url, payload });
  return { statusCode: response.statusCode, body: response.json() };
}

async function main() {
  if (!process.env.DATABASE_URL) {
    console.error(JSON.stringify({
      status: 'blocked',
      reason: 'Search Planner PostgreSQL tests require DATABASE_URL.'
    }, null, 2));
    process.exitCode = 2;
    return;
  }
  const config = loadConfig({
    ...process.env,
    PLANNER_DATABASE_POOL_SIZE: '10',
    GEOGRAPHIC_PAGE_SIZE: '2',
    PLANNING_BATCH_SIZE: '2',
    SEARCH_JOB_LEASE_SECONDS: '1'
  });
  const pool = new Pool({ connectionString: config.databaseUrl, max: 10 });
  const repository = new PlannerRepository(pool);
  const geographic = createFixtureGeographic();
  const logger = { error() {} };
  const service = createPlannerService({ repository, geographic, config, logger });
  const app = createApp({ repository, service, geographic, logger: false });
  const planIds = new Set();
  const token = randomUUID();

  try {
    await runMigrations(pool);
    await app.ready();

    const createPayload = {
      country: 'Morocco',
      keywords: [`Dentists-${token}`, `Gardening-${token}`]
    };
    const created = await inject(app, 'POST', '/plans', createPayload);
    assert.equal(created.statusCode, 202);
    planIds.add(created.body.planId);
    const duplicateRequest = await inject(app, 'POST', '/plans', createPayload);
    assert.equal(duplicateRequest.body.planId, created.body.planId);
    assert.equal(duplicateRequest.body.idempotent, true);

    const countryPlan = await waitForPlan(service, created.body.planId);
    assert.equal(countryPlan.status, 'complete');
    assert.equal(countryPlan.geographicLocationsAvailable, 5);
    assert.equal(countryPlan.geographicLocationsImported, 5);
    assert.equal(countryPlan.pendingGeographicLocations, 0);
    assert.equal(countryPlan.searchJobsGenerated, 10);
    assert.equal(countryPlan.duplicateJobs, 0);
    assert.equal(countryPlan.geographicAnomalyCount, 2);

    const countryJobs = await inject(
      app,
      'GET',
      `/plans/${created.body.planId}/jobs?limit=10&offset=0`
    );
    assert.equal(countryJobs.body.total, 10);
    assert.equal(countryJobs.body.jobs[0].cityName, 'Alpha');
    assert.equal(countryJobs.body.jobs[0].regionName, 'Region A');
    assert.equal(countryJobs.body.jobs[0].population, 500);
    assert.equal(countryJobs.body.jobs[0].keyword, createPayload.keywords[0]);
    assert.equal(countryJobs.body.jobs[1].keyword, createPayload.keywords[1]);
    assert.equal(countryJobs.body.jobs.at(-1).cityName, 'Unknown');
    assert.equal(countryJobs.body.jobs.at(-1).population, null);
    assert.ok(countryJobs.body.jobs[0].searchQuery.includes('Region A'));
    const anomalies = await inject(
      app,
      'GET',
      `/plans/${created.body.planId}/anomalies?limit=10&offset=0`
    );
    assert.equal(anomalies.body.total, 2);
    assert.equal(anomalies.body.anomalies[0].anomaly_type, 'fixture_foreign_record');

    const concurrentClaims = await Promise.all(Array.from({ length: 5 }, (_, index) =>
      inject(app, 'POST', `/plans/${created.body.planId}/jobs/claim`, {
        workerId: `claim-worker-${index}-${token}`,
        limit: 1
      })
    ));
    const claimed = concurrentClaims.flatMap((response) => response.body.jobs);
    assert.equal(claimed.length, 5);
    assert.equal(new Set(claimed.map((job) => job.jobId)).size, 5);
    const firstClaim = claimed[0];
    const badOwner = await inject(app, 'POST', `/jobs/${firstClaim.jobId}/result`, {
      workerId: `wrong-owner-${token}`,
      status: 'succeeded'
    });
    assert.equal(badOwner.statusCode, 409);
    const badLeaseRenewal = await inject(
      app,
      'POST',
      `/jobs/${firstClaim.jobId}/lease/renew`,
      { workerId: `wrong-owner-${token}` }
    );
    assert.equal(badLeaseRenewal.statusCode, 409);
    const renewedLease = await inject(
      app,
      'POST',
      `/jobs/${firstClaim.jobId}/lease/renew`,
      { workerId: firstClaim.leaseOwner }
    );
    assert.equal(renewedLease.statusCode, 200);
    assert.ok(
      new Date(renewedLease.body.leaseExpiresAt) > new Date(firstClaim.leaseExpiresAt)
    );
    const goodOwner = await inject(app, 'POST', `/jobs/${firstClaim.jobId}/result`, {
      workerId: firstClaim.leaseOwner,
      status: 'succeeded',
      result: { fixture: true }
    });
    assert.equal(goodOwner.statusCode, 200);

    const recoveryPlanId = randomUUID();
    planIds.add(recoveryPlanId);
    const recoveryCreate = await repository.createPlan({
      planId: recoveryPlanId,
      requestHash: `recovery-${token}`,
      countryCode: 'NL',
      countryInput: 'Netherlands',
      keywords: [`Recovery-${token}`],
      cityInput: null,
      cityKey: null
    });
    assert.equal(recoveryCreate.created, true);
    const recoveryClaim = await repository.claimPlan(recoveryPlanId);
    const recoveryFirstPage = await geographic.countryPlaces('NL', 0);
    await repository.persistCountryPlacesPage({
      planId: recoveryPlanId,
      places: recoveryFirstPage.places.map((item) =>
        normalizeGeographicPlace(item, 'NL')
      ),
      nextOffset: 2,
      complete: false,
      total: recoveryFirstPage.total,
      geographicJobId: recoveryFirstPage.jobId,
      reconciliation: recoveryFirstPage.reconciliation,
      countryName: recoveryFirstPage.countryName
    }, recoveryClaim.client);
    await recoveryClaim.release();
    const recoveryCallStart = geographic.calls.length;
    const recoveryInfo = await service.resumePendingPlans();
    assert.ok(recoveryInfo.recovered >= 1);
    const recoveredPlan = await waitForPlan(service, recoveryPlanId);
    assert.equal(recoveredPlan.status, 'complete');
    assert.equal(recoveredPlan.geographicLocationsImported, 5);
    assert.equal(recoveredPlan.searchJobsGenerated, 5);
    assert.ok(geographic.calls.slice(recoveryCallStart).some((call) =>
      call.method === 'countryPlaces' && call.countryCode === 'NL' && call.offset === 2
    ));
    assert.ok(!geographic.calls.slice(recoveryCallStart).some((call) =>
      call.method === 'countryPlaces' && call.countryCode === 'NL' && call.offset === 0
    ));

    geographic.delayMs = 80;
    const pauseCreate = await inject(app, 'POST', '/plans', {
      country: 'Netherlands',
      keywords: [`Pause-${token}`]
    });
    planIds.add(pauseCreate.body.planId);
    await waitForCondition(async () => {
      const state = await service.getPlan(pauseCreate.body.planId);
      return state.status === 'processing' && state.geographicLocationsImported >= 2;
    }, 'Plan did not reach its first persisted geographic page');
    const pausedReply = await inject(
      app,
      'POST',
      `/plans/${pauseCreate.body.planId}/pause`
    );
    assert.equal(pausedReply.statusCode, 200);
    assert.equal(pausedReply.body.status, 'paused');
    const pausedPlan = await service.getPlan(pauseCreate.body.planId);
    assert.ok(pausedPlan.pendingGeographicLocations > 0);
    geographic.delayMs = 0;
    const resumedReply = await inject(
      app,
      'POST',
      `/plans/${pauseCreate.body.planId}/resume`
    );
    assert.equal(resumedReply.statusCode, 200);
    const resumedPlan = await waitForPlan(service, pauseCreate.body.planId);
    assert.equal(resumedPlan.status, 'complete');
    assert.equal(resumedPlan.searchJobsGenerated, 5);

    const failureCreate = await inject(app, 'POST', '/plans', {
      country: 'Turkey',
      keywords: [`Plumbing-${token}`]
    });
    planIds.add(failureCreate.body.planId);
    geographic.failNextCode = 'TR';
    const failedPlan = await waitForPlan(service, failureCreate.body.planId);
    assert.equal(failedPlan.status, 'failed');
    assert.equal(failedPlan.lastError.code, 'GEOGRAPHIC_SERVICE_UNAVAILABLE');
    const resumedFailure = await inject(
      app,
      'POST',
      `/plans/${failureCreate.body.planId}/resume`
    );
    assert.equal(resumedFailure.statusCode, 200);
    const recoveredFailure = await waitForPlan(service, failureCreate.body.planId);
    assert.equal(recoveredFailure.status, 'complete');

    const ambiguousCreate = await inject(app, 'POST', '/plans', {
      country: 'United States',
      city: 'Springfield',
      keywords: [`Dentists-${token}`]
    });
    planIds.add(ambiguousCreate.body.planId);
    const ambiguousPlan = await waitForPlan(service, ambiguousCreate.body.planId);
    assert.equal(ambiguousPlan.status, 'needs_resolution');
    assert.equal(ambiguousPlan.cityResolution.status, 'ambiguous');
    assert.equal(ambiguousPlan.searchJobsGenerated, 0);

    const cityCreate = await inject(app, 'POST', '/plans', {
      country: 'Morocco',
      city: 'Casablanca',
      keywords: [`Dentists-${token}`, `Gardening-${token}`]
    });
    planIds.add(cityCreate.body.planId);
    const cityPlan = await waitForPlan(service, cityCreate.body.planId);
    assert.equal(cityPlan.status, 'complete');
    assert.equal(cityPlan.searchJobsGenerated, 2);
    const initialCityJobs = await inject(
      app,
      'GET',
      `/plans/${cityCreate.body.planId}/jobs?limit=10&offset=0`
    );
    assert.ok(initialCityJobs.body.jobs.every((job) => job.searchScope === 'whole_city'));
    assert.ok(initialCityJobs.body.jobs.every((job) => job.boundingBox));

    const expandedNeighborhoods = await inject(
      app,
      'POST',
      `/plans/${cityCreate.body.planId}/expand`,
      { scope: 'neighborhoods' }
    );
    assert.equal(expandedNeighborhoods.body.createdJobs, 4);
    const repeatedExpansion = await inject(
      app,
      'POST',
      `/plans/${cityCreate.body.planId}/expand`,
      { scope: 'neighborhoods' }
    );
    assert.equal(repeatedExpansion.body.createdJobs, 0);
    assert.equal(repeatedExpansion.body.duplicateJobs, 4);
    const subdivided = await inject(
      app,
      'POST',
      `/plans/${cityCreate.body.planId}/expand`,
      { scope: 'geographic_subdivision', partitionPath: '01' }
    );
    assert.equal(subdivided.body.createdJobs, 2);
    const expandedJobs = await inject(
      app,
      'GET',
      `/plans/${cityCreate.body.planId}/jobs?limit=20&offset=0`
    );
    const childJobs = expandedJobs.body.jobs.filter((job) =>
      job.searchScope !== 'whole_city'
    );
    assert.equal(childJobs.length, 6);
    assert.ok(childJobs.every((job) => job.parentJobId));
    assert.ok(childJobs.some((job) =>
      job.searchScope === 'geographic_subdivision' &&
      job.boundingBox.source === 'subdivision_of_geonames_bbox'
    ));

    const leaseCreate = await inject(app, 'POST', '/plans', {
      country: 'Turkey',
      keywords: [`Lease-${token}`]
    });
    planIds.add(leaseCreate.body.planId);
    const leasePlan = await waitForPlan(service, leaseCreate.body.planId);
    assert.equal(leasePlan.status, 'complete');
    const failedClaim = await inject(
      app,
      'POST',
      `/plans/${leaseCreate.body.planId}/jobs/claim`,
      { workerId: `failed-worker-${token}`, limit: 1 }
    );
    const failedJob = failedClaim.body.jobs[0];
    await inject(app, 'POST', `/jobs/${failedJob.jobId}/result`, {
      workerId: failedClaim.body.workerId,
      status: 'failed',
      result: { reason: 'fixture retry' }
    });
    const retryClaim = await inject(
      app,
      'POST',
      `/plans/${leaseCreate.body.planId}/jobs/claim`,
      { workerId: `retry-worker-${token}`, limit: 1, retryFailed: true }
    );
    assert.equal(retryClaim.body.jobs[0].jobId, failedJob.jobId);
    assert.equal(retryClaim.body.jobs[0].attemptCount, 2);
    const retriedJobDone = await inject(
      app,
      'POST',
      `/jobs/${failedJob.jobId}/result`,
      {
        workerId: retryClaim.body.workerId,
        status: 'succeeded'
      }
    );
    assert.equal(retriedJobDone.statusCode, 200);

    const expiringClaim = await inject(
      app,
      'POST',
      `/plans/${leaseCreate.body.planId}/jobs/claim`,
      { workerId: `old-lease-${token}`, limit: 1 }
    );
    const expiringJob = expiringClaim.body.jobs[0];
    await new Promise((resolve) => setTimeout(resolve, 1100));
    const expiredLeaseRenewal = await inject(
      app,
      'POST',
      `/jobs/${expiringJob.jobId}/lease/renew`,
      { workerId: `old-lease-${token}` }
    );
    assert.equal(expiredLeaseRenewal.statusCode, 409);
    const newLease = await inject(
      app,
      'POST',
      `/plans/${leaseCreate.body.planId}/jobs/claim`,
      { workerId: `new-lease-${token}`, limit: 1 }
    );
    assert.equal(newLease.body.jobs[0].jobId, expiringJob.jobId);
    assert.equal(newLease.body.jobs[0].attemptCount, 2);
    const staleResult = await inject(app, 'POST', `/jobs/${expiringJob.jobId}/result`, {
      workerId: `old-lease-${token}`,
      status: 'succeeded'
    });
    assert.equal(staleResult.statusCode, 409);

    console.log(JSON.stringify({
      status: 'passed',
      provider: 'deterministic Geographic Discovery fixtures; PostgreSQL was real',
      idempotentPlanCreation: true,
      progressivePagination: {
        countryPages: geographic.calls.filter((call) =>
          call.method === 'countryPlaces' && call.countryCode === 'MA'
        ).length,
        locations: countryPlan.geographicLocationsImported,
        generatedJobs: countryPlan.searchJobsGenerated,
        orderedFirstLocations: ['Alpha / Region A', 'Alpha / Region B', 'North / Region A'],
        missingPopulationPreserved: countryJobs.body.jobs.at(-1).population === null
      },
      anomalyPreservation: anomalies.body.total,
      concurrentClaiming: {
        requests: concurrentClaims.length,
        distinctJobs: new Set(claimed.map((job) => job.jobId)).size,
        rejectedWrongOwner: badOwner.statusCode === 409
      },
      checkpointRecovery: {
        recoveredPlans: recoveryInfo.recovered,
        resumedFromOffset: 2,
        locations: recoveredPlan.geographicLocationsImported
      },
      pauseResume: { paused: pausedPlan.status, resumed: resumedPlan.status },
      geographicFailureRecovery: {
        failedThenResumed: failedPlan.status === 'failed' && recoveredFailure.status === 'complete'
      },
      ambiguity: {
        status: ambiguousPlan.status,
        candidates: ambiguousPlan.cityResolution.candidateCount,
        generatedJobs: ambiguousPlan.searchJobsGenerated
      },
      cityExpansion: {
        initialWholeCityJobs: 2,
        neighborhoodJobs: expandedNeighborhoods.body.createdJobs,
        duplicateNeighborhoodJobs: repeatedExpansion.body.duplicateJobs,
        geographicSubdivisionJobs: subdivided.body.createdJobs,
        childJobsWithParents: childJobs.filter((job) => job.parentJobId).length
      },
      failedJobRetry: {
        attemptCountAfterRetry: retryClaim.body.jobs[0].attemptCount
      },
      leaseRenewal: {
        renewedByOwner: renewedLease.statusCode === 200,
        rejectedWrongOwner: badLeaseRenewal.statusCode === 409,
        rejectedExpiredLease: expiredLeaseRenewal.statusCode === 409
      },
      expiredLease: {
        reclaimedByNewWorker: newLease.body.jobs[0].jobId === expiringJob.jobId,
        staleWorkerRejected: staleResult.statusCode === 409
      }
    }, null, 2));
  } finally {
    await app.close();
    await service.shutdown();
    if (planIds.size) {
      await pool.query(
        `DELETE FROM search_planner.search_plans WHERE plan_id = ANY($1::uuid[])`,
        [[...planIds]]
      );
    }
    await pool.end();
  }
}

main().catch((error) => {
  console.error(JSON.stringify({
    status: 'failed',
    message: error.message,
    stack: error.stack
  }, null, 2));
  process.exitCode = 1;
});
