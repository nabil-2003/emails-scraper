'use strict';

const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { Pool } = require('pg');
const { loadConfig } = require('../src/config');
const { MapsWorkerRepository, runMigrations } = require('../src/repository');
const { createWorkerService } = require('../src/service');
const { BrowserSearchError, SearchInterruptedError } = require('../src/browser');

const wait = (milliseconds) => new Promise((resolve) => setTimeout(resolve, milliseconds));

async function waitForStatus(service, expected, timeoutMs = 10000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const status = await service.getStatus();
    if (expected(status)) return status;
    await wait(10);
  }
  throw new Error(`Timed out waiting for Maps Worker status: ${JSON.stringify(await service.getStatus())}`);
}

function makeJob(planId, jobId, workerId) {
  return {
    jobId,
    planId,
    keyword: 'Fixture',
    searchQuery: 'Fixture in Test City',
    countryCode: 'MA',
    cityName: 'Test City',
    regionName: 'Test Region',
    regionCode: null,
    geonameId: 123,
    coordinates: { latitude: 33.5, longitude: -7.6 },
    boundingBox: null,
    population: null,
    priority: null,
    parentJobId: null,
    searchScope: 'whole_city',
    status: 'running',
    attemptCount: 1,
    leaseOwner: workerId,
    leaseExpiresAt: new Date(Date.now() + 30000).toISOString(),
    leaseSeconds: 30
  };
}

function fixtureBusiness(job, overrides = {}) {
  return {
    listingId: 'fixture:clinic-1',
    placeId: 'fixture-place-1',
    companyName: 'Fixture Clinic',
    googleMapsUrl: 'https://www.google.com/maps/place/Fixture+Clinic',
    website: null,
    phoneNumber: null,
    address: null,
    businessCategory: null,
    latitude: 33.5,
    longitude: -7.6,
    sourceQuery: job.searchQuery,
    searchJobId: job.jobId,
    extractedAt: new Date().toISOString(),
    rawDetails: { fixture: true },
    ...overrides
  };
}

function createFixturePlanner(job, initiallyClaimed = false) {
  let claimed = initiallyClaimed;
  const results = [];
  return {
    results,
    health: async () => ({ status: 'ok' }),
    getPlan: async () => ({
      status: 'complete',
      keywords: ['Fixture'],
      pendingJobs: 0,
      runningJobs: 0,
      failedJobs: 0
    }),
    claimJobs: async (_planId, workerId) => {
      if (claimed) return { leaseSeconds: 30, jobs: [] };
      claimed = true;
      const claimedJob = { ...job, leaseOwner: workerId };
      return { leaseSeconds: 30, jobs: [claimedJob] };
    },
    renewLease: async (jobId, workerId) => ({
      jobId,
      workerId,
      leaseExpiresAt: new Date(Date.now() + 30000).toISOString()
    }),
    reportResult: async (jobId, workerId, status, result) => {
      results.push({ jobId, workerId, status, result });
      return { jobId, status }
    }
  };
}

async function main() {
  if (!process.env.DATABASE_URL) {
    console.error(JSON.stringify({
      status: 'blocked',
      reason: 'Maps Worker PostgreSQL tests require DATABASE_URL.'
    }, null, 2));
    process.exitCode = 2;
    return;
  }
  const token = randomUUID();
  const config = loadConfig({
    ...process.env,
    MAPS_WORKER_ID: `maps-worker-test-${token}`,
    MAPS_POLL_INTERVAL_MS: '100',
    MAPS_RETRY_BASE_MS: '100',
    MAPS_NAVIGATION_ATTEMPTS: '2'
  });
  const pool = new Pool({ connectionString: config.databaseUrl });
  const repository = new MapsWorkerRepository(pool);
  const jobIds = [];
  let originalWorkerState;

  try {
    await runMigrations(pool);
    originalWorkerState = (await pool.query(
      'SELECT * FROM maps_worker.worker_state WHERE singleton = TRUE'
    )).rows[0] || null;
    if (originalWorkerState?.status === 'running') {
      throw new Error('Cannot run lifecycle fixtures while the live Maps Worker is active.');
    }
    const dbVersion = await pool.query('SHOW server_version');

    const planId = randomUUID();
    const jobId = randomUUID();
    const workerId = `maps-worker-test-${token}`;
    jobIds.push(jobId);
    const job = makeJob(planId, jobId, workerId);
    const fixturePlanner = createFixturePlanner(job);
    const business = fixtureBusiness(job);
    let searchCalls = 0;
    const search = async ({ onBusiness, onScroll }) => {
      searchCalls += 1;
      await onBusiness(searchCalls === 1
        ? business
        : fixtureBusiness(job, {
          website: 'https://fixture.example',
          phoneNumber: '+31 20 123 4567'
        }));
      await onScroll();
      if (searchCalls === 1) {
        throw new BrowserSearchError('Simulated browser interruption after persistence.');
      }
      return {
        terminationReason: 'explicit_end_of_results',
        completenessUncertain: false,
        scrollIterations: 1,
        networkFailures: []
      };
    };
    const browserManager = {
      interruptActivePages: async () => {},
      close: async () => {}
    };
    const service = createWorkerService({
      repository,
      planner: fixturePlanner,
      browserManager,
      config,
      search
    });
    await service.initialize();
    await service.start(planId);
    await waitForStatus(service, (status) => status.status === 'idle');
    const executionId = (await pool.query(
      'SELECT execution_id FROM maps_worker.executions WHERE search_job_id = $1',
      [jobId]
    )).rows[0].execution_id;
    const firstExecution = await repository.getExecution(executionId);
    assert.equal(firstExecution.status, 'complete');
    assert.equal(firstExecution.businessesDiscovered, 1);
    assert.equal(firstExecution.duplicateListings, 1);
    assert.equal((await repository.listBusinesses(executionId, 10, 0)).total, 1);
    assert.equal(fixturePlanner.results[0].status, 'succeeded');
    await repository.createOrResumeExecution({
      ...job,
      attemptCount: 2
    }, workerId);
    assert.equal((await repository.getExecution(executionId)).restartCount, 0);
    await service.shutdown();

    await repository.updateExecution(executionId, {
      status: 'interrupted',
      finishedAt: null
    });
    await repository.saveWorkerState({
      status: 'interrupted',
      planId,
      workerId,
      currentExecutionId: executionId,
      retryFailedOnStart: false,
      lastError: null
    });
    const recoveryPlanner = createFixturePlanner(job, true);
    const recoveryService = createWorkerService({
      repository,
      planner: recoveryPlanner,
      browserManager,
      config,
      logger: { error() {} },
      search: async ({ onBusiness, onScroll }) => {
        await onBusiness(business);
        await onScroll();
        return {
          terminationReason: 'explicit_end_of_results',
          completenessUncertain: false,
          scrollIterations: 1,
          networkFailures: []
        };
      }
    });
    await recoveryService.initialize();
    await waitForStatus(recoveryService, (status) => status.status === 'idle');
    const recovered = await repository.getExecution(executionId);
    assert.equal(recovered.status, 'complete');
    assert.equal(recovered.restartCount, 1);
    assert.equal(recovered.businessesDiscovered, 1);
    assert.equal(recovered.duplicateListings, 2);
    const storedBusinesses = await repository.listBusinesses(executionId, 10, 0);
    assert.equal(storedBusinesses.total, 1);
    assert.equal(storedBusinesses.businesses[0].website, 'https://fixture.example');
    assert.equal(storedBusinesses.businesses[0].phoneNumber, '+31 20 123 4567');
    assert.equal(recoveryPlanner.results[0].status, 'succeeded');
    await recoveryService.shutdown();

    const pausePlanId = randomUUID();
    const pauseJobId = randomUUID();
    jobIds.push(pauseJobId);
    const pauseJob = makeJob(pausePlanId, pauseJobId, workerId);
    const pausePlanner = createFixturePlanner(pauseJob);
    let pauseSearchCalls = 0;
    let searchEntered = false;
    const pauseService = createWorkerService({
      repository,
      planner: pausePlanner,
      browserManager,
      config,
      logger: { error() {} },
      search: async ({ shouldPause, onBusiness }) => {
        pauseSearchCalls += 1;
        searchEntered = true;
        if (pauseSearchCalls === 1) {
          while (!shouldPause()) await wait(5);
          throw new SearchInterruptedError();
        }
        await onBusiness(fixtureBusiness(pauseJob));
        return {
          terminationReason: 'empty_results',
          completenessUncertain: false,
          scrollIterations: 0,
          networkFailures: []
        };
      }
    });
    await pauseService.initialize();
    await pauseService.start(pausePlanId);
    await waitForStatus(pauseService, () => searchEntered);
    await pauseService.pause();
    await waitForStatus(pauseService, (status) => status.status === 'paused');
    const pausedDeadline = Date.now() + 5000;
    let pausedExecution;
    while (Date.now() < pausedDeadline) {
      pausedExecution = await pool.query(
        'SELECT status FROM maps_worker.executions WHERE search_job_id = $1',
        [pauseJobId]
      );
      if (pausedExecution.rows[0]?.status === 'paused') break;
      await wait(10);
    }
    assert.equal(pausedExecution.rows[0].status, 'paused');
    await pauseService.resume();
    await waitForStatus(pauseService, (status) => status.status === 'idle');
    const resumedExecution = await repository.getExecution(
      (await pool.query(
        'SELECT execution_id FROM maps_worker.executions WHERE search_job_id = $1',
        [pauseJobId]
      )).rows[0].execution_id
    );
    assert.equal(resumedExecution.status, 'complete');
    assert.equal(pausePlanner.results[0].status, 'succeeded');
    await pauseService.shutdown();

    console.log(JSON.stringify({
      status: 'passed',
      provider: 'deterministic browser/Planner fixtures; PostgreSQL was real',
      postgresVersion: dbVersion.rows[0].server_version,
      incrementalPersistence: {
        businessesAfterRestart: recovered.businessesDiscovered,
        uniqueBusinessRows: 1,
        duplicatesAcrossRetryAndRecovery: recovered.duplicateListings,
        optionalFieldsEnrichedOnDuplicate: true
      },
      browserInterruptionRecovery: {
        retryAttempts: searchCalls,
        resumedExecutionId: executionId,
        partialBusinessPreserved: true
      },
      pauseResume: {
        pausedExecutionStatus: pausedExecution.rows[0].status,
        resumedExecutionStatus: resumedExecution.status
      }
    }, null, 2));
  } finally {
    if (jobIds.length) {
      await pool.query(
        'DELETE FROM maps_worker.executions WHERE search_job_id = ANY($1::uuid[])',
        [jobIds]
      );
    }
    if (originalWorkerState) {
      await pool.query(
        `UPDATE maps_worker.worker_state SET
           status = $1, plan_id = $2, worker_id = $3, current_execution_id = $4,
           retry_failed_on_start = $5, last_error = $6, updated_at = $7
         WHERE singleton = TRUE`,
        [
          originalWorkerState.status,
          originalWorkerState.plan_id,
          originalWorkerState.worker_id,
          originalWorkerState.current_execution_id,
          originalWorkerState.retry_failed_on_start,
          originalWorkerState.last_error,
          originalWorkerState.updated_at
        ]
      );
    } else {
      await pool.query('DELETE FROM maps_worker.worker_state WHERE singleton = TRUE');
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
