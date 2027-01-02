'use strict';

const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { Pool } = require('pg');
const { loadConfig } = require('../src/config');
const { Repository, runMigrations } = require('../src/repository');
const { createDiscoveryService } = require('../src/service');
const { createApp } = require('../src/app');
const { GeoNamesError } = require('../src/geonames');

const TEST_COUNTRIES = ['XK', 'AD', 'MA'];
function place(geonameId, countryCode = 'XK', overrides = {}) {
  return {
    geonameId,
    name: `Fixture place ${geonameId}`,
    toponymName: `Fixture toponym ${geonameId}`,
    countryCode,
    countryName: countryCode,
    fcl: 'P',
    fcode: 'PPL',
    lat: '52.1',
    lng: '5.1',
    population: '100',
    adminCode1: '01',
    adminName1: 'Fixture region',
    ...overrides
  };
}

function createFixtureGeoNames() {
  const calls = [];
  return {
    calls,
    async countryInfo(countryCode) {
      return {
        countryCode,
        countryName: countryCode === 'AD' ? 'Andorra' : countryCode,
        north: '4',
        south: '0',
        east: '4',
        west: '0'
      };
    },
    async search(query, startRow, maxRows) {
      calls.push({ query, startRow, maxRows });
      await new Promise((resolve) => setTimeout(resolve, 5));
      const countryCode = query.country;
      if (countryCode === 'MA') {
        throw new GeoNamesError('fixture quota reached', {
          providerCode: 11,
          retryAt: new Date(Date.now() + 60 * 60 * 1000).toISOString(),
          quota: true
        });
      }

      if (query.featureCode === 'ADM1') {
        const regions = countryCode === 'XK'
          ? [{ ...place(980000001), fcl: 'A', fcode: 'ADM1', name: 'Region XK' }]
          : [{ ...place(980000002, 'AD'), fcl: 'A', fcode: 'ADM1', name: 'Region AD' }];
        return { totalResultsCount: regions.length, places: regions.slice(startRow, startRow + maxRows) };
      }
      if (query.featureCode === 'ADM2') return { totalResultsCount: 0, places: [] };
      if (query.featureClass === 'P' && query.adminCode1 === '00') {
        return { totalResultsCount: 0, places: [] };
      }

      if (countryCode === 'AD' && query.north === undefined) {
        return { totalResultsCount: 5, places: [place(101, 'AD'), place(102, 'AD')] };
      }
      if (countryCode === 'AD' && query.north !== undefined) {
        if (query.west === 0 && query.east === 4) {
          return { totalResultsCount: 5, places: [place(101, 'AD'), place(102, 'AD')] };
        }
        const rows = query.east === 2
          ? [place(101, 'AD'), place(102, 'AD'), place(103, 'AD', { lng: '2' })]
          : [
            place(103, 'AD', { lng: '2' }),
            place(104, 'FR'),
            place(105, 'AD', { lng: '220' })
          ];
        return { totalResultsCount: rows.length, places: rows.slice(startRow, startRow + maxRows) };
      }
      if (countryCode === 'XK' && query.adminCode1 === '01') {
        const rows = [
          place(201),
          place(202),
          place(203),
          place(202)
        ];
        return { totalResultsCount: rows.length, places: rows.slice(startRow, startRow + maxRows) };
      }
      if (countryCode === 'XK') {
        const rows = [place(201), place(202), place(203), place(202)];
        return { totalResultsCount: rows.length, places: rows.slice(startRow, startRow + maxRows) };
      }
      return { totalResultsCount: 0, places: [] };
    }
  };
}

async function waitForStatus(service, jobId) {
  const deadline = Date.now() + 10000;
  while (Date.now() < deadline) {
    const status = await service.getStatus(jobId);
    if ([
      'complete',
      'complete_with_anomalies',
      'partial',
      'failed',
      'waiting_quota'
    ].includes(status.status)) {
      return status;
    }
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error(`Timed out waiting for job ${jobId}`);
}

async function cleanup(pool) {
  await pool.query(
    'UPDATE countries SET published_job_id = NULL WHERE country_code = ANY($1::char(2)[])',
    [TEST_COUNTRIES]
  );
  await pool.query(
    'DELETE FROM discovery_jobs WHERE country_code = ANY($1::char(2)[])',
    [TEST_COUNTRIES]
  );
  await pool.query(
    'DELETE FROM countries WHERE country_code = ANY($1::char(2)[])',
    [TEST_COUNTRIES]
  );
}

async function main() {
  if (!process.env.DATABASE_URL) {
    console.error(JSON.stringify({
      status: 'blocked',
      reason: 'PostgreSQL integration tests require DATABASE_URL.'
    }, null, 2));
    process.exitCode = 2;
    return;
  }

  const schemaName = `geo_test_${randomUUID().replaceAll('-', '')}`;
  const adminPool = new Pool({ connectionString: process.env.DATABASE_URL });
  await adminPool.query(`CREATE SCHEMA ${schemaName}`);
  const config = loadConfig({
    ...process.env,
    GEONAMES_USERNAME: process.env.GEONAMES_USERNAME || 'integration-test',
    GEONAMES_BASE_URL: 'https://unused.invalid',
    GEONAMES_TIMEOUT_MS: '1000',
    GEONAMES_PAGE_SIZE: '2',
    GEONAMES_MAX_START_ROW: '2',
    GEONAMES_RATE_INTERVAL_MS: '0',
    GEONAMES_RETRY_ATTEMPTS: '0',
    GEONAMES_RETRY_BASE_MS: '1',
    DATABASE_POOL_SIZE: '5'
  });
  const pool = new Pool({
    connectionString: config.databaseUrl,
    max: config.databasePoolSize,
    options: `-c search_path=${schemaName}`
  });
  const repository = new Repository(pool);
  const geonames = createFixtureGeoNames();
  const logger = { info() {}, error() {} };
  const service = createDiscoveryService({ repository, geonames, config, logger });
  const app = createApp({ repository, service, config, logger: false });
  let failingService;

  try {
    await runMigrations(pool);
    await cleanup(pool);
    await app.ready();

    const parallelResponses = await Promise.all(Array.from({ length: 5 }, () =>
      app.inject({
        method: 'POST',
        url: '/discover',
        payload: { country: 'XK' }
      })
    ));
    assert.ok(parallelResponses.every((response) => response.statusCode === 202));
    const parallelBodies = parallelResponses.map((response) => response.json());
    assert.equal(new Set(parallelBodies.map((body) => body.jobId)).size, 1);
    const firstJobId = parallelBodies[0].jobId;
    const firstStatus = await waitForStatus(service, firstJobId);
    assert.equal(firstStatus.status, 'complete_with_anomalies');
    assert.equal(firstStatus.retrievedValidLocations, 3);
    assert.equal(firstStatus.duplicateCount, 5);
    assert.equal(firstStatus.reconciliation.countsAloneEstablishCompleteness, false);

    const published = await app.inject({
      method: 'GET',
      url: '/countries/XK/places?limit=2&offset=0'
    });
    assert.equal(published.statusCode, 200);
    assert.equal(published.json().total, 3);
    assert.equal(published.json().places.length, 2);
    assert.equal(published.json().nextOffset, 2);

    const refreshRequests = await Promise.all(Array.from({ length: 5 }, () =>
      app.inject({
        method: 'POST',
        url: '/discover',
        payload: { country: 'XK', refresh: true }
      })
    ));
    const refreshBodies = refreshRequests.map((response) => response.json());
    assert.equal(new Set(refreshBodies.map((body) => body.jobId)).size, 1);
    assert.notEqual(refreshBodies[0].jobId, firstJobId);
    const refreshedStatus = await waitForStatus(service, refreshBodies[0].jobId);
    assert.equal(refreshedStatus.status, 'complete_with_anomalies');
    const afterRefresh = await repository.getPublishedCountry('XK');
    assert.equal(afterRefresh.published_job_id, refreshBodies[0].jobId);

    const spatialStart = geonames.calls.length;
    const spatialResponse = await app.inject({
      method: 'POST',
      url: '/discover',
      payload: { country: 'AD' }
    });
    const spatialStatus = await waitForStatus(service, spatialResponse.json().jobId);
    assert.equal(spatialStatus.status, 'complete_with_anomalies');
    assert.ok(spatialStatus.spatialPartitionsCompleted >= 2);
    assert.ok(spatialStatus.administrativePartitionsCompleted >= 1);
    assert.equal(spatialStatus.unresolvedPartitions, 0);
    assert.equal(spatialStatus.foreignRecordCount, 1);
    assert.equal(spatialStatus.invalidRecordCount, 1);
    assert.equal(spatialStatus.duplicateCount, 1);
    assert.equal(spatialStatus.retrievedValidLocations, 3);
    assert.ok(geonames.calls.slice(spatialStart).some((call) =>
      call.query.featureCode === 'ADM2'
    ));

    const cachedCalls = geonames.calls.length;
    const cached = await service.discover({ country: 'XK' });
    assert.equal(cached.cached, true);
    assert.equal(cached.cacheStatus, 'hit');
    assert.equal(geonames.calls.length, cachedCalls);
    const cacheProviderCallsAdded = geonames.calls.length - cachedCalls;

    const countryNameInvalid = await app.inject({
      method: 'POST',
      url: '/discover',
      payload: { country: 'Atlantis' }
    });
    assert.equal(countryNameInvalid.statusCode, 400);

    const resumable = await repository.createOrGetJob({
      id: randomUUID(),
      countryCode: 'XK',
      countryName: 'Kosovo',
      refresh: true
    });
    const resumeClaim = await repository.claimJob(resumable.job.id, 'XK');
    const partitionQuery = { country: 'XK', featureClass: 'P', adminCode1: '01' };
    const resumePartitionKey = `administrative:${JSON.stringify({
      adminCode1: '01',
      country: 'XK',
      featureClass: 'P'
    })}`;
    await repository.ensurePartition({
      jobId: resumable.job.id,
      key: resumePartitionKey,
      type: 'administrative',
      query: partitionQuery
    });
    await repository.setPartitionCount(resumable.job.id, resumePartitionKey, 4);
    await repository.savePartitionPage({
      jobId: resumable.job.id,
      countryCode: 'XK',
      key: resumePartitionKey,
      startRow: 0,
      rawPlaces: [place(201), place(202)],
      records: [201, 202].map((id) => ({
        geonameId: id,
        name: `Fixture place ${id}`,
        toponymName: null,
        countryName: 'XK',
        latitude: 52.1,
        longitude: 5.1,
        population: 100,
        featureClass: 'P',
        featureCode: 'PPL',
        adminCode1: '01',
        adminCode2: null,
        adminCode3: null,
        adminCode4: null,
        adminName1: 'Fixture region',
        providerRecord: place(id)
      })),
      counters: { valid: 2, foreign: 0, invalid: 0, duplicate: 0, anomalies: [] }
    });
    await resumeClaim.release();
    assert.equal(await repository.markInterruptedJobs(), 1);
    assert.equal(
      Number((await repository.getPartition(resumable.job.id, resumePartitionKey)).next_start_row),
      2
    );
    await service.resumePendingJobs();
    const recoveredStatus = await waitForStatus(service, resumable.job.id);
    assert.ok(['complete', 'complete_with_anomalies'].includes(recoveredStatus.status));
    assert.equal(recoveredStatus.retrievedValidLocations, 3);

    const quotaWait = await service.discover({ country: 'Morocco' });
    const quotaWaitStatus = await waitForStatus(service, quotaWait.jobId);
    assert.equal(quotaWaitStatus.status, 'waiting_quota');
    assert.equal(quotaWaitStatus.quotaWait.providerCode, 11);
    assert.equal(await repository.getPublishedCountry('MA'), null);

    const publishedBeforeFailedRefresh = await repository.getPublishedCountry('XK');
    failingService = createDiscoveryService({
      repository,
      geonames: {
        async countryInfo() {
          throw new GeoNamesError('fixture refresh quota reached', {
            providerCode: 11,
            retryAt: new Date(Date.now() + 60 * 60 * 1000).toISOString(),
            quota: true
          });
        },
        async search() {
          throw new Error('country metadata should fail first');
        }
      },
      config,
      logger
    });
    const quotaWaitRefresh = await failingService.discover({
      country: 'XK',
      refresh: true
    });
    const quotaWaitRefreshStatus = await waitForStatus(
      failingService,
      quotaWaitRefresh.jobId
    );
    assert.equal(quotaWaitRefreshStatus.status, 'waiting_quota');
    assert.equal(
      (await repository.getPublishedCountry('XK')).published_job_id,
      publishedBeforeFailedRefresh.published_job_id
    );

    console.log(JSON.stringify({
      status: 'passed',
      postgresVersion: (await pool.query('SHOW server_version')).rows[0].server_version,
      concurrentRequests: parallelResponses.length,
      uniqueConcurrentJobs: new Set(parallelBodies.map((body) => body.jobId)).size,
      refreshConcurrentRequests: refreshRequests.length,
      refreshUniqueJobs: new Set(refreshBodies.map((body) => body.jobId)).size,
      fixtureAdministrativePagination: 'passed',
      fixtureSpatialFallback: 'passed',
      fixtureForeignRejection: spatialStatus.foreignRecordCount,
      fixtureInvalidRecordQuarantine: spatialStatus.invalidRecordCount,
      fixtureBoundaryDeduplication: spatialStatus.duplicateCount,
      cacheProviderCallsAdded,
      checkpointResumeStatus: recoveredStatus.status,
      checkpointResumeLocations: recoveredStatus.retrievedValidLocations,
      quotaWaitStatus: quotaWaitStatus.status,
      publishedDatasetPreservedDuringQuotaWait: true,
      quotaWaitRefreshStatus: quotaWaitRefreshStatus.status,
      publishedDatasetPreservedDuringQuotaWaitRefresh: true
    }, null, 2));

    await app.close();
    await service.shutdown();
    if (failingService) await failingService.shutdown();
  } finally {
    await pool.end();
    await adminPool.query(`DROP SCHEMA ${schemaName} CASCADE`);
    await adminPool.end();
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
