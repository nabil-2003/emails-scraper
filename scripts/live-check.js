'use strict';

const fs = require('node:fs');
const path = require('node:path');
const { spawnSync } = require('node:child_process');

const BASE_URL = process.env.SERVICE_URL || 'http://127.0.0.1:3001';
const required = ['GEONAMES_USERNAME', 'DATABASE_URL'];
const missing = required.filter((name) => !process.env[name]);
const countries = [
  {
    country: 'Netherlands',
    code: 'NL',
    reportedTotal: 7743,
    previousValid: 7742,
    fixture: 'geonames-NL-validated.json'
  },
  {
    country: 'Morocco',
    code: 'MA',
    reportedTotal: 46981,
    previousValid: 46942,
    fixture: 'geonames-MA-reconciled.json'
  },
  {
    country: 'Turkey',
    code: 'TR',
    reportedTotal: 54607,
    previousValid: 54606,
    fixture: 'geonames-TR-validated.json'
  }
];

if (missing.length) {
  console.error(JSON.stringify({
    status: 'blocked',
    reason: 'Live GeoNames/PostgreSQL verification requires configured credentials and database access.',
    missing
  }, null, 2));
  process.exit(2);
}

async function request(endpoint, options) {
  const response = await fetch(`${BASE_URL}${endpoint}`, options);
  const body = await response.json();
  if (!response.ok) throw new Error(`${response.status} ${JSON.stringify(body)}`);
  return { response, body };
}

async function waitForJob(jobId) {
  const deadline = Date.now() + 60 * 60 * 1000;
  while (Date.now() < deadline) {
    const { body } = await request(`/discover/${jobId}/status`);
    if (['complete', 'complete_with_anomalies', 'partial', 'failed'].includes(body.status)) {
      return body;
    }
    await new Promise((resolve) => setTimeout(resolve, 1000));
  }
  throw new Error(`Timed out waiting for job ${jobId}`);
}

async function discover(country) {
  const started = Date.now();
  const { response, body: accepted } = await request('/discover', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      country: country.country,
      refresh: process.env.LIVE_REFRESH === 'true'
    })
  });
  if (!['NL', 'MA', 'TR'].includes(accepted.countryCode)) {
    throw new Error(`${country.country} normalized to ${accepted.countryCode}`);
  }
  const status = await waitForJob(accepted.jobId);
  if (!['complete', 'complete_with_anomalies'].includes(status.status)) {
    throw new Error(`${country.country} discovery ended ${status.status}: ${status.error}`);
  }
  if (status.administrativePartitionsCompleted < 1) {
    throw new Error(`${country.country} did not complete administrative partitions`);
  }
  const locations = await fetchAllPlaces(`/discover/${accepted.jobId}/places`);
  const { body: published } = await request(
    `/countries/${accepted.countryCode}/places?limit=1&offset=0`
  );
  if (published.jobId !== accepted.jobId ||
      published.total !== locations.length ||
      published.places.length !== 1) {
    throw new Error(`${country.country} was not served from the published-country endpoint`);
  }
  const uniqueIds = new Set(locations.map((location) => location.geonameId));
  const invalidRecords = locations.filter((location) =>
    location.countryCode !== country.code ||
    !Number.isSafeInteger(location.geonameId) ||
    !Number.isFinite(location.latitude) || location.latitude < -90 || location.latitude > 90 ||
    !Number.isFinite(location.longitude) || location.longitude < -180 || location.longitude > 180 ||
    location.featureClass !== 'P' || !location.featureCode
  );
  if (invalidRecords.length) {
    throw new Error(`${country.country} published ${invalidRecords.length} invalid or foreign records`);
  }
  const expectedIds = fixtureIds(country.fixture);
  const actualIds = uniqueIds;
  let matched = 0;
  for (const id of actualIds) if (expectedIds.has(id)) matched += 1;
  const fixtureComparison = {
    previousFixtureRecords: expectedIds.size,
    actualRecords: actualIds.size,
    matchedGeoNamesIds: matched,
    missingFromActual: [...expectedIds].filter((id) => !actualIds.has(id)).length,
    newSinceFixture: [...actualIds].filter((id) => !expectedIds.has(id)).length
  };
  return {
    country: country.country,
    countryCode: accepted.countryCode,
    jobId: accepted.jobId,
    refresh: accepted.refresh,
    status: status.status,
    httpStatus: response.status,
    durationMs: Date.now() - started,
    apiRequestCount: status.apiRequestCount,
    providerReportedTotal: status.providerReportedTotal,
    retrievedRawRecords: status.retrievedRawRecords,
    uniqueValidLocations: status.retrievedValidLocations,
    duplicateCount: status.duplicateCount,
    foreignRecordCount: status.foreignRecordCount,
    invalidRecordCount: status.invalidRecordCount,
    unresolvedPartitions: status.unresolvedPartitions,
    completedPartitions: status.completedPartitions,
    adminPartitionsCompleted: status.administrativePartitionsCompleted,
    spatialPartitionsCompleted: status.spatialPartitionsCompleted,
    coveragePercent: status.reconciliation.coveragePercent,
    unexplainedCountDifference: status.reconciliation.unexplainedCountDifference,
    previousExperiment: {
      reportedTotal: country.reportedTotal,
      validRecords: country.previousValid,
      ...fixtureComparison
    }
  };
}

function fixtureIds(filename) {
  const filepath = path.join(__dirname, '..', filename);
  if (!fs.existsSync(filepath)) throw new Error(`Missing regression fixture ${filename}`);
  const rows = JSON.parse(fs.readFileSync(filepath, 'utf8'));
  return new Set(rows.map((row) => Number(row.geonameId)));
}

async function fetchAllPlaces(basePath) {
  const locations = [];
  let offset = 0;
  let total = null;
  while (true) {
    const { body } = await request(`${basePath}?limit=1000&offset=${offset}`);
    if (total === null) total = body.total;
    if (body.total !== total || body.offset !== offset) {
      throw new Error('Place pagination returned inconsistent total or offset metadata');
    }
    locations.push(...body.places);
    if (body.nextOffset === null) break;
    if (body.nextOffset <= offset) throw new Error('Place pagination failed to advance');
    offset = body.nextOffset;
  }
  if (locations.length !== total) {
    throw new Error(`Place pagination returned ${locations.length} of ${total} locations`);
  }
  return locations;
}

async function main() {
  const results = [];
  for (const country of countries) results.push(await discover(country));

  const baseline = await waitForJob(results[0].jobId);
  const cacheStarted = Date.now();
  const { body: cacheHit } = await request('/discover', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ country: 'NL' })
  });
  const afterCache = await waitForJob(cacheHit.jobId);
  const cacheDurationMs = Date.now() - cacheStarted;
  if (!cacheHit.cached || cacheHit.cacheStatus !== 'hit' ||
      afterCache.apiRequestCount !== baseline.apiRequestCount) {
    throw new Error('Cache reuse caused additional GeoNames discovery requests');
  }

  const concurrentStarted = Date.now();
  const refreshReplies = await Promise.all(Array.from({ length: 5 }, () =>
    request('/discover', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ country: 'NL', refresh: true })
    })
  ));
  const refreshJobs = new Set(refreshReplies.map(({ body }) => body.jobId));
  if (refreshJobs.size !== 1) {
    throw new Error(`Concurrent refreshes created ${refreshJobs.size} jobs`);
  }
  const refreshed = await waitForJob(refreshReplies[0].body.jobId);
  const concurrentRefreshDurationMs = Date.now() - concurrentStarted;
  if (!['complete', 'complete_with_anomalies'].includes(refreshed.status)) {
    throw new Error(`Explicit refresh ended ${refreshed.status}: ${refreshed.error}`);
  }
  if (refreshReplies.some(({ body }) => !body.refresh)) {
    throw new Error('An explicit refresh request did not report refresh=true');
  }

  const restart = spawnSync(
    'docker',
    ['compose', 'restart', 'geographic-discovery'],
    { encoding: 'utf8' }
  );
  if (restart.status !== 0) {
    throw new Error(`Could not restart service for persistence check: ${restart.stderr.trim()}`);
  }
  const restartDeadline = Date.now() + 30000;
  let healthy = false;
  while (Date.now() < restartDeadline) {
    try {
      await request('/health');
      healthy = true;
      break;
    } catch {
      await new Promise((resolve) => setTimeout(resolve, 500));
    }
  }
  if (!healthy) throw new Error('Service did not become healthy after restart');
  const { body: persistedCache } = await request('/discover', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ country: 'NL' })
  });
  const persistedStatus = await waitForJob(persistedCache.jobId);
  if (!persistedCache.cached || persistedStatus.apiRequestCount !== refreshed.apiRequestCount) {
    throw new Error('Published PostgreSQL dataset was not reused after service restart');
  }

  const invalidCountry = await fetch(`${BASE_URL}/discover`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ country: 'Atlantis' })
  });
  if (invalidCountry.status !== 400) throw new Error('Invalid country was not rejected');

  console.log(JSON.stringify({
    status: 'passed',
    realGeoNames: results,
    cache: {
      hit: cacheHit.cached,
      additionalProviderRequests: afterCache.apiRequestCount - baseline.apiRequestCount,
      responseDurationMs: cacheDurationMs
    },
    concurrentRefresh: {
      requests: refreshReplies.length,
      uniqueJobs: refreshJobs.size,
      refreshedJob: refreshed.jobId,
      providerRequests: refreshed.apiRequestCount,
      durationMs: concurrentRefreshDurationMs
    },
    restart: {
      cacheReused: persistedCache.cached,
      providerRequestsAfterRestart: persistedStatus.apiRequestCount
    },
    note: 'Provider failure, quota, foreign-country, invalid-record, boundary-deduplication and interrupted-resume cases are covered by the separate deterministic PostgreSQL integration test.'
  }, null, 2));
}

main().catch((error) => {
  console.error(JSON.stringify({
    status: 'failed',
    message: error.message,
    stack: error.stack
  }, null, 2));
  process.exitCode = 1;
});
