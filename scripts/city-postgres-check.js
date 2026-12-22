'use strict';

const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { Pool } = require('pg');
const { loadConfig } = require('../src/config');
const { Repository, runMigrations } = require('../src/repository');
const { createDiscoveryService } = require('../src/service');
const { createApp } = require('../src/app');

function cityRecord(id, countryCode, name, overrides = {}) {
  return {
    geonameId: id,
    name,
    toponymName: name,
    countryCode,
    countryName: countryCode,
    lat: '52.1',
    lng: '5.1',
    population: '10',
    fcl: 'P',
    fcode: 'PPL',
    adminCode1: '01',
    adminName1: 'Fixture region',
    ...overrides
  };
}

function createFixtureGeoNames() {
  const calls = [];
  const fixtureCity = cityRecord(990000001, 'NL', 'Fixture Town');
  const neighborhoods = [
    cityRecord(990000011, 'NL', 'Fixture Quarter A', { fcode: 'PPLX' }),
    cityRecord(990000012, 'NL', 'Fixture Quarter B', { fcode: 'PPLX' }),
    cityRecord(990000011, 'NL', 'Fixture Quarter A', { fcode: 'PPLX' })
  ];
  return {
    calls,
    async search(filters, startRow, maxRows) {
      calls.push({ endpoint: 'searchJSON', filters, startRow, maxRows });
      let places;
      if (filters.name_equals === 'Springfield') {
        places = [
          cityRecord(990000021, 'US', 'Springfield'),
          cityRecord(990000022, 'GB', 'Springfield'),
          cityRecord(990000022, 'GB', 'Springfield')
        ];
      } else {
        places = filters.country === 'NL' ? [fixtureCity] : [];
      }
      return {
        totalResultsCount: places.length,
        places: places.slice(startRow, startRow + maxRows)
      };
    },
    async getGeoname(geonameId) {
      calls.push({ endpoint: 'getJSON', geonameId });
      return {
        ...fixtureCity,
        geonameId,
        bbox: { north: '53', south: '51', east: '6', west: '4', accuracyLevel: 0 }
      };
    },
    async children(geonameId, startRow, maxRows) {
      calls.push({ endpoint: 'childrenJSON', geonameId, startRow, maxRows });
      return {
        totalResultsCount: neighborhoods.length,
        places: neighborhoods.slice(startRow, startRow + maxRows)
      };
    }
  };
}

async function main() {
  if (!process.env.DATABASE_URL) {
    console.error(JSON.stringify({
      status: 'blocked',
      reason: 'City PostgreSQL integration tests require DATABASE_URL.'
    }, null, 2));
    process.exitCode = 2;
    return;
  }

  const schemaName = `city_test_${randomUUID().replaceAll('-', '')}`;
  const adminPool = new Pool({ connectionString: process.env.DATABASE_URL });
  await adminPool.query(`CREATE SCHEMA ${schemaName}`);
  const config = loadConfig({
    ...process.env,
    GEONAMES_USERNAME: process.env.GEONAMES_USERNAME || 'integration-test',
    GEONAMES_BASE_URL: 'https://unused.invalid',
    GEONAMES_PAGE_SIZE: '2',
    GEONAMES_MAX_START_ROW: '2',
    GEONAMES_RATE_INTERVAL_MS: '0',
    GEONAMES_RETRY_ATTEMPTS: '0',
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
  let service = createDiscoveryService({ repository, geonames, config, logger });
  let app = createApp({ repository, service, config, logger: false });

  try {
    await runMigrations(pool);
    await app.ready();

    const parallel = await Promise.all(Array.from({ length: 5 }, () =>
      app.inject({
        method: 'POST',
        url: '/discover/city',
        payload: { city: 'Fixture Town', country: 'Netherlands' }
      })
    ));
    assert.ok(
      parallel.every((response) => response.statusCode === 200),
      JSON.stringify(parallel.map((response) => ({
        statusCode: response.statusCode,
        body: response.json()
      })))
    );
    const first = parallel[0].json();
    assert.equal(first.status, 'resolved');
    assert.equal(first.countryCode, 'NL');
    assert.equal(first.resolvedCity.geonameId, 990000001);
    assert.equal(first.boundaryStatus.type, 'bounding_box');
    assert.equal(first.neighborhoodStatus.count, 2);
    assert.equal(first.duplicateNeighborhoodCount, 1);
    assert.equal(parallel.filter((response) =>
      !response.json().cache.hit
    ).length, 1);
    assert.equal(new Set(parallel.map((response) =>
      response.json().resolvedCity.geonameId
    )).size, 1);
    assert.equal(geonames.calls.length, 4);

    const persisted = await pool.query(
      `SELECT
         (SELECT COUNT(*) FROM city_records)::int AS cities,
         (SELECT COUNT(*) FROM city_neighborhoods)::int AS neighborhoods,
         (SELECT COUNT(*) FROM city_search_cache)::int AS cache_entries`
    );
    assert.deepEqual(persisted.rows[0], { cities: 1, neighborhoods: 2, cache_entries: 1 });

    const callCount = geonames.calls.length;
    const cached = await app.inject({
      method: 'POST',
      url: '/discover/city',
      payload: { city: 'Fixture Town', country: 'NL' }
    });
    assert.equal(cached.json().cache.hit, true);
    assert.equal(cached.json().cache.providerRequestCount, 0);
    assert.equal(geonames.calls.length, callCount);

    const ambiguous = await app.inject({
      method: 'POST',
      url: '/discover/city',
      payload: { city: 'Springfield' }
    });
    assert.equal(ambiguous.statusCode, 200);
    assert.equal(ambiguous.json().status, 'ambiguous');
    assert.equal(ambiguous.json().candidateCount, 3);
    assert.equal(ambiguous.json().uniqueCandidateCount, 2);
    assert.equal(ambiguous.json().duplicateCandidateCount, 1);
    assert.equal(ambiguous.json().resolvedCity, null);
    assert.equal(ambiguous.json().boundaryStatus.available, false);
    const afterAmbiguous = geonames.calls.length;
    const ambiguousCached = await app.inject({
      method: 'POST',
      url: '/discover/city',
      payload: { city: 'Springfield' }
    });
    assert.equal(ambiguousCached.json().cache.hit, true);
    assert.equal(geonames.calls.length, afterAmbiguous);

    const rejectsCoordinates = await app.inject({
      method: 'POST',
      url: '/discover/city',
      payload: { city: 'Fixture Town', country: 'NL', latitude: 52.1, radius: 5 }
    });
    assert.equal(rejectsCoordinates.statusCode, 400);
    const invalidCountry = await app.inject({
      method: 'POST',
      url: '/discover/city',
      payload: { city: 'Fixture Town', country: 'Atlantis' }
    });
    assert.equal(invalidCountry.statusCode, 400);

    await app.close();
    service = createDiscoveryService({ repository, geonames, config, logger });
    app = createApp({ repository, service, config, logger: false });
    await app.ready();
    const afterRestart = await app.inject({
      method: 'POST',
      url: '/discover/city',
      payload: { city: 'Fixture Town', country: 'NL' }
    });
    assert.equal(afterRestart.json().cache.hit, true);
    assert.equal(geonames.calls.length, afterAmbiguous);

    console.log(JSON.stringify({
      status: 'passed',
      provider: 'deterministic fixture (simulated; no live GeoNames calls)',
      concurrency: { requests: parallel.length, providerRequests: 4 },
      persistence: persisted.rows[0],
      cacheReuse: true,
      ambiguity: {
        candidateCount: ambiguous.json().candidateCount,
        uniqueCandidateCount: ambiguous.json().uniqueCandidateCount,
        duplicateCandidateCount: ambiguous.json().duplicateCandidateCount,
        explicitStatus: ambiguous.json().status,
        cacheReuse: true
      },
      gpsAndRadiusInputsRejected: true,
      restartCacheReuse: true
    }, null, 2));
  } finally {
    await app.close();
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
