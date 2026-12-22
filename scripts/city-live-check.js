'use strict';

const { Pool } = require('pg');

const baseUrl = process.env.SERVICE_URL || 'http://127.0.0.1:3001';
const expectedCities = [
  { city: 'Casablanca', country: 'Morocco', code: 'MA', geonameId: 2553604 },
  { city: 'Amsterdam', country: 'Netherlands', code: 'NL', geonameId: 2759794 },
  { city: 'Istanbul', country: 'Turkey', code: 'TR', geonameId: 745044 }
];

const missing = ['DATABASE_URL', 'GEONAMES_USERNAME']
  .filter((name) => !process.env[name]);
if (missing.length) {
  console.error(JSON.stringify({
    status: 'blocked',
    reason: 'Live city verification requires the service GeoNames credential and PostgreSQL connection.',
    missing
  }, null, 2));
  process.exit(2);
}

async function request(path, options) {
  const response = await fetch(`${baseUrl}${path}`, options);
  const body = await response.json();
  return { status: response.status, body };
}

async function discoverCity(city, country) {
  return request('/discover/city', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ city, country })
  });
}

async function main() {
  const pool = new Pool({ connectionString: process.env.DATABASE_URL });
  try {
    const health = await request('/health');
    if (health.status !== 200 || health.body.status !== 'ok') {
      throw new Error(`Service health check failed: ${JSON.stringify(health.body)}`);
    }

    const realResults = [];
    for (const expected of expectedCities) {
      const started = Date.now();
      const { status, body } = await discoverCity(expected.city, expected.country);
      if (status !== 200 || body.status !== 'resolved') {
        throw new Error(`${expected.city} did not resolve: ${status} ${JSON.stringify(body)}`);
      }
      if (body.countryCode !== expected.code ||
          body.resolvedCity.countryCode !== expected.code ||
          body.resolvedCity.geonameId !== expected.geonameId) {
        throw new Error(`${expected.city} resolved to unexpected country or GeoNames ID`);
      }
      const city = body.resolvedCity;
      if (!Number.isFinite(city.latitude) || city.latitude < -90 || city.latitude > 90 ||
          !Number.isFinite(city.longitude) || city.longitude < -180 || city.longitude > 180) {
        throw new Error(`${expected.city} has invalid coordinates`);
      }
      if (!body.boundaryStatus.available ||
          body.boundaryStatus.type !== 'bounding_box' ||
          city.boundary?.type !== 'bounding_box') {
        throw new Error(`${expected.city} had no GeoNames bounding box`);
      }
      if (city.boundary.accuracyLevel !== 0) {
        throw new Error(`${expected.city} GeoNames bounding box accuracy level changed`);
      }
      if (body.neighborhoodStatus.count !== body.neighborhoods.length ||
          body.neighborhoods.some((item) =>
            item.countryCode !== expected.code ||
            item.featureClass !== 'P' ||
            item.featureCode !== 'PPLX'
          )) {
        throw new Error(`${expected.city} neighborhood records failed validation`);
      }

      const cacheStarted = Date.now();
      const repeated = await discoverCity(expected.city, expected.code);
      if (repeated.status !== 200 || !repeated.body.cache.hit ||
          repeated.body.cache.providerRequestCount !== 0 ||
          repeated.body.resolvedCity.geonameId !== expected.geonameId) {
        throw new Error(`${expected.city} PostgreSQL cache was not reused`);
      }
      realResults.push({
        city: expected.city,
        countryCode: body.countryCode,
        geonameId: city.geonameId,
        coordinates: { latitude: city.latitude, longitude: city.longitude },
        featureCode: city.featureCode,
        boundary: city.boundary,
        polygonBoundaryAvailable: false,
        neighborhoods: body.neighborhoodStatus.count,
        neighborhoodCompleteness: body.neighborhoodStatus.complete,
        duplicateNeighborhoodCount: body.duplicateNeighborhoodCount,
        providerRequestCount: body.cache.hit
          ? body.cache.originalProviderRequestCount
          : body.cache.providerRequestCount,
        requestWasCacheHit: body.cache.hit,
        durationMs: Date.now() - started,
        cacheReuse: {
          hit: repeated.body.cache.hit,
          additionalProviderRequests: repeated.body.cache.providerRequestCount,
          durationMs: Date.now() - cacheStarted
        }
      });
    }

    const concurrentStarted = Date.now();
    const concurrent = await Promise.all(Array.from({ length: 5 }, () =>
      discoverCity('Springfield')
    ));
    if (concurrent.some(({ status, body }) =>
      status !== 200 || body.status !== 'ambiguous' ||
      body.candidateCount !== 147 || body.candidatesComplete !== true
    )) {
      throw new Error('Springfield did not return the complete ambiguous GeoNames candidate set');
    }
    const distinctCandidateIds = new Set(
      concurrent[0].body.candidates.map((candidate) => candidate.geonameId)
    );
    if (distinctCandidateIds.size !== concurrent[0].body.candidates.length ||
        concurrent[0].body.uniqueCandidateCount !== distinctCandidateIds.size) {
      throw new Error('Ambiguous city candidates were not deduplicated by GeoNames ID');
    }
    if (new Set(concurrent.map(({ body }) => body.status)).size !== 1) {
      throw new Error('Concurrent Springfield lookups returned inconsistent resolution');
    }
    const springfieldProviderRequests = Math.max(...concurrent.map(({ body }) =>
      body.cache.hit
        ? Number(body.cache.originalProviderRequestCount)
        : Number(body.cache.providerRequestCount)
    ));

    const invalidInput = await request('/discover/city', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        city: 'Casablanca',
        country: 'MA',
        latitude: 33.58831,
        radius: 5
      })
    });
    if (invalidInput.status !== 400) {
      throw new Error('City endpoint accepted coordinates or radius as user inputs');
    }
    const invalidCountry = await discoverCity('Casablanca', 'Atlantis');
    if (invalidCountry.status !== 400) {
      throw new Error('Invalid country was not rejected by city resolution');
    }

    const persisted = await pool.query(
      `SELECT
         (SELECT COUNT(*) FROM city_records
           WHERE geoname_id = ANY($1::bigint[]))::int AS cities,
         (SELECT COUNT(*) FROM city_neighborhoods
           WHERE city_geoname_id = ANY($1::bigint[]))::int AS neighborhoods,
         (SELECT COUNT(*) FROM city_search_cache
           WHERE (country_key, city_key) IN
             (('MA', 'casablanca'), ('NL', 'amsterdam'), ('TR', 'istanbul'),
              ('*', 'springfield')))::int AS cache_entries`,
      [expectedCities.map((item) => item.geonameId)]
    );
    if (persisted.rows[0].cities !== 3 || persisted.rows[0].cache_entries !== 4) {
      throw new Error(`City cache records were not persisted: ${JSON.stringify(persisted.rows[0])}`);
    }

    console.log(JSON.stringify({
      status: 'passed',
      provider: 'real GeoNames REST API via Fastify service',
      realCities: realResults,
      ambiguity: {
        city: 'Springfield',
        reportedCandidates: concurrent[0].body.candidateCount,
        uniqueCandidates: distinctCandidateIds.size,
        countriesRepresented: new Set(
          concurrent[0].body.candidates.map((candidate) => candidate.countryCode)
        ).size,
        candidatesComplete: concurrent[0].body.candidatesComplete,
        explicitStatus: concurrent[0].body.status,
        duplicateCandidates: concurrent[0].body.duplicateCandidateCount,
        providerRequestsForUniqueLookup: springfieldProviderRequests
      },
      concurrentRequests: {
        count: concurrent.length,
        status: 'ambiguous for all',
        cacheHits: concurrent.filter(({ body }) => body.cache.hit).length,
        durationMs: Date.now() - concurrentStarted
      },
      persistence: persisted.rows[0],
      gpsAndRadiusInputsRejected: true,
      invalidCountryRejected: true,
      boundaryNote: 'GeoNames getJSON supplied bounding boxes (accuracyLevel 0), not polygon boundaries.',
      neighborhoodNote: 'Neighborhoods are only the direct GeoNames PPLX child records returned; no geographic areas were inferred.'
    }, null, 2));
  } finally {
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
