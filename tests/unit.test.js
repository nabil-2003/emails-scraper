'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { normalizeCountry } = require('../src/country');
const { createGeoNamesClient, GeoNamesError } = require('../src/geonames');
const {
  providerCapacity,
  normalizePlace,
  countryBounds,
  splitBounds
} = require('../src/discovery-engine');
const { loadConfig } = require('../src/config');
const { createApp } = require('../src/app');
const {
  normalizeCityRecord,
  normalizeBoundary,
  providerCapacity: cityProviderCapacity
} = require('../src/city-discovery');

const providerConfig = {
  geonamesUsername: 'test-user',
  geonamesBaseUrl: 'https://example.test',
  geonamesTimeoutMs: 1000,
  geonamesPageSize: 1000,
  geonamesMaxStartRow: 5000,
  geonamesRateIntervalMs: 0,
  geonamesRetryAttempts: 0,
  geonamesRetryBaseMs: 1
};

test('normalizes country names and alpha-2 codes dynamically', () => {
  assert.equal(normalizeCountry('NL'), 'NL');
  assert.equal(normalizeCountry('Netherlands'), 'NL');
  assert.equal(normalizeCountry('Morocco'), 'MA');
  assert.equal(normalizeCountry('Turkey'), 'TR');
  assert.equal(normalizeCountry('Türkiye'), 'TR');
});

test('rejects unsupported country values', () => {
  assert.throws(() => normalizeCountry('Atlantis'), RangeError);
  assert.throws(() => normalizeCountry(''), TypeError);
});

test('validates city records and preserves GeoNames bounding boxes without inventing polygons', () => {
  const raw = {
    geonameId: 123,
    name: 'Example City',
    toponymName: 'Example',
    countryCode: 'NL',
    countryName: 'Netherlands',
    lat: '52.1',
    lng: '5.1',
    population: '10',
    fcl: 'P',
    fcode: 'PPL'
  };
  const normalized = normalizeCityRecord(raw, 'NL');
  assert.equal(normalized.record.geonameId, 123);
  assert.equal(normalized.record.latitude, 52.1);
  assert.equal(normalized.record.region, null);
  assert.equal(normalizeCityRecord({ ...raw, countryCode: 'BE' }, 'NL').foreign, true);
  assert.ok(normalizeCityRecord({ ...raw, lng: '181' }, 'NL').errors.includes('invalid longitude'));
  assert.deepEqual(normalizeBoundary({
    north: '53',
    south: '51',
    east: '6',
    west: '4',
    accuracyLevel: 0
  }), {
    type: 'bounding_box',
    source: 'GeoNames getJSON',
    north: 53,
    south: 51,
    east: 6,
    west: 4,
    accuracyLevel: 0
  });
  assert.equal(normalizeBoundary({ north: 91, south: 51, east: 6, west: 4 }), null);
});

test('city pagination capacity follows the provider ceiling, not an arbitrary result limit', () => {
  assert.equal(cityProviderCapacity(providerConfig), 6000);
  assert.equal(cityProviderCapacity({
    ...providerConfig,
    geonamesPageSize: 100,
    geonamesMaxStartRow: 250
  }), 300);
});

test('uses provider pagination limits as partition capacity, not a result cap', () => {
  assert.equal(providerCapacity(providerConfig), 6000);
  assert.equal(providerCapacity({ ...providerConfig, geonamesPageSize: 1000, geonamesMaxStartRow: 500 }), 1000);
});

test('normalizes valid featureClass P records and rejects foreign records', () => {
  const raw = {
    geonameId: 123,
    name: 'Example',
    toponymName: 'Example toponym',
    countryCode: 'NL',
    countryName: 'Netherlands',
    fcl: 'P',
    fcode: 'PPL',
    lat: '52.1',
    lng: '5.1',
    population: '10',
    adminCode1: '01'
  };
  assert.deepEqual(normalizePlace(raw, 'NL').record, {
    geonameId: 123,
    name: 'Example',
    toponymName: 'Example toponym',
    countryCode: 'NL',
    countryName: 'Netherlands',
    latitude: 52.1,
    longitude: 5.1,
    population: 10,
    featureClass: 'P',
    featureCode: 'PPL',
    adminCode1: '01',
    adminCode2: null,
    adminCode3: null,
    adminCode4: null,
    adminName1: null,
    providerRecord: raw
  });
  assert.equal(normalizePlace({ ...raw, countryCode: 'BE' }, 'NL').foreign, true);
  assert.ok(normalizePlace({ ...raw, lng: '181' }, 'NL').errors.includes('invalid longitude'));
});

test('normalizes bounds and splits antimeridian and longest-axis boxes', () => {
  assert.deepEqual(countryBounds({
    north: 10,
    south: -10,
    east: -170,
    west: 170
  }), [
    { north: 10, south: -10, east: 180, west: 170 },
    { north: 10, south: -10, east: -170, west: -180 }
  ]);
  assert.deepEqual(splitBounds({ north: 4, south: 0, east: 8, west: 0 }), [
    { north: 4, south: 0, east: 4, west: 0 },
    { north: 4, south: 0, east: 8, west: 4 }
  ]);
  assert.equal(splitBounds({ north: 1, south: 1, east: 1, west: 1 }), null);
});

test('GeoNames uses searchJSON, configured page size and startRow', async (t) => {
  let requested;
  const client = createGeoNamesClient({
    ...providerConfig,
    geonamesPageSize: 50
  }, async (url) => {
    requested = new URL(url);
    return new Response(JSON.stringify({
      totalResultsCount: 1,
      geonames: [{
        geonameId: 123,
        name: 'Example',
        countryCode: 'NL',
        fcl: 'P',
        fcode: 'PPL'
      }]
    }), { status: 200 });
  });

  await t.test('GeoNames city detail and children calls use their REST endpoints and page parameters', async () => {
    const requested = [];
    const client = createGeoNamesClient(providerConfig, async (url) => {
      const parsed = new URL(url);
      requested.push(parsed);
      if (parsed.pathname.endsWith('/getJSON')) {
        return new Response(JSON.stringify({ geonameId: 123, name: 'Example' }), { status: 200 });
      }
      return new Response(JSON.stringify({
        totalResultsCount: 1,
        geonames: [{ geonameId: 124, name: 'Quarter', fcl: 'P', fcode: 'PPLX' }]
      }), { status: 200 });
    });
    assert.equal((await client.getGeoname(123)).geonameId, 123);
    const children = await client.children(123, 2, 10);
    assert.equal(children.totalResultsCount, 1);
    assert.equal(requested[0].pathname, '/getJSON');
    assert.equal(requested[1].pathname, '/childrenJSON');
    assert.equal(requested[1].searchParams.get('startRow'), '2');
    assert.equal(requested[1].searchParams.get('maxRows'), '10');
  });

  const result = await client.search({
    country: 'NL',
    featureClass: 'P',
    adminCode1: '00'
  }, 50, 50);
  assert.equal(requested.pathname, '/searchJSON');
  assert.equal(requested.searchParams.get('featureClass'), 'P');
  assert.equal(requested.searchParams.get('maxRows'), '50');
  assert.equal(requested.searchParams.get('startRow'), '50');
  assert.equal(requested.searchParams.get('adminCode1'), '00');
  assert.equal(result.places.length, 1);
});

test('rejects startRow values beyond the provider constraint', async () => {
  const client = createGeoNamesClient(providerConfig, async () => {
    throw new Error('must not fetch');
  });
  await assert.rejects(client.search({ country: 'NL' }, 5001, 1000), RangeError);
});

test('retries transient provider failures and reports quota failures without retry', async () => {
  let attempts = 0;
  const client = createGeoNamesClient({
    ...providerConfig,
    geonamesRetryAttempts: 1
  }, async () => {
    attempts += 1;
    if (attempts === 1) return new Response('temporary', { status: 503 });
    return new Response(JSON.stringify({ totalResultsCount: 0, geonames: [] }), { status: 200 });
  });
  assert.equal((await client.search({ country: 'NL' }, 0, 1000)).totalResultsCount, 0);
  assert.equal(attempts, 2);

  const quotaClient = createGeoNamesClient(providerConfig, async () =>
    new Response(JSON.stringify({ status: { value: 11, message: 'user over daily limit' } }), {
      status: 200
    })
  );
  await assert.rejects(
    quotaClient.search({ country: 'NL' }, 0, 1000),
    (error) => error instanceof GeoNamesError && error.code === 'PROVIDER_QUOTA_EXCEEDED'
  );
});

test('retries network errors and does not retry permanent provider errors', async () => {
  let networkAttempts = 0;
  const networkClient = createGeoNamesClient({
    ...providerConfig,
    geonamesRetryAttempts: 1
  }, async () => {
    networkAttempts += 1;
    if (networkAttempts === 1) throw new Error('temporary DNS failure');
    return new Response(JSON.stringify({ totalResultsCount: 0, geonames: [] }), { status: 200 });
  });
  assert.equal((await networkClient.search({ country: 'NL' }, 0, 1000)).totalResultsCount, 0);
  assert.equal(networkAttempts, 2);

  let permanentAttempts = 0;
  const permanentClient = createGeoNamesClient({
    ...providerConfig,
    geonamesRetryAttempts: 3
  }, async () => {
    permanentAttempts += 1;
    return new Response(JSON.stringify({
      status: { value: 15, message: 'user not found' }
    }), { status: 200 });
  });
  await assert.rejects(
    permanentClient.search({ country: 'NL' }, 0, 1000),
    (error) => error instanceof GeoNamesError && error.permanent
  );
  assert.equal(permanentAttempts, 1);
});

test('loads requested GeoNames settings from environment', () => {
  const config = loadConfig({
    GEONAMES_USERNAME: 'example',
    GEONAMES_BASE_URL: 'https://secure.geonames.org/',
    GEONAMES_PAGE_SIZE: '1000',
    GEONAMES_MAX_START_ROW: '5000'
  });
  assert.equal(config.geonamesBaseUrl, 'https://secure.geonames.org');
  assert.equal(config.geonamesPageSize, 1000);
  assert.equal(config.geonamesMaxStartRow, 5000);
});

test('health endpoint reports database outage and credential state', async (t) => {
  const app = createApp({
    repository: { ping: async () => { throw new Error('database offline'); } },
    service: {},
    config: { geonamesUsername: '' },
    logger: false
  });

  await t.test('city route accepts only city and country inputs', async (t) => {
    const app = createApp({
      repository: { ping: async () => {} },
      service: {
        discoverCity: async ({ city, country }) => ({
          city,
          countryCode: country === 'NL' ? 'NL' : null,
          status: 'ambiguous'
        })
      },
      config: { geonamesUsername: 'test-user' },
      logger: false
    });
    t.after(() => app.close());

    const accepted = await app.inject({
      method: 'POST',
      url: '/discover/city',
      payload: { city: 'Springfield' }
    });
    assert.equal(accepted.statusCode, 200);
    assert.equal(accepted.json().status, 'ambiguous');

    const rejected = await app.inject({
      method: 'POST',
      url: '/discover/city',
      payload: { city: 'Amsterdam', country: 'NL', latitude: 52.37, radius: 5 }
    });
    assert.equal(rejected.statusCode, 400);
  });
  t.after(() => app.close());

  const response = await app.inject({ method: 'GET', url: '/health' });
  assert.equal(response.statusCode, 503);
  assert.deepEqual(response.json(), {
    status: 'unavailable',
    checks: { database: 'unavailable', geonamesCredentials: 'missing' }
  });
});
