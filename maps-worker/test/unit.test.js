'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const {
  buildMapsSearchUrl,
  extractPhoneNumber,
  extractPlaceCoordinates,
  extractPlaceId,
  isTransientRequestAbort,
  normalizeBusiness,
  throwIfRestricted
} = require('../src/browser');
const { createApp } = require('../src/app');

test('builds a Maps URL centered on antimeridian-aware job bounds', () => {
  const url = new URL(buildMapsSearchUrl({
    searchQuery: 'Dentists in Fiji',
    coordinates: { latitude: -17, longitude: 178 },
    boundingBox: { north: 10, south: -10, east: -170, west: 170 }
  }));
  assert.match(url.pathname, /Dentists%20in%20Fiji/);
  assert.match(url.pathname, /@0,180,/);
  assert.equal(url.searchParams.get('hl'), 'en');
});

test('normalizes a listing without optional fields and preserves stable identifiers', () => {
  const url = 'https://www.google.com/maps/place/Example/@34.2,-6.8,14z/data=!4m2!3m1!1sChIJplaceid123!3d34.2!4d-6.8';
  const business = normalizeBusiness({
    name: '  Example Clinic  ',
    url,
    cardText: 'Example Clinic'
  }, {
    jobId: '4c4a48f4-4d0b-47b6-9a70-3c7f7f870123',
    searchQuery: 'Dentists in Example'
  });
  assert.equal(business.companyName, 'Example Clinic');
  assert.equal(business.placeId, 'ChIJplaceid123');
  assert.equal(business.latitude, 34.2);
  assert.equal(business.longitude, -6.8);
  assert.equal(business.website, null);
  assert.equal(business.phoneNumber, null);
  assert.equal(business.address, null);
  assert.equal(business.businessCategory, null);
  assert.equal(business.searchJobId, '4c4a48f4-4d0b-47b6-9a70-3c7f7f870123');
  assert.equal(business.sourceQuery, 'Dentists in Example');

  const withPhone = normalizeBusiness({
    name: 'Example Clinic',
    url,
    cardText: 'Example Clinic · Open · Closes 7 PM · 05 20 94 94 91'
  }, {
    jobId: '4c4a48f4-4d0b-47b6-9a70-3c7f7f870123',
    searchQuery: 'Dentists in Example'
  });
  assert.equal(withPhone.phoneNumber, '05 20 94 94 91');
});

test('extracts URL identifiers and rejects coordinates outside valid ranges', () => {
  assert.equal(
    extractPlaceId('https://www.google.com/maps/search/?query_place_id=ChIJanother'),
    'ChIJanother'
  );
  assert.deepEqual(
    extractPlaceCoordinates('/maps/place/a/data=!3d33.5!4d-7.6'),
    { latitude: 33.5, longitude: -7.6 }
  );
  assert.equal(extractPlaceCoordinates('/maps/place/a/data=!3d95!4d-7'), null);
});

test('extracts phone numbers from real result-card text and ignores browser aborts', () => {
  assert.equal(
    extractPhoneNumber('ANFA DENTAL CLINIC · address 1234567 · Closes 7 PM · 05 20 94 94 91'),
    '05 20 94 94 91'
  );
  assert.equal(extractPhoneNumber('Open · Closes 7 PM'), null);
  assert.equal(isTransientRequestAbort('net::ERR_ABORTED'), true);
  assert.equal(isTransientRequestAbort('net::ERR_CONNECTION_RESET'), false);
});

test('classifies Google CAPTCHA and unusual-traffic pages as restrictions', () => {
  assert.throws(() => throwIfRestricted({
    restricted: true,
    text: 'Complete the CAPTCHA; verify you are a person.',
    url: 'https://www.google.com/maps'
  }), (error) => error.restriction === 'captcha');
  assert.throws(() => throwIfRestricted({
    restricted: true,
    text: 'Unusual traffic from your computer network.',
    url: 'https://www.google.com/maps'
  }), (error) => error.restriction === 'unusual_traffic');
});

test('Maps Worker routes validate start input and expose execution results', async (t) => {
  const app = createApp({
    repository: {
      ping: async () => {},
      getExecution: async (id) => ({ executionId: id }),
      listBusinesses: async (_id, limit, offset) => ({ limit, offset, businesses: [] })
    },
    planner: { health: async () => ({ status: 'ok' }) },
    service: {
      start: async (planId) => ({ planId, status: 'running' }),
      pause: async () => ({ status: 'paused' }),
      resume: async () => ({ status: 'running' }),
      getStatus: async () => ({ status: 'idle' }),
      getExecution: async (id) => ({ executionId: id }),
      getBusinesses: async (_id, limit, offset) => ({ limit, offset, businesses: [] })
    },
    logger: false
  });
  t.after(() => app.close());

  const planId = 'c799df20-8944-4db4-bf61-0d3a813d0544';
  const started = await app.inject({
    method: 'POST',
    url: '/worker/start',
    payload: { planId }
  });
  assert.equal(started.statusCode, 202);
  assert.equal(started.json().planId, planId);

  const invalid = await app.inject({
    method: 'POST',
    url: '/worker/start',
    payload: { planId, query: 'unexpected input' }
  });
  assert.equal(invalid.statusCode, 400);
});
