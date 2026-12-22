'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { normalizeCountry } = require('../src/country');
const {
  deterministicUuid,
  subdivideBoundingBox,
  boundsCenter
} = require('../src/service');
const { createApp } = require('../src/app');

test('normalizes supported country names and alpha-2 codes', () => {
  assert.equal(normalizeCountry('Morocco'), 'MA');
  assert.equal(normalizeCountry('NL'), 'NL');
  assert.equal(normalizeCountry('Turkey'), 'TR');
  assert.throws(() => normalizeCountry('Atlantis'), RangeError);
});

test('plan identifiers are deterministic and partition paths derive boxes from stored bounds', () => {
  const first = deterministicUuid('canonical plan request');
  assert.equal(first, deterministicUuid('canonical plan request'));
  assert.match(first, /^[0-9a-f]{8}-[0-9a-f]{4}-5[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);

  const root = { north: 4, south: 0, east: 8, west: 0 };
  assert.deepEqual(subdivideBoundingBox(root, '0'), {
    north: 4,
    south: 0,
    east: 4,
    west: 0
  });
  assert.deepEqual(subdivideBoundingBox(root, '1'), {
    north: 4,
    south: 0,
    east: 8,
    west: 4
  });
  assert.deepEqual(boundsCenter(subdivideBoundingBox(root, '0')), {
    latitude: 2,
    longitude: 2
  });
  assert.throws(() =>
    subdivideBoundingBox({ north: 1, south: 1, east: 1, west: 1 }, '0')
  );
});

test('planner API rejects coordinate and radius fields as input', async (t) => {
  const app = createApp({
    repository: { ping: async () => {} },
    geographic: { health: async () => ({ status: 'ok' }) },
    service: {
      createPlan: async ({ country, keywords, city }) => ({
        planId: '4c4a48f4-4d0b-47b6-9a70-3c7f7f870123',
        countryCode: country === 'Morocco' ? 'MA' : 'NL',
        keywords,
        city: city || null,
        status: 'queued'
      }),
      getPlan: async () => null,
      getJobs: async () => null,
      getAnomalies: async () => null,
      pausePlan: async () => null,
      resumePlan: async () => null,
      expandPlan: async () => null,
      claimJobs: async () => null,
      saveJobResult: async () => ({ status: 'succeeded' })
    },
    logger: false
  });
  t.after(() => app.close());

  const accepted = await app.inject({
    method: 'POST',
    url: '/plans',
    payload: { keywords: ['Dentists'], country: 'Morocco', city: 'Casablanca' }
  });
  assert.equal(accepted.statusCode, 202);

  const rejected = await app.inject({
    method: 'POST',
    url: '/plans',
    payload: {
      keywords: ['Dentists'],
      country: 'Morocco',
      latitude: 33.5,
      radius: 5
    }
  });
  assert.equal(rejected.statusCode, 400);

  const invalidExpansion = await app.inject({
    method: 'POST',
    url: '/plans/4c4a48f4-4d0b-47b6-9a70-3c7f7f870123/expand',
    payload: { scope: 'geographic_subdivision', partitionPath: '01', north: 33.5 }
  });
  assert.equal(invalidExpansion.statusCode, 400);
});

test('job lease renewal delegates only the authenticated worker ID', async (t) => {
  const renewed = [];
  const app = createApp({
    repository: { ping: async () => {} },
    geographic: { health: async () => ({ status: 'ok' }) },
    service: {
      renewJobLease: async (input) => {
        renewed.push(input);
        return {
          jobId: input.jobId,
          workerId: input.workerId,
          leaseSeconds: 120,
          leaseExpiresAt: '2026-12-22T12:00:00.000Z'
        };
      }
    },
    logger: false
  });
  t.after(() => app.close());

  const jobId = 'c799df20-8944-4db4-bf61-0d3a813d0544';
  const response = await app.inject({
    method: 'POST',
    url: `/jobs/${jobId}/lease/renew`,
    payload: { workerId: 'maps-worker-1' }
  });
  assert.equal(response.statusCode, 200);
  assert.equal(response.json().leaseSeconds, 120);
  assert.deepEqual(renewed, [{ jobId, workerId: 'maps-worker-1' }]);

  const invalid = await app.inject({
    method: 'POST',
    url: `/jobs/${jobId}/lease/renew`,
    payload: { workerId: 'maps-worker-1', leaseSeconds: 999999 }
  });
  assert.equal(invalid.statusCode, 400);
});
