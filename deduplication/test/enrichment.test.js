'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { enrichBusinessFromObservation } = require('../src/repository');

function businessRow(overrides = {}) {
  return {
    business_id: 'biz-1',
    status: 'active',
    canonical_name: 'Cafe',
    normalized_name: 'cafe',
    place_id_primary: '0xabc:0xdef',
    place_id_reliable: true,
    country_code: 'MA',
    city: 'Marrakech',
    normalized_city: 'marrakech',
    address: null,
    normalized_address: null,
    latitude: null,
    longitude: null,
    coordinate_reliability: 'missing',
    phone_primary: null,
    website_url_primary: null,
    website_host_primary: null,
    website_domain_primary: null,
    category: null,
    first_observed_at: '2026-01-01T00:00:00.000Z',
    last_observed_at: '2026-01-01T00:00:00.000Z',
    observation_count: 1,
    source_execution_ids: ['exec-1'],
    source_plan_ids: ['plan-1'],
    source_coverage_ids: ['cov-1'],
    search_keywords: [],
    alternate_names: [],
    conflicts: [],
    ...overrides
  };
}

function normalized(overrides = {}) {
  return {
    companyNameRaw: 'Cafe',
    companyNameNormalized: 'cafe',
    placeIdNormalized: '0xabc:0xdef',
    placeIdReliable: true,
    countryCode: 'MA',
    city: 'Marrakech',
    cityNormalized: 'marrakech',
    addressRaw: '1 Rue Test',
    addressNormalized: '1 rue test',
    latitudeNormalized: null,
    longitudeNormalized: null,
    coordinateReliability: 'missing',
    phoneNormalized: '+10000000001',
    websiteUrlNormalized: 'https://cafe.example',
    websiteHost: 'cafe.example',
    websiteRegisteredDomain: 'cafe.example',
    category: 'Restaurant',
    sourceKeyword: null,
    sourceKeywords: [],
    extractedAt: '2026-01-01T00:00:00.000Z',
    ...overrides
  };
}

const sourceRow = {
  business_id: 'source-1',
  execution_id: 'exec-1',
  plan_id: 'plan-1',
  coverage_id: 'cov-1'
};

test('late source fields fill empty canonical values without a new observation', () => {
  const result = enrichBusinessFromObservation(businessRow(), normalized(), sourceRow, 'obs-1');
  assert.equal(result.changed, true);
  assert.equal(result.row.business_id, 'biz-1');
  assert.equal(result.row.observation_count, 1);
  assert.equal(result.row.website_url_primary, 'https://cafe.example');
  assert.equal(result.row.website_host_primary, 'cafe.example');
  assert.equal(result.row.phone_primary, '+10000000001');
  assert.equal(result.row.address, '1 Rue Test');
  assert.equal(result.row.category, 'Restaurant');
});

test('an unchanged canonical identity is not recorded as enrichment', () => {
  const complete = businessRow({
    address: '1 Rue Test',
    normalized_address: '1 rue test',
    phone_primary: '+10000000001',
    website_url_primary: 'https://cafe.example',
    website_host_primary: 'cafe.example',
    website_domain_primary: 'cafe.example',
    category: 'Restaurant'
  });
  const result = enrichBusinessFromObservation(complete, normalized(), sourceRow, 'obs-1');
  assert.equal(result.changed, false);
  assert.equal(result.row.observation_count, 1);
  assert.deepEqual(result.row.alternate_names, []);
  assert.equal(result.row.website_url_primary, 'https://cafe.example');
});

test('repeat enrichment is idempotent and a conflicting website is not overwritten', () => {
  const first = enrichBusinessFromObservation(businessRow(), normalized(), sourceRow, 'obs-1');
  const second = enrichBusinessFromObservation(first.row, normalized(), sourceRow, 'obs-1');
  assert.equal(second.changed, false);
  assert.equal(second.row.observation_count, 1);
  assert.equal(second.row.conflicts.length, 0);

  const occupied = enrichBusinessFromObservation(businessRow({
    website_url_primary: 'https://other.example',
    website_host_primary: 'other.example',
    website_domain_primary: 'other.example',
    phone_primary: '+10000000002',
    address: '9 Other Street',
    normalized_address: '9 other street',
    category: 'Cafe'
  }), normalized(), sourceRow, 'obs-1');
  assert.equal(occupied.row.website_url_primary, 'https://other.example');
  assert.equal(occupied.row.phone_primary, '+10000000002');
  assert.equal(occupied.row.address, '9 Other Street');
  assert.equal(occupied.row.category, 'Cafe');
  assert.equal(occupied.row.observation_count, 1);
  assert.equal(occupied.row.conflicts.filter((item) => item.type === 'website').length, 1);
  assert.equal(occupied.row.conflicts.filter((item) => item.type === 'category' && item.existing === 'Cafe' && item.incoming === 'Restaurant').length, 1);
  const again = enrichBusinessFromObservation(occupied.row, normalized(), sourceRow, 'obs-1');
  assert.equal(again.row.conflicts.filter((item) => item.type === 'website').length, 1);
  assert.equal(again.row.conflicts.filter((item) => item.type === 'category').length, 1);
  assert.equal(again.row.category, 'Cafe');
  assert.equal(again.row.observation_count, 1);
});

test('a missing canonical category is still filled', () => {
  const result = enrichBusinessFromObservation(businessRow({ category: null }), normalized({ category: 'Restaurant' }), sourceRow, 'obs-1');
  assert.equal(result.changed, true);
  assert.equal(result.row.category, 'Restaurant');
  assert.equal(result.row.conflicts.filter((item) => item.type === 'category').length, 0);
  assert.equal(result.row.observation_count, 1);
});
