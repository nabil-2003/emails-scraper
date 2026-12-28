'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { parseTargetAudience } = require('../src/scopes');

test('country-wide search creates one country scope', () => {
  const parsed = parseTargetAudience({
    searchQuery: 'Gardening',
    country: 'Netherlands',
    city: '',
    locations: []
  }, { externalId: 42 });
  assert.equal(parsed.ok, true);
  assert.equal(parsed.scopes.length, 1);
  assert.equal(parsed.scopes[0].countryCode, 'NL');
  assert.equal(parsed.scopes[0].city, null);
  assert.equal(parsed.scopes[0].childId, 'm09:42:NL:*');
  assert.equal(parsed.scopes[0].schedulingGroup, 'm09:42');
});

test('city and locations do not create duplicate scopes', () => {
  const parsed = parseTargetAudience({
    searchQuery: 'Gardening',
    country: 'NL',
    city: 'Amsterdam',
    locations: ['Amsterdam']
  }, { externalId: '42' });
  assert.equal(parsed.ok, true);
  assert.equal(parsed.scopes.length, 1);
  assert.equal(parsed.scopes[0].countryCode, 'NL');
  assert.equal(parsed.scopes[0].city, 'Amsterdam');
  assert.equal(parsed.scopes[0].sourceQuery, 'Gardening Amsterdam');
});

test('object locations create one child per unique normalized scope', () => {
  const parsed = parseTargetAudience({
    searchQuery: 'Gardening',
    locations: [
      { country: 'France', city: 'Paris' },
      { country: 'Morocco', city: '' },
      { country: 'Netherlands', city: 'Amsterdam' },
      { country: 'NL', city: 'Amsterdam' }
    ]
  }, { externalId: 9 });
  assert.equal(parsed.ok, true);
  assert.deepEqual(parsed.scopes.map((scope) => scope.scopeKey), ['FR|paris', 'MA|*', 'NL|amsterdam']);
  assert.equal(parsed.scopes.find((scope) => scope.countryCode === 'MA').city, null);
});

test('legacy string locations use the parent country', () => {
  const parsed = parseTargetAudience({
    searchQuery: 'Gardening',
    country: 'France',
    city: '',
    locations: ['Paris', 'Lyon']
  }, { externalId: 3 });
  assert.equal(parsed.ok, true);
  assert.deepEqual(parsed.scopes.map((scope) => scope.childId), ['m09:3:FR:lyon', 'm09:3:FR:paris']);
});

test('child identifiers are stable when locations are reordered', () => {
  const first = parseTargetAudience({
    searchQuery: 'Gardening',
    locations: [
      { country: 'MA', city: '' },
      { country: 'France', city: 'Paris' }
    ]
  }, { externalId: 5 });
  const second = parseTargetAudience({
    searchQuery: 'Gardening',
    locations: [
      { country: 'France', city: 'Paris' },
      { country: 'Morocco', city: '' }
    ]
  }, { externalId: 5 });
  assert.deepEqual(first.scopes.map((scope) => scope.childId), second.scopes.map((scope) => scope.childId));
});

test('malformed and ambiguous scopes are rejected', () => {
  assert.equal(parseTargetAudience({
    searchQuery: 'Gardening',
    country: 'NL',
    locations: ['Amsterdam', { country: 'FR', city: 'Paris' }]
  }, { externalId: 1 }).reason, 'ambiguous_locations');
  assert.equal(parseTargetAudience({
    searchQuery: 'Gardening',
    locations: [{ city: 'Paris' }]
  }, { externalId: 1 }).reason, 'invalid_country');
  assert.equal(parseTargetAudience({
    searchQuery: 'Gardening',
    country: 'Not A Real Country',
    locations: []
  }, { externalId: 1 }).reason, 'invalid_country');
  assert.equal(parseTargetAudience({
    searchQuery: '',
    country: 'NL',
    locations: []
  }, { externalId: 1 }).reason, 'missing_search_query');
  assert.equal(parseTargetAudience({
    searchQuery: 'Gardening',
    locations: ['Amsterdam']
  }, { externalId: 1 }).reason, 'invalid_country');
});
