'use strict';

const { createHash } = require('node:crypto');
const { normalizeCountry } = require('../../src/country');

const KEYWORD_LIMIT = 300;

function reject(reason, details = null) {
  return { ok: false, reason, details, scopes: [] };
}

function cityKey(value) {
  if (value === undefined || value === null || value === '') return { key: null, input: '' };
  if (typeof value !== 'string') return { error: 'city must be a string' };
  const input = value.trim();
  const key = input
    .normalize('NFKD')
    .replace(/\p{Diacritic}/gu, '')
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, ' ')
    .trim();
  return { key: key || null, input };
}

function countryCode(value) {
  if (typeof value !== 'string' || !value.trim()) return { error: 'country is required' };
  try {
    return { code: normalizeCountry(value), input: value.trim() };
  } catch (error) {
    return { error: error.message, input: value };
  }
}

function childIdentifier(externalId, country, city) {
  const cityPart = city || '*';
  const raw = `m09:${externalId}:${country}:${cityPart}`;
  if (raw.length <= 200) return raw;
  const digest = createHash('sha256').update(raw).digest('hex').slice(0, 32);
  return `m09:${externalId}:${country}:${digest}`.slice(0, 200);
}

function scopeFrom(country, city, searchQuery) {
  return {
    countryCode: country.code,
    countryInput: country.input,
    city: city.key ? city.input : null,
    cityKey: city.key,
    scopeKey: `${country.code}|${city.key || '*'}`,
    sourceQuery: city.key ? `${searchQuery} ${city.input}` : searchQuery
  };
}

function parseTargetAudience(audience, { externalId } = {}) {
  const id = externalId === undefined || externalId === null ? '' : String(externalId).trim();
  if (!id) return reject('missing_external_id');
  if (!audience || typeof audience !== 'object' || Array.isArray(audience)) {
    return reject('malformed_target_audience');
  }
  const searchQuery = typeof audience.searchQuery === 'string' ? audience.searchQuery.trim() : '';
  if (!searchQuery) return reject('missing_search_query');
  if (searchQuery.length > KEYWORD_LIMIT) return reject('search_query_too_long');
  const locations = audience.locations === undefined || audience.locations === null ? [] : audience.locations;
  if (!Array.isArray(locations)) return reject('malformed_locations');

  const hasObject = locations.some((item) => item && typeof item === 'object' && !Array.isArray(item));
  const hasString = locations.some((item) => typeof item === 'string');
  const hasOther = locations.some((item) => {
    if (typeof item === 'string') return false;
    return !item || typeof item !== 'object' || Array.isArray(item);
  });
  if (hasOther || (hasObject && hasString)) return reject('ambiguous_locations');

  const raw = [];
  if (hasObject) {
    for (const item of locations) {
      const country = countryCode(item.country);
      if (country.error) return reject('invalid_country', { message: country.error, value: item.country ?? null });
      const city = cityKey(item.city);
      if (city.error) return reject('invalid_city', { message: city.error });
      raw.push(scopeFrom(country, city, searchQuery));
    }
  } else {
    const country = countryCode(audience.country);
    if (country.error) return reject('invalid_country', { message: country.error, value: audience.country ?? null });
    const parentCity = cityKey(audience.city);
    if (parentCity.error) return reject('invalid_city', { message: parentCity.error });
    const cities = [];
    if (parentCity.key) cities.push(parentCity);
    for (const item of locations) {
      const city = cityKey(item);
      if (city.error) return reject('invalid_city', { message: city.error });
      if (!city.key) return reject('blank_location');
      if (!cities.some((existing) => existing.key === city.key)) cities.push(city);
    }
    if (!cities.length) raw.push(scopeFrom(country, { key: null, input: '' }, searchQuery));
    else raw.push(...cities.map((city) => scopeFrom(country, city, searchQuery)));
  }

  const byKey = new Map();
  for (const item of raw) {
    if (!byKey.has(item.scopeKey)) byKey.set(item.scopeKey, item);
  }
  const scopes = [...byKey.values()]
    .sort((a, b) => a.scopeKey.localeCompare(b.scopeKey))
    .map((item) => ({
      ...item,
      externalId: id,
      childId: childIdentifier(id, item.countryCode, item.cityKey),
      schedulingGroup: `m09:${id}`,
      keyword: searchQuery
    }));
  return { ok: true, externalId: id, searchQuery, scopes };
}

module.exports = { parseTargetAudience, childIdentifier, cityKey };
