'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { Pool } = require('pg');
const { Repository, runMigrations } = require('../src/repository');
const { createCityDiscovery } = require('../src/city-discovery');

test('GeoNames populated place resolves only with corroborated section geography', {
  skip: !process.env.TEST_DATABASE_URL && 'TEST_DATABASE_URL is required'
}, async () => {
  const pool = new Pool({ connectionString: process.env.TEST_DATABASE_URL });
  const suffix = randomUUID().slice(0, 8);
  const name = `Testcity${suffix}`;
  const secondName = `Twin${suffix}`;
  const principalId = 900000001 + Number.parseInt(suffix.slice(0, 5), 16);
  const base = (id, cityName, fcode, lat, lng, adminCode1, population) => ({
    geonameId: id, name: cityName, toponymName: cityName, countryCode: 'NL',
    countryName: 'Netherlands', fcl: 'P', fcode, lat: String(lat), lng: String(lng),
    adminCode1, adminCode2: '01', population: String(population)
  });
  const principal = base(principalId, name, 'PPLA', 52.1, 5.1, '01', 100000);
  const section = base(principalId + 1, name, 'PPLX', 52.11, 5.12, '01', 5000);
  const place2 = base(principalId + 2, secondName, 'PPL', 53.1, 6.1, '02', 90000);
  const place3 = base(principalId + 3, secondName, 'PPL', 52.1, 5.1, '01', 100000);
  const repository = new Repository(pool);
  let detailCalls = 0;
  try {
    await runMigrations(pool);
    await pool.query(`INSERT INTO countries (country_code, country_name)
      VALUES ('NL', 'Netherlands') ON CONFLICT DO NOTHING`);
    const geonames = {
      search: async (filters) => ({ totalResultsCount: 2,
        places: filters.name_equals === name ? [principal, section] : [place2, place3] }),
      getGeoname: async (id) => {
        detailCalls += 1;
        assert.equal(id, principalId);
        return { ...principal, bbox: { north: 52.2, south: 52, east: 5.2, west: 5 } };
      },
      children: async () => ({ totalResultsCount: 0, places: [] })
    };
    const discovery = createCityDiscovery({ repository, geonames,
      config: { geonamesUsername: 'fixture', geonamesPageSize: 10, geonamesMaxStartRow: 100 } });
    const resolved = await discovery.discover({ city: name, country: 'NL' });
    assert.equal(resolved.status, 'resolved');
    assert.equal(resolved.resolvedCity.geonameId, principalId);
    assert.equal(resolved.candidateCount, 2);
    assert.equal(detailCalls, 1);
    assert.equal((await discovery.discover({ city: name, country: 'NL' })).cache.hit, true);
    const ambiguous = await discovery.discover({ city: secondName, country: 'NL' });
    assert.equal(ambiguous.status, 'ambiguous');
    assert.equal(ambiguous.resolvedCity, null);
    assert.equal(detailCalls, 1, 'two distinct populated places must not trigger a guessed choice');
  } finally {
    await pool.query(`DELETE FROM city_search_cache WHERE city_query = ANY($1)`, [[name, secondName]]);
    await pool.query(`DELETE FROM city_discovery_jobs WHERE city_query = ANY($1)`, [[name, secondName]]);
    await pool.query(`DELETE FROM city_records WHERE geoname_id=$1`, [principalId]);
    await pool.end();
  }
});
