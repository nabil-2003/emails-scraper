'use strict';

const assert = require('node:assert/strict');
const { normalizeCountry } = require('../src/country');
const { parseTargetAudience } = require('../email-copilot/src/scopes');

const SCHEDULER_QUANTUM_SECONDS = 600;
const MAPS_WORKER_SLOTS = 1;
const DEFAULT_REPORT_INTERVAL_MS = 60000;

const DEFINITIONS = Object.freeze([
  {
    key: 'nl-gardening-country',
    keyword: 'Garden Centres',
    quota: 300,
    audience: { country: 'Netherlands', city: '', locations: [] }
  },
  {
    key: 'nl-dental-country',
    keyword: 'Dental Clinics',
    quota: 500,
    audience: { country: 'Netherlands', city: '', locations: [] }
  },
  {
    key: 'nl-amsterdam-bicycles',
    keyword: 'Bicycle Repair',
    quota: 800,
    audience: { country: 'Netherlands', city: 'Amsterdam', locations: [] }
  },
  {
    key: 'ma-casablanca-plumbers',
    keyword: 'Plumbers',
    quota: 1000,
    audience: { country: 'Morocco', city: 'Casablanca', locations: [] }
  },
  {
    key: 'ma-multi-city-restaurants',
    keyword: 'Restaurants',
    quota: 300,
    audience: {
      country: '',
      city: '',
      locations: [
        { country: 'Morocco', city: 'Rabat' },
        { country: 'Morocco', city: 'Tangier' },
        { country: 'Morocco', city: 'Marrakech' }
      ]
    }
  },
  {
    key: 'ma-casablanca-accountants',
    keyword: 'Accountants',
    quota: 500,
    audience: { country: 'Morocco', city: 'Casablanca', locations: [] }
  },
  {
    key: 'fr-lyon-bakeries',
    keyword: 'Bakeries',
    quota: 800,
    audience: { country: 'France', city: 'Lyon', locations: [] }
  },
  {
    key: 'fr-multi-city-hotels',
    keyword: 'Hotels',
    quota: 1000,
    audience: {
      country: '',
      city: '',
      locations: [
        { country: 'France', city: 'Paris' },
        { country: 'France', city: 'Lyon' },
        { country: 'France', city: 'Marseille' }
      ]
    }
  },
  {
    key: 'fr-be-country-accountants',
    keyword: 'Tax Advisors',
    quota: 300,
    audience: {
      country: '',
      city: '',
      locations: [
        { country: 'France', city: '' },
        { country: 'Belgium', city: '' }
      ]
    }
  },
  {
    key: 'tr-country-hotels',
    keyword: 'Boutique Hotels',
    quota: 500,
    audience: { country: 'Turkey', city: '', locations: [] }
  },
  {
    key: 'es-country-veterinarians',
    keyword: 'Veterinary Clinics',
    quota: 800,
    audience: { country: 'Spain', city: '', locations: [] }
  },
  {
    key: 'pt-multi-city-cafes',
    keyword: 'Coffee Shops',
    quota: 1000,
    audience: {
      country: '',
      city: '',
      locations: [
        { country: 'Portugal', city: 'Lisbon' },
        { country: 'Portugal', city: 'Porto' },
        { country: 'Portugal', city: 'Faro' }
      ]
    }
  },
  {
    key: 'de-country-carpenters',
    keyword: 'Carpenters',
    quota: 300,
    audience: { country: 'Germany', city: '', locations: [] }
  },
  {
    key: 'de-berlin-marketing',
    keyword: 'Marketing Agencies',
    quota: 500,
    audience: { country: 'Germany', city: 'Berlin', locations: [] }
  },
  {
    key: 'it-milan-veterinarians',
    keyword: 'Veterinary Clinics',
    quota: 800,
    audience: { country: 'Italy', city: 'Milan', locations: [] }
  },
  {
    key: 'gb-multi-city-cafes',
    keyword: 'Independent Cafes',
    quota: 1000,
    audience: {
      country: '',
      city: '',
      locations: [
        { country: 'United Kingdom', city: 'London' },
        { country: 'United Kingdom', city: 'Manchester' },
        { country: 'United Kingdom', city: 'Birmingham' }
      ]
    }
  },
  {
    key: 'us-country-dentists',
    keyword: 'Dentists',
    quota: 300,
    audience: { country: 'United States', city: '', locations: [] }
  },
  {
    key: 'ca-toronto-physiotherapists',
    keyword: 'Physiotherapists',
    quota: 500,
    audience: { country: 'Canada', city: 'Toronto', locations: [] }
  },
  {
    key: 'au-multi-city-lawyers',
    keyword: 'Law Firms',
    quota: 800,
    audience: {
      country: '',
      city: '',
      locations: [
        { country: 'Australia', city: 'Sydney' },
        { country: 'Australia', city: 'Melbourne' },
        { country: 'Australia', city: 'Perth' }
      ]
    }
  },
  {
    key: 'jp-tokyo-bookshops',
    keyword: 'Bookshops',
    quota: 1000,
    audience: { country: 'Japan', city: 'Tokyo', locations: [] }
  }
]);

function cityKey(value) {
  return String(value || '')
    .normalize('NFKD')
    .replace(/\p{Diacritic}/gu, '')
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, ' ')
    .trim();
}

function scopesFor(definition) {
  const { audience } = definition;
  if (audience.locations.length) {
    return audience.locations.map(({ country, city }) => ({
      countryCode: normalizeCountry(country),
      cityKey: cityKey(city)
    }));
  }
  return [{
    countryCode: normalizeCountry(audience.country),
    cityKey: cityKey(audience.city)
  }];
}

function typeOf(definition) {
  const scopes = scopesFor(definition);
  const countries = new Set(scopes.map((scope) => scope.countryCode));
  if (countries.size > 1) return 'multiple-countries';
  if (scopes.length > 1) return 'multi-city';
  return scopes[0].cityKey ? 'single-city' : 'full-country';
}

function validateDefinitions() {
  assert.equal(DEFINITIONS.length, 20, 'E2E3 must configure exactly 20 parents');
  assert.equal(new Set(DEFINITIONS.map((item) => item.key)).size, 20,
    'E2E3 parent keys must be unique');

  const quotaCounts = new Map([[300, 0], [500, 0], [800, 0], [1000, 0]]);
  const workloadTypes = new Map();
  const geographyKeywords = new Map();

  for (const definition of DEFINITIONS) {
    assert.ok(quotaCounts.has(definition.quota),
      `Unsupported quota ${definition.quota} for ${definition.key}`);
    quotaCounts.set(definition.quota, quotaCounts.get(definition.quota) + 1);
    assert.ok(definition.keyword.trim(), `Missing niche for ${definition.key}`);
    const parsed = parseTargetAudience({
      searchQuery: definition.keyword,
      ...definition.audience
    }, { externalId: definition.key });
    assert.equal(parsed.ok, true, `M09 rejected ${definition.key}: ${parsed.reason}`);
    assert.deepEqual(
      parsed.scopes.map((scope) => scope.scopeKey).sort(),
      scopesFor(definition).map((scope) =>
        `${scope.countryCode}|${scope.cityKey || '*'}`
      ).sort(),
      `M09 parsed unexpected scopes for ${definition.key}`
    );
    const type = typeOf(definition);
    workloadTypes.set(type, (workloadTypes.get(type) || 0) + 1);
    for (const scope of scopesFor(definition)) {
      const key = `${scope.countryCode}|${scope.cityKey || '*'}`;
      const keywords = geographyKeywords.get(key) || new Set();
      keywords.add(definition.keyword);
      geographyKeywords.set(key, keywords);
    }
  }

  for (const quota of quotaCounts.keys()) {
    assert.equal(quotaCounts.get(quota), 5,
      `Expected five parents with a ${quota}-lead quota`);
  }
  for (const type of ['full-country', 'single-city', 'multi-city', 'multiple-countries']) {
    assert.ok(workloadTypes.get(type) > 0, `Missing ${type} workload`);
  }
  assert.ok([...geographyKeywords.values()].some((keywords) => keywords.size > 1),
    'At least one exact geographic scope must be reused with different niches');

  return {
    parentCount: DEFINITIONS.length,
    scopeCount: DEFINITIONS.reduce((total, item) => total + scopesFor(item).length, 0),
    quotaCapacity: DEFINITIONS.reduce((total, item) => total + item.quota, 0),
    workloadTypes: Object.fromEntries(workloadTypes),
    quotaCounts: Object.fromEntries(quotaCounts)
  };
}

function buildWorkload(runId) {
  if (typeof runId !== 'string' || !/^[A-Za-z0-9_.-]{1,80}$/.test(runId)) {
    throw new TypeError('E2E3 run ID must be 1-80 safe filename characters');
  }
  const validation = validateDefinitions();
  const copilots = DEFINITIONS.map((definition) => {
    const id = `${runId}-${definition.key}`;
    return {
      id,
      status: 'active',
      targetAudience: {
        searchQuery: definition.keyword,
        ...definition.audience
      },
      subscription: {
        id: `subscription-${id}`,
        planId: 'e2e3-overnight',
        limits: { emailsPerMonth: definition.quota },
        usage: { emailsRemaining: definition.quota }
      }
    };
  });
  const quotas = Object.fromEntries(DEFINITIONS.map((definition, index) => [
    copilots[index].id, definition.quota
  ]));
  const expectedScopes = Object.fromEntries(DEFINITIONS.map((definition, index) => [
    copilots[index].id,
    scopesFor(definition).map((scope) =>
      `${scope.countryCode}|${scope.cityKey || '*'}`
    ).sort()
  ]));
  const countries = [...new Set(DEFINITIONS.flatMap(scopesFor)
    .map((scope) => scope.countryCode))].sort();

  return { copilots, quotas, expectedScopes, countries, validation };
}

if (require.main === module) {
  assert.deepEqual(process.argv.slice(2), ['--validate'],
    'Usage: node scripts/e2e3-workload.js --validate');
  const workload = buildWorkload('e2e3-config-check');
  const parents = DEFINITIONS.map((definition) => ({
    key: definition.key,
    niche: definition.keyword,
    quota: definition.quota,
    type: typeOf(definition),
    scopes: scopesFor(definition).map((scope) =>
      `${scope.countryCode}|${scope.cityKey || '*'}`
    )
  }));
  console.log(JSON.stringify({
    mode: 'configuration-only',
    servicesStarted: false,
    databaseModified: false,
    scheduler: {
      quantumSeconds: SCHEDULER_QUANTUM_SECONDS,
      mapsWorkerSlots: MAPS_WORKER_SLOTS
    },
    reportIntervalMs: DEFAULT_REPORT_INTERVAL_MS,
    ...workload.validation,
    countries: workload.countries,
    parents
  }, null, 2));
}

module.exports = {
  buildWorkload,
  validateDefinitions,
  SCHEDULER_QUANTUM_SECONDS,
  MAPS_WORKER_SLOTS,
  DEFAULT_REPORT_INTERVAL_MS
};
