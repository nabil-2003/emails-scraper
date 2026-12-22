'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const {
  normalizePhone,
  normalizeWebsite,
  normalizeName,
  normalizeAddress,
  compareAddresses,
  normalizeCoordinates,
  normalizeObservation
} = require('../src/normalize');
const {
  evaluatePair,
  clusterConflict,
  haversineMeters,
  DEFAULT_THRESHOLDS
} = require('../src/matching');

function profile(overrides = {}) {
  return {
    placeId: null,
    placeIdReliable: false,
    normalizedName: null,
    normalizedPhone: null,
    websiteUrl: null,
    websiteHost: null,
    websiteDomain: null,
    websiteIsSocial: false,
    normalizedAddress: null,
    latitude: null,
    longitude: null,
    coordinateReliability: 'missing',
    countryCode: 'NL',
    cityNormalized: 'amsterdam',
    ...overrides
  };
}

test('international phone normalization uses country context and rejects invalid values', () => {
  assert.equal(normalizePhone('+31 20 123 4567', 'NL').normalized, '+31201234567');
  assert.equal(normalizePhone('020 1234567', 'NL').normalized, '+31201234567');
  assert.equal(normalizePhone('+212 6 61 23 45 67', 'MA').normalized, '+212661234567');
  assert.equal(normalizePhone('06 61 23 45 67', 'MA').normalized, '+212661234567');
  assert.equal(normalizePhone('+90 212 555 01 23', 'TR').normalized, '+902125550123');
  assert.equal(normalizePhone('0212 555 01 23', 'TR').normalized, '+902125550123');
  assert.equal(normalizePhone('+1 (202) 555-0147', 'US').normalized, '+12025550147');
  assert.equal(normalizePhone('+12025550147', 'MA').normalized, '+12025550147', 'explicit + is country-independent');
  assert.equal(normalizePhone('not a phone', 'NL').valid, false);
  assert.equal(normalizePhone('', 'NL').normalized, null);
  assert.equal(normalizePhone(null, 'NL').normalized, null);
  // Arabic-Indic digits are accepted.
  assert.equal(normalizePhone('+٢١٢٦٦١٢٣٤٥٦٧', 'MA').normalized, '+212661234567');
});

test('website normalization strips tracking params, preserves meaningful paths and queries, uses PSL', () => {
  const social = normalizeWebsite('https://www.Instagram.com/Dr.Example/?igshid=abc&utm_source=qr');
  assert.equal(social.normalizedUrl, 'https://instagram.com/Dr.Example');
  assert.equal(social.isSocial, true);

  const tracking = normalizeWebsite('http://WWW.Example.com/shop//item/?utm_source=x&gclid=1&color=red&size=m#frag');
  assert.equal(tracking.normalizedUrl, 'https://example.com/shop/item?color=red&size=m');
  assert.equal(tracking.hostname, 'example.com');
  assert.equal(tracking.registeredDomain, 'example.com');

  const paths = [
    normalizeWebsite('https://example.com/branch/a').normalizedUrl,
    normalizeWebsite('https://example.com/branch/b').normalizedUrl
  ];
  assert.notEqual(paths[0], paths[1], 'different paths on the same domain remain distinct URLs');
  assert.equal(normalizeWebsite('https://example.com/branch/a?utm_medium=social').normalizedUrl, paths[0]);

  const psl = normalizeWebsite('https://shop.example.co.uk/?fbclid=xyz');
  assert.equal(psl.hostname, 'shop.example.co.uk');
  assert.equal(psl.registeredDomain, 'example.co.uk');

  const multi = normalizeWebsite('https://a.b.example.com.au/path/');
  assert.equal(multi.registeredDomain, 'example.com.au');

  assert.equal(normalizeWebsite('ftp://example.com/file'), null);
  assert.equal(normalizeWebsite('not a url'), null);
  assert.equal(normalizeWebsite(''), null);
});

test('Unicode-aware names fold Latin, Turkish and Arabic variants', () => {
  assert.equal(normalizeName('Café  Crème'), normalizeName('Cafe Creme'));
  assert.equal(normalizeName('İSTANBUL Tesisatçı'), normalizeName('istanbul tesisatci'));
  assert.equal(normalizeName('Güven Tesisatçı'), normalizeName('guven tesisatci'));
  assert.equal(normalizeName('عيادة الأسنان'), normalizeName('عيادة الاسنان'));
  assert.equal(normalizeName('شركة النور ش.م.م'), normalizeName('شركة النور'));
  assert.equal(normalizeName('Little Plant Pantry B.V.'), normalizeName('Little Plant Pantry'));
  assert.equal(normalizeName('   '), null);
});

test('address compatibility detects containment and house-number conflicts', () => {
  assert.equal(compareAddresses('1 main st', '1 main street').status, 'compatible');
  assert.equal(compareAddresses('1 main st', '2 main st').status, 'conflict');
  assert.equal(compareAddresses(null, '1 main st').status, 'unknown');
  assert.equal(normalizeAddress('  12  Avenue   des Champs  '), '12 ave des champs');
});

test('coordinate normalization marks missing, null island and out-of-bound values', () => {
  assert.equal(normalizeCoordinates(null, null).reliability, 'missing');
  assert.equal(normalizeCoordinates(0, 0).reliability, 'unreliable');
  assert.equal(normalizeCoordinates(999, 0).reliability, 'unreliable');
  const outside = normalizeCoordinates(48.85, 2.35, { north: 32, south: 31, east: -7, west: -9 });
  assert.equal(outside.reliability, 'unreliable');
  const inside = normalizeCoordinates(31.63, -8.0, { north: 32, south: 31, east: -7, west: -9 });
  assert.equal(inside.reliability, 'reliable');
});

test('same reliable Place ID is strong automatic evidence', () => {
  const result = evaluatePair(
    profile({ placeId: '0x123:0xabc', placeIdReliable: true, normalizedName: 'alpha' }),
    profile({ placeId: '0x123:0xabc', placeIdReliable: true, normalizedName: 'alpha' })
  );
  assert.equal(result.outcome, 'automatic_merge');
  assert.equal(result.reason, 'same_reliable_place_id');
  assert.equal(result.evidence.rule, 'R1_PLACE_ID');
});

test('same phone plus compatible address is strong evidence when no reliable identifiers conflict', () => {
  const result = evaluatePair(
    profile({ normalizedPhone: '+12025550147', normalizedAddress: '1 main st' }),
    profile({ normalizedPhone: '+12025550147', normalizedAddress: '1 main street' })
  );
  assert.equal(result.outcome, 'automatic_merge');
  assert.equal(result.evidence.rule, 'R2_PHONE_ADDRESS');
});

test('same website URL plus compatible address is strong evidence when no reliable identifiers conflict', () => {
  const result = evaluatePair(
    profile({
      websiteUrl: 'https://example.com', websiteHost: 'example.com', websiteDomain: 'example.com',
      normalizedAddress: '1 main st'
    }),
    profile({
      websiteUrl: 'https://example.com', websiteHost: 'example.com', websiteDomain: 'example.com',
      normalizedAddress: '1 main st'
    })
  );
  assert.equal(result.outcome, 'automatic_merge');
  assert.equal(result.evidence.rule, 'R3_WEBSITE_ADDRESS');
});

test('different reliable Place IDs never auto-merge on shared phone, website or name', () => {
  const result = evaluatePair(
    profile({
      placeId: '0x111:0xaaa', placeIdReliable: true, normalizedName: 'branch one',
      normalizedPhone: '+12025550147', normalizedAddress: '1 main st'
    }),
    profile({
      placeId: '0x222:0xbbb', placeIdReliable: true, normalizedName: 'branch one',
      normalizedPhone: '+12025550147', normalizedAddress: '1 main st'
    })
  );
  assert.equal(result.outcome, 'ambiguous');
  assert.match(result.reason, /conflicting_place_id/);
  assert.equal(result.evidence.rule, 'CONFLICT_PLACE_ID');
});

test('name alone never merges; missing fields are not equality', () => {
  const result = evaluatePair(
    profile({ normalizedName: 'same name' }),
    profile({ normalizedName: 'same name' })
  );
  assert.equal(result.outcome, 'distinct');
  assert.equal(result.reason, 'insufficient_evidence');
});

test('website domain alone never merges branches and address conflict blocks automatic merge', () => {
  const result = evaluatePair(
    profile({
      normalizedName: 'corporate branch',
      websiteUrl: 'https://corporate.example.com/branch-a', websiteHost: 'corporate.example.com',
      websiteDomain: 'example.com', normalizedAddress: '1 main st'
    }),
    profile({
      normalizedName: 'corporate branch',
      websiteUrl: 'https://corporate.example.com/branch-a', websiteHost: 'corporate.example.com',
      websiteDomain: 'example.com', normalizedAddress: '99 other st'
    })
  );
  assert.equal(result.outcome, 'ambiguous');
  assert.match(result.reason, /conflicting_address/);
});

test('shared phone alone is ambiguous, not automatic', () => {
  const result = evaluatePair(
    profile({ normalizedName: 'alpha clinic', normalizedPhone: '+12025550147' }),
    profile({ normalizedName: 'beta clinic', normalizedPhone: '+12025550147' })
  );
  assert.equal(result.outcome, 'ambiguous');
  assert.match(result.reason, /shared_phone/);
});

test('conflicting reliable phone or website blocks strong website/phone rules', () => {
  const phoneConflict = evaluatePair(
    profile({
      websiteUrl: 'https://example.com', websiteHost: 'example.com', websiteDomain: 'example.com',
      normalizedAddress: '1 main st', normalizedPhone: '+12025550147'
    }),
    profile({
      websiteUrl: 'https://example.com', websiteHost: 'example.com', websiteDomain: 'example.com',
      normalizedAddress: '1 main st', normalizedPhone: '+12025550199'
    })
  );
  assert.notEqual(phoneConflict.outcome, 'automatic_merge');
  assert.equal(phoneConflict.outcome, 'ambiguous');

  const websiteConflict = evaluatePair(
    profile({
      normalizedPhone: '+12025550147', normalizedAddress: '1 main st',
      websiteUrl: 'https://alpha.example.com', websiteHost: 'alpha.example.com', websiteDomain: 'alpha.example.com'
    }),
    profile({
      normalizedPhone: '+12025550147', normalizedAddress: '1 main st',
      websiteUrl: 'https://beta.example.org', websiteHost: 'beta.example.org', websiteDomain: 'beta.example.org'
    })
  );
  assert.notEqual(websiteConflict.outcome, 'automatic_merge');
  assert.equal(websiteConflict.outcome, 'ambiguous');
});

test('unreliable or missing coordinates do not contribute proximity evidence', () => {
  const result = evaluatePair(
    profile({
      normalizedName: 'alpha clinic', latitude: 40.7, longitude: -74, coordinateReliability: 'unreliable'
    }),
    profile({
      normalizedName: 'alpha clinic', latitude: 40.7001, longitude: -74.0001, coordinateReliability: 'unreliable'
    })
  );
  assert.equal(result.evidence.distanceMeters, null);
  assert.equal(result.outcome, 'distinct');
});

test('fuzzy merge requires phone or website plus similar name and close reliable proximity', () => {
  const result = evaluatePair(
    profile({
      normalizedName: 'little plant pantry', normalizedPhone: '+31207940800',
      latitude: 52.3653, longitude: 4.8756, coordinateReliability: 'reliable'
    }),
    profile({
      normalizedName: 'little plant pantry', normalizedPhone: '+31207940800',
      latitude: 52.3654, longitude: 4.8757, coordinateReliability: 'reliable'
    })
  );
  assert.equal(result.outcome, 'automatic_merge');
  assert.equal(result.evidence.rule, 'F1_PHONE_NAME_PROXIMITY');

  const far = evaluatePair(
    profile({
      normalizedName: 'little plant pantry', normalizedPhone: '+31207940800',
      latitude: 52.3653, longitude: 4.8756, coordinateReliability: 'reliable'
    }),
    profile({
      normalizedName: 'little plant pantry', normalizedPhone: '+31207940800',
      latitude: 52.4, longitude: 4.9, coordinateReliability: 'reliable'
    })
  );
  assert.notEqual(far.outcome, 'automatic_merge');
});

test('transitive cluster conflict detects conflicting phone, address or location across members', () => {
  const memberA = profile({
    normalizedName: 'alpha', normalizedPhone: '+12025550147', normalizedAddress: '1 main st',
    latitude: 40.7, longitude: -74, coordinateReliability: 'reliable'
  });
  const memberC = profile({
    normalizedName: 'alpha', normalizedPhone: '+12025550199', normalizedAddress: '2 main st',
    latitude: 40.72, longitude: -74, coordinateReliability: 'reliable'
  });
  const conflict = clusterConflict(memberA, memberC);
  assert.equal(conflict.conflict, true);
  assert.ok(conflict.reasons.includes('conflicting_phone'));
  assert.ok(conflict.reasons.includes('conflicting_address'));
  assert.ok(conflict.reasons.includes('conflicting_location'));
});

test('haversine distance is in meters and thresholds are documented defaults', () => {
  const distance = haversineMeters(
    { latitude: 31.63416, longitude: -7.99994 },
    { latitude: 31.63416, longitude: -7.99994 }
  );
  assert.equal(distance, 0);
  const oneKm = haversineMeters(
    { latitude: 31.63416, longitude: -7.99994 },
    { latitude: 31.64316, longitude: -7.99994 }
  );
  assert.ok(oneKm > 990 && oneKm < 1010);
  assert.equal(DEFAULT_THRESHOLDS.algorithmVersion, 'm06-v1');
  assert.ok(DEFAULT_THRESHOLDS.fuzzyPhoneNameMinSimilarity >= 0.9);
  assert.ok(DEFAULT_THRESHOLDS.ambiguousNameMinSimilarity < DEFAULT_THRESHOLDS.fuzzyPhoneNameMinSimilarity);
});

test('observation normalization preserves raw values alongside normalized values', () => {
  const normalized = normalizeObservation({
    countryCode: 'Netherlands',
    city: 'Amsterdam',
    placeId: '0x47c60978c816220d:0x1a12030b82164827',
    companyName: '  Café  Crème  ',
    phoneNumber: '+31 20 123 4567',
    website: 'http://www.Example.com/Path/?utm_source=x&lang=en',
    address: ' 1 Main Street ',
    latitude: 52.3653,
    longitude: 4.8756,
    businessCategory: 'Cafe'
  });
  assert.equal(normalized.countryCode, 'NL');
  assert.equal(normalized.city, 'Amsterdam');
  assert.equal(normalized.cityNormalized, 'amsterdam');
  assert.equal(normalized.placeIdReliable, true);
  assert.equal(normalized.companyNameRaw, 'Café Crème');
  assert.equal(normalized.companyNameNormalized, 'cafe creme');
  assert.equal(normalized.phoneRaw, '+31 20 123 4567');
  assert.equal(normalized.phoneNormalized, '+31201234567');
  assert.equal(normalized.websiteRaw, 'http://www.Example.com/Path/?utm_source=x&lang=en');
  assert.equal(normalized.websiteUrlNormalized, 'https://example.com/Path?lang=en');
  assert.equal(normalized.addressRaw, '1 Main Street');
  assert.equal(normalized.addressNormalized, '1 main st');
  assert.equal(normalized.coordinateReliability, 'reliable');
});
