'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { dedupeKey, deliveryPayload, chunk, acknowledgement } = require('../src/leads');
const { redact } = require('../src/client');
const { loadConfig, publicConfig } = require('../src/config');

test('delivery payload keeps required fields and omits unknown optional fields', () => {
  const payload = deliveryPayload({
    companyName: 'Example Accounting',
    email: 'info@example-accounting.nl',
    websiteUrl: 'https://example-accounting.nl',
    phone: '',
    address: null
  }, 'accountants Amsterdam');
  assert.deepEqual(payload, {
    companyName: 'Example Accounting',
    email: 'info@example-accounting.nl',
    website: 'https://example-accounting.nl',
    sourceQuery: 'accountants Amsterdam'
  });
  assert.equal(deliveryPayload({ email: 'a@b.nl' }, 'q'), null);
});

test('dedupe preserves distinct businesses and collapses the same business across scopes', () => {
  const same = dedupeKey({ email: 'Info@Example.nl', companyName: 'A', businessId: 'b1' });
  assert.equal(same, dedupeKey({ email: 'info@example.nl', companyName: 'Other', businessId: 'b1' }));
  assert.notEqual(same, dedupeKey({ email: 'info@example.nl', companyName: 'A', businessId: 'b2' }));
});

test('batches are capped at 100 and acknowledgements must account for every lead', () => {
  assert.equal(chunk(Array.from({ length: 101 }, (_, index) => index), 100).length, 2);
  assert.equal(chunk([1], 100)[0].length, 1);
  assert.equal(acknowledgement(2, { imported: 1, duplicates: 1 }).accounted, true);
  assert.equal(acknowledgement(2, { imported: 1, duplicates: 0 }).reason, 'partial_response');
  assert.equal(acknowledgement(2, { message: 'accepted some' }).reason, 'ambiguous_response');
});

test('credentials are required only when enabled and are not copied into public config', () => {
  assert.equal(loadConfig({}).enabled, false);
  assert.throws(() => loadConfig({ EMAIL_COPILOT_ENABLED: 'true' }), /SCRAPER_API_KEY/);
  const config = loadConfig({ EMAIL_COPILOT_ENABLED: 'false', SCRAPER_API_KEY: 'super-secret-key' });
  assert.equal(JSON.stringify(publicConfig(config)).includes('super-secret-key'), false);
  assert.equal(redact('failed super-secret-key', 'super-secret-key'), 'failed [redacted]');
});
