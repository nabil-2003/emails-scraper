'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { ExtractionService } = require('../src/service');
const { createApp } = require('../src/app');
const first = '77777777-7777-4777-8777-777777777777';
const second = '88888888-8888-4888-8888-888888888888';

test('batch normalization preserves exact scope and canonicalizes request order', () => {
  const normalize = filters => ExtractionService.prototype.normalizeFilters.call({}, filters);
  assert.deepEqual(normalize({ businessIds: [second, first, first] }).businessIds, [first, second]);
  assert.equal(normalize({ businessId: first }).businessId, first);
  assert.throws(() => normalize({ businessIds: [] }), /nonempty/);
  assert.throws(() => normalize({ businessIds: ['not-a-uuid'] }), /UUID/);
});

test('job API rejects invalid batch arrays and accepts the backward-compatible single ID', async () => {
  const received = [];
  const service = { config: {}, createJob: async request => {
    received.push(request);
    return { job: { job_id: first, status: 'queued', filters: request.filters }, created: true, websiteCount: 0 };
  } };
  const app = createApp({ repository: {}, service, logger: false });
  try {
    for (const businessIds of [[], ['bad'], [first, first]]) {
      assert.equal((await app.inject({ method: 'POST', url: '/extraction/jobs', payload: { filters: { businessIds } } })).statusCode, 400);
    }
    for (const filters of [{ businessIds: [first, second] }, { businessId: first }]) {
      assert.equal((await app.inject({ method: 'POST', url: '/extraction/jobs', payload: { filters } })).statusCode, 202);
    }
    assert.equal(received.length, 2);
    assert.deepEqual(received[0].filters.businessIds, [first, second]);
    assert.equal(received[1].filters.businessId, first);
  } finally { await app.close(); }
});
