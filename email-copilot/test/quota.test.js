'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { createMockEmailCopilot } = require('../src/mock-backend');
const { acknowledgement } = require('../src/leads');

function makeLeads(prefix, count, start = 0) {
  return Array.from({ length: count }, (_, i) => ({
    email: `${prefix}-${start + i}@example.test`,
    companyName: `${prefix} Co ${start + i}`
  }));
}

async function submit(mock, id, leads) {
  const res = await mock.fetchImpl(`http://mock.local/copilots/${id}/leads`, {
    method: 'POST',
    headers: { authorization: 'Bearer test-key', 'content-type': 'application/json' },
    body: JSON.stringify({ leads })
  });
  return { status: res.status, body: JSON.parse(await res.text()) };
}

test('mock backend enforces exact quota of 800 and handles partial batch', async () => {
  const mock = createMockEmailCopilot({ apiKey: 'test-key', defaultQuota: 800 });
  const r1 = await submit(mock, '101', makeLeads('nl', 780, 0));
  assert.equal(r1.status, 200);
  assert.deepEqual(r1.body, {
    imported: 780, duplicates: 0, quotaRejected: 0, quotaExhausted: false, quotaLimit: 800, quotaRemaining: 20
  });

  const r2 = await submit(mock, '101', makeLeads('nl', 100, 780));
  assert.equal(r2.status, 200);
  assert.deepEqual(r2.body, {
    imported: 20, duplicates: 0, quotaRejected: 80, quotaExhausted: true, quotaLimit: 800, quotaRemaining: 0
  });

  const ack = acknowledgement(100, r2.body);
  assert.equal(ack.accounted, true);
  assert.equal(ack.reason, 'quota_exhausted');
  assert.equal(ack.imported, 20);
  assert.equal(ack.duplicates, 0);
  assert.equal(ack.quotaRejected, 80);
  assert.equal(ack.quotaExhausted, true);
});

test('duplicates do not consume quota and retries after exhaustion stay accurate', async () => {
  const mock = createMockEmailCopilot({ apiKey: 'test-key', defaultQuota: 5 });
  const batch = makeLeads('be', 4, 0);
  const r1 = await submit(mock, '104', batch);
  assert.equal(r1.body.imported, 4);
  assert.equal(r1.body.quotaRemaining, 1);

  const r2 = await submit(mock, '104', [...batch, ...makeLeads('be', 2, 4)]);
  assert.equal(r2.body.duplicates, 4);
  assert.equal(r2.body.imported, 1);
  assert.equal(r2.body.quotaRejected, 1);
  assert.equal(r2.body.quotaExhausted, true);

  const r3 = await submit(mock, '104', makeLeads('be', 3, 10));
  assert.equal(r3.body.imported, 0);
  assert.equal(r3.body.quotaRejected, 3);
  assert.equal(mock.getQuotaState('104').imported, 5);
});

test('concurrent submissions never exceed remaining quota and parents are isolated', async () => {
  const mock = createMockEmailCopilot({
    apiKey: 'test-key',
    quotas: { '101': 10, '102': 3 }
  });
  const results = await Promise.all([
    submit(mock, '101', makeLeads('p101a', 6, 0)),
    submit(mock, '101', makeLeads('p101b', 6, 0)),
    submit(mock, '102', makeLeads('p102', 5, 0))
  ]);
  assert.equal(results[0].body.imported + results[1].body.imported, 10);
  assert.equal(results[0].body.quotaRejected + results[1].body.quotaRejected, 2);
  assert.equal(results[2].body.imported, 3);
  assert.equal(results[2].body.quotaRejected, 2);
  assert.equal(mock.getQuotaState('101').exhausted, true);
  assert.equal(mock.getQuotaState('102').exhausted, true);
});

test('unconfigured quota preserves exact legacy response contract', async () => {
  const mock = createMockEmailCopilot({ apiKey: 'test-key' });
  const r1 = await submit(mock, '999', makeLeads('legacy', 5, 0));
  assert.deepEqual(r1.body, { imported: 5, duplicates: 0 });
  const ack = acknowledgement(5, r1.body);
  assert.deepEqual(ack, { accounted: true, reason: 'acknowledged', imported: 5, duplicates: 0 });
});

test('quota can be increased dynamically via setQuota', async () => {
  const mock = createMockEmailCopilot({ apiKey: 'test-key', defaultQuota: 2 });
  await submit(mock, '103', makeLeads('ma', 3, 0));
  assert.equal(mock.getQuotaState('103').exhausted, true);

  mock.setQuota('103', 5);
  assert.equal(mock.getQuotaState('103').exhausted, false);
  assert.equal(mock.getQuotaState('103').remaining, 3);

  const r2 = await submit(mock, '103', makeLeads('ma', 3, 10));
  assert.equal(r2.body.imported, 3);
  assert.equal(r2.body.quotaRejected, 0);
  assert.equal(r2.body.quotaExhausted, true);
});
