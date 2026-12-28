'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { MapsWorkerRepository } = require('../src/repository');
const { createWorkerService, queueDetailObservation } = require('../src/service');
const {
  detailIdentity,
  extractDetailFromHtml,
  verifyDetailIdentity,
  classifyDetailInspection,
  classifyTransportFailure,
  mergeMissingFields
} = require('../src/detail-extract');
const { selectClaimCandidates } = require('../src/detail-worker');

const PLACE = '0xabc:0xdef';
const URL = 'https://www.google.com/maps/place/Cafe/@31.6,-8.0,17z/data=!1s0xabc:0xdef';

function detailHtml({ heading = 'Cafe Atlas', website = 'https://cafe.example/', phone = 'tel:+212600000000', address = 'Address: 1 Rue Test', category = 'Category: Restaurant', loading = false } = {}) {
  return `<html><body>
    ${loading ? '<div role="progressbar" aria-label="Loading"></div>' : ''}
    <h1>${heading}</h1>
    ${website ? `<a data-item-id="authority" href="${website}">Site</a>` : ''}
    <button data-item-id="phone:tel:+212600000000" aria-label="${phone}">${phone}</button>
    <button data-item-id="address" aria-label="${address}">${address}</button>
    <button data-item-id="category" aria-label="${category}">${category}</button>
  </body></html>`;
}

test('detail extraction reads confirmed selectors and keeps a missing website distinct from a loading page', () => {
  const found = extractDetailFromHtml(detailHtml(), URL);
  assert.equal(found.website, 'https://cafe.example/');
  assert.equal(found.phoneNumber, '+212600000000');
  assert.equal(found.address, '1 Rue Test');
  assert.equal(found.businessCategory, 'Restaurant');
  assert.equal(found.heading, 'Cafe Atlas');
  const absent = extractDetailFromHtml(detailHtml({ website: null }), URL);
  const identity = verifyDetailIdentity({ companyName: 'Cafe Atlas', placeId: PLACE }, absent);
  assert.equal(classifyDetailInspection(absent, identity).status, 'website_absent');
  const loading = extractDetailFromHtml('<html><body><div role="progressbar"></div></body></html>', URL);
  assert.equal(classifyDetailInspection(loading, verifyDetailIdentity({ companyName: 'Cafe Atlas', placeId: PLACE }, loading)).status, 'retry_pending');
  assert.equal(classifyTransportFailure('timeout').status, 'retry_pending');
  assert.equal(classifyTransportFailure('timeout').websiteAbsent, false);
  assert.equal(classifyTransportFailure('blocked').status, 'blocked');
});

test('identity verification rejects a different place and accepts the stored profile', () => {
  const expected = { companyName: 'Cafe Atlas', placeId: PLACE };
  assert.equal(verifyDetailIdentity(expected, { heading: 'Cafe Atlas', placeId: PLACE }).ok, true);
  assert.equal(verifyDetailIdentity(expected, { heading: 'Other Cafe', placeId: '0x111:0x222' }).reason, 'identity_mismatch');
  assert.equal(verifyDetailIdentity({ companyName: 'Cafe Atlas', placeId: null }, { heading: 'Unrelated', placeId: null }).ok, false);
});

test('duplicate enrichment uses the reliable place id and does not replace stored values with empties', () => {
  const first = detailIdentity({ companyName: 'Cafe Atlas', placeId: PLACE, googleMapsUrl: URL });
  const second = detailIdentity({ companyName: 'Cafe Atlas branch', placeId: PLACE, googleMapsUrl: 'https://maps.google.com/other' });
  assert.equal(first.identityKey, second.identityKey);
  const fallbackA = detailIdentity({ companyName: 'Cafe Atlas', placeId: null, googleMapsUrl: URL });
  const fallbackB = detailIdentity({ companyName: 'Other', placeId: null, googleMapsUrl: URL });
  assert.notEqual(fallbackA.identityKey, fallbackB.identityKey);
  assert.deepEqual(mergeMissingFields(
    { website: 'https://kept.example/', phoneNumber: null, address: 'Old', businessCategory: null },
    { website: '', phoneNumber: '+212611111111', address: null, businessCategory: 'Restaurant' }
  ), {
    website: 'https://kept.example/',
    phoneNumber: '+212611111111',
    address: 'Old',
    businessCategory: 'Restaurant'
  });
});

test('claims are atomic, bounded, and recoverable without deleting the queue', async () => {
  const now = Date.parse('2026-01-01T00:00:00Z');
  const tasks = [
    { task_id: 'a', status: 'pending', next_attempt_at: '2026-01-01T00:00:00Z' },
    { task_id: 'b', status: 'retry_pending', next_attempt_at: '2025-12-31T00:00:00Z' },
    { task_id: 'c', status: 'pending', next_attempt_at: '2026-01-02T00:00:00Z' },
    { task_id: 'd', status: 'running', next_attempt_at: '2026-01-01T00:00:00Z' }
  ];
  const first = selectClaimCandidates(tasks, now, 1).map((task) => task.task_id);
  const second = selectClaimCandidates(tasks.filter((task) => task.task_id !== first[0]), now, 1).map((task) => task.task_id);
  assert.deepEqual(first, ['b']);
  assert.deepEqual(second, ['a']);
  assert.equal(second.includes('c'), false);
  const sql = [];
  const repository = new MapsWorkerRepository({
    query: async (text) => { sql.push(text); return { rows: [], rowCount: 1 }; }
  });
  await repository.claimDetailTasks('worker-1', 2, 120);
  await repository.recoverDetailLeases({ workerId: 'worker-1', force: true });
  assert.match(sql[0], /FOR UPDATE SKIP LOCKED/);
  assert.match(sql[1], /status = 'running'/);
  assert.doesNotMatch(sql.join('\n'), /DELETE/i);
});

test('discovery persists and enqueues without waiting for detail navigation', async () => {
  let enqueueReturned = false;
  const repository = {
    storeBusiness: async () => ({ inserted: true, businessId: 'biz-1' }),
    observeBusinessForDetail: () => new Promise((resolve) => {
      setTimeout(() => { enqueueReturned = true; resolve({ enqueued: true }); }, 50);
    })
  };
  const started = Date.now();
  queueDetailObservation({
    repository,
    logger: null,
    config: { detailEnabled: true, detailMaxAttempts: 3 },
    job: { jobId: 'job-1', planId: 'plan-1' },
    executionId: 'exec-1',
    business: { companyName: 'Cafe', googleMapsUrl: URL, placeId: PLACE, website: null },
    stored: { businessId: 'biz-1', inserted: true }
  });
  assert.ok(Date.now() - started < 40);
  assert.equal(enqueueReturned, false);
});

test('historical enqueue requires an explicit scope and is not started by initialization', async () => {
  const calls = [];
  const repository = {
    getWorkerState: async () => ({ status: 'paused', workerId: 'worker-1', planId: 'plan-1' }),
    saveWorkerState: async (state) => state,
    listBusinessesMissingWebsite: async (filters) => { calls.push(filters); return []; },
    getDetailMetrics: async () => ({})
  };
  const service = createWorkerService({
    repository,
    planner: {},
    browserManager: { interruptActivePages: async () => {}, close: async () => {} },
    config: { detailEnabled: true, workerId: 'worker-1' },
    logger: null,
    detailWorker: { start: async () => { throw new Error('should not start while paused'); }, snapshot: () => ({}) }
  });
  await service.initialize();
  assert.equal(calls.length, 0);
  await assert.rejects(() => service.enqueueHistoricalDetails({}), /DETAIL_SCOPE_REQUIRED|requires planId/);
  await service.enqueueHistoricalDetails({ planId: '4c4a48f4-4d0b-47b6-9a70-3c7f7f870123' });
  assert.equal(calls[0].planId, '4c4a48f4-4d0b-47b6-9a70-3c7f7f870123');
});
