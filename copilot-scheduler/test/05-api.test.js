'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { createTestService, createFixedClock } = require('./helpers');
const { createApp } = require('../src/app');

async function setup(options = {}) {
  const context = createTestService({ messaging: null, ...options });
  const app = createApp({ service: context.service, logger: false });
  await app.ready();
  return { ...context, app };
}

test('REST registration, idempotency, listing pagination, detail, sub-resources, lifecycle actions, and deletion', async (t) => {
  const { app, service } = await setup();
  t.after(async () => { await app.close(); });

  const payload = {
    name: 'Casablanca Dentists',
    country: 'ma',
    city: 'Casablanca',
    keyword: 'dentist',
    idempotencyKey: 'api-scope-1'
  };
  const created = await app.inject({ method: 'POST', url: '/copilots', payload });
  assert.equal(created.statusCode, 201);
  const copilot = created.json();
  assert.equal(copilot.created, true);
  assert.equal(copilot.country, 'MA');
  assert.equal(copilot.status, 'queued');

  const duplicate = await app.inject({ method: 'POST', url: '/copilots', payload });
  assert.equal(duplicate.statusCode, 200);
  assert.equal(duplicate.json().created, false);
  assert.equal(duplicate.json().copilotId, copilot.copilotId);

  const second = await app.inject({
    method: 'POST',
    url: '/copilots',
    payload: { country: 'MA', city: 'Rabat', keyword: 'orthodontist' }
  });
  assert.equal(second.statusCode, 201);
  assert.notEqual(second.json().copilotId, copilot.copilotId);

  const page1 = await app.inject({ method: 'GET', url: '/copilots?limit=1&offset=0' });
  assert.equal(page1.statusCode, 200);
  assert.equal(page1.json().total, 2);
  assert.equal(page1.json().limit, 1);
  assert.equal(page1.json().offset, 0);
  assert.equal(page1.json().items.length, 1);
  assert.equal(page1.json().nextOffset, 1);
  const page2 = await app.inject({ method: 'GET', url: '/copilots?limit=1&offset=1' });
  assert.equal(page2.statusCode, 200);
  assert.equal(page2.json().items.length, 1);
  assert.equal(page2.json().nextOffset, null);
  const filtered = await app.inject({ method: 'GET', url: '/copilots?status=queued&country=MA' });
  assert.equal(filtered.statusCode, 200);
  assert.equal(filtered.json().total, 2);

  const detail = await app.inject({ method: 'GET', url: `/copilots/${copilot.copilotId}` });
  assert.equal(detail.statusCode, 200);
  const detailBody = detail.json();
  assert.equal(detailBody.copilotId, copilot.copilotId);
  assert.equal(detailBody.stages.length, 5);
  assert.equal(detailBody.completion.allStagesDone, false);
  assert.equal(detailBody.queuePosition, 1);
  assert.deepEqual(detailBody.counts, { businesses: 0, leadMembers: 0 });

  const progress = await app.inject({ method: 'GET', url: `/copilots/${copilot.copilotId}/progress` });
  assert.equal(progress.statusCode, 200);
  assert.equal(progress.json().status, 'queued');
  assert.equal(progress.json().stages.length, 5);
  assert.equal(progress.json().completion.safe, false);

  const metrics = await app.inject({ method: 'GET', url: `/copilots/${copilot.copilotId}/metrics` });
  assert.equal(metrics.statusCode, 200);
  assert.equal(metrics.json().members.businesses, 0);
  assert.equal(metrics.json().members.leads, 0);
  assert.equal(metrics.json().completion.safe, false);
  assert.equal(metrics.json().transitions >= 1, true);

  const stages = await app.inject({ method: 'GET', url: `/copilots/${copilot.copilotId}/stages` });
  assert.equal(stages.statusCode, 200);
  assert.equal(stages.json().stages.length, 5);

  for (const resource of ['events', 'anomalies', 'transitions', 'leads', 'businesses']) {
    const response = await app.inject({
      method: 'GET',
      url: `/copilots/${copilot.copilotId}/${resource}?limit=10&offset=0`
    });
    assert.equal(response.statusCode, 200, resource);
    const body = response.json();
    assert.equal(body.copilotId, copilot.copilotId);
    assert.equal(body.limit, 10);
    assert.equal(body.offset, 0);
    assert.ok(Array.isArray(body.items));
    assert.equal(typeof body.total, 'number');
    assert.ok(body.nextOffset === null || typeof body.nextOffset === 'number');
  }
  const events = await app.inject({ method: 'GET', url: `/copilots/${copilot.copilotId}/events` });
  assert.ok(events.json().items.some((event) => event.eventType === 'copilot.registered'));

  const patched = await app.inject({
    method: 'PATCH',
    url: `/copilots/${copilot.copilotId}`,
    payload: { name: 'Updated Name', keyword: 'implant dentist' }
  });
  assert.equal(patched.statusCode, 200);
  assert.equal(patched.json().name, 'Updated Name');
  assert.equal(patched.json().keyword, 'implant dentist');

  const paused = await app.inject({ method: 'POST', url: `/copilots/${copilot.copilotId}/pause` });
  assert.equal(paused.statusCode, 200);
  assert.equal(paused.json().accepted, true);
  assert.equal(paused.json().status, 'paused');
  const resumed = await app.inject({ method: 'POST', url: `/copilots/${copilot.copilotId}/resume` });
  assert.equal(resumed.statusCode, 200);
  assert.equal(resumed.json().status, 'queued');
  const cancelled = await app.inject({ method: 'POST', url: `/copilots/${copilot.copilotId}/cancel` });
  assert.equal(cancelled.statusCode, 200);
  assert.equal(cancelled.json().status, 'cancelled');
  const deleted = await app.inject({ method: 'DELETE', url: `/copilots/${copilot.copilotId}` });
  assert.equal(deleted.statusCode, 200);
  assert.equal(deleted.json().deleted, true);
  const missing = await app.inject({ method: 'GET', url: `/copilots/${copilot.copilotId}` });
  assert.equal(missing.statusCode, 404);
  assert.equal(missing.json().error, 'COPILOT_NOT_FOUND');
});

test('REST validation, conflict mapping, unknown routes, and completion endpoint', async (t) => {
  const { app, service, clock } = await setup();
  t.after(async () => { await app.close(); });

  const missingKeyword = await app.inject({
    method: 'POST', url: '/copilots', payload: { country: 'MA' }
  });
  assert.equal(missingKeyword.statusCode, 400);
  assert.equal(missingKeyword.json().error, 'VALIDATION_ERROR');

  const badCountry = await app.inject({
    method: 'POST', url: '/copilots', payload: { country: 'ZZZ', keyword: 'dentist' }
  });
  assert.equal(badCountry.statusCode, 400);
  assert.equal(badCountry.json().error, 'VALIDATION_ERROR');

  const extraField = await app.inject({
    method: 'POST',
    url: '/copilots',
    payload: { country: 'MA', keyword: 'dentist', unsupported: true }
  });
  assert.equal(extraField.statusCode, 400);
  assert.equal(extraField.json().error, 'VALIDATION_ERROR');
  const afterInvalid = await app.inject({ method: 'GET', url: '/copilots' });
  assert.equal(afterInvalid.statusCode, 200);
  assert.equal(afterInvalid.json().total, 0);

  const created = await app.inject({
    method: 'POST',
    url: '/copilots',
    payload: { country: 'MA', city: 'Casablanca', keyword: 'dentist' }
  });
  assert.equal(created.statusCode, 201);
  const copilotId = created.json().copilotId;

  const unknownPatch = await app.inject({
    method: 'PATCH', url: `/copilots/${copilotId}`, payload: { unknown: 1 }
  });
  assert.equal(unknownPatch.statusCode, 400);
  const emptyPatch = await app.inject({
    method: 'PATCH', url: `/copilots/${copilotId}`, payload: {}
  });
  assert.equal(emptyPatch.statusCode, 400);

  await service.tick({ now: clock.now(), reason: 'test' });
  const activeConflict = await app.inject({
    method: 'PATCH', url: `/copilots/${copilotId}`, payload: { keyword: 'changed' }
  });
  assert.equal(activeConflict.statusCode, 409);
  assert.equal(activeConflict.json().error, 'COPILOT_ACTIVE');

  const deleteActive = await app.inject({ method: 'DELETE', url: `/copilots/${copilotId}` });
  assert.equal(deleteActive.statusCode, 409);
  assert.equal(deleteActive.json().error, 'COPILOT_NOT_TERMINAL');

  const complete = await app.inject({ method: 'POST', url: `/copilots/${copilotId}/complete` });
  assert.equal(complete.statusCode, 200);
  assert.equal(complete.json().accepted, true);
  assert.equal(complete.json().status, 'draining');
  assert.equal(complete.json().externalCompletionRequested, true);

  const invalidLimit = await app.inject({ method: 'GET', url: '/copilots?limit=0' });
  assert.equal(invalidLimit.statusCode, 400);
  const tooLargeLimit = await app.inject({ method: 'GET', url: '/copilots?limit=5000' });
  assert.equal(tooLargeLimit.statusCode, 400);
  const missingCopilot = await app.inject({ method: 'GET', url: '/copilots/does-not-exist' });
  assert.equal(missingCopilot.statusCode, 404);
  assert.equal(missingCopilot.json().error, 'COPILOT_NOT_FOUND');
  const unknownRoute = await app.inject({ method: 'GET', url: '/not-a-route' });
  assert.equal(unknownRoute.statusCode, 404);
  assert.equal(unknownRoute.json().error, 'ROUTE_NOT_FOUND');
});

test('health, metrics, scheduler status, queue pagination, and resource endpoints are exposed', async (t) => {
  const { app, service } = await setup();
  t.after(async () => { await app.close(); });

  const health = await app.inject({ method: 'GET', url: '/health' });
  assert.equal(health.statusCode, 200);
  assert.equal(health.json().status, 'ok');
  assert.equal(health.json().service, 'copilot-scheduler');
  assert.equal(health.json().database, 'ok');
  assert.equal(health.json().rabbitmq.enabled, false);

  await service.registerCopilot({ country: 'MA', city: 'Casablanca', keyword: 'dentist' });
  await service.registerCopilot({ country: 'MA', city: 'Rabat', keyword: 'dentist' });

  const scheduler = await app.inject({ method: 'GET', url: '/scheduler/status' });
  assert.equal(scheduler.statusCode, 200);
  const schedulerBody = scheduler.json();
  assert.equal(schedulerBody.service, 'copilot-scheduler');
  assert.equal(schedulerBody.leader, false);
  assert.equal(schedulerBody.running, false);
  assert.equal(schedulerBody.scheduler.quantumMs, 600000);
  assert.equal(schedulerBody.scheduler.quantumSeconds, 600);
  assert.equal(schedulerBody.scheduler.mapsWorkerSlots, 1);
  assert.equal(schedulerBody.queue.length, 2);
  assert.equal(schedulerBody.counts.copilots, 2);
  assert.equal(schedulerBody.counts.queued, 2);

  const queuePage1 = await app.inject({ method: 'GET', url: '/scheduler/queue?limit=1&offset=0' });
  assert.equal(queuePage1.statusCode, 200);
  assert.equal(queuePage1.json().total, 2);
  assert.equal(queuePage1.json().items.length, 1);
  assert.equal(queuePage1.json().nextOffset, 1);
  const queuePage2 = await app.inject({ method: 'GET', url: '/scheduler/queue?limit=1&offset=1' });
  assert.equal(queuePage2.statusCode, 200);
  assert.equal(queuePage2.json().items.length, 1);
  assert.equal(queuePage2.json().nextOffset, null);

  const metrics = await app.inject({ method: 'GET', url: '/metrics' });
  assert.equal(metrics.statusCode, 200);
  assert.equal(metrics.json().service, 'copilot-scheduler');
  assert.equal(metrics.json().scheduler.quantumMs, 600000);
  assert.equal(typeof metrics.json().process.memory.heapUsed, 'number');

  const schedulerMetrics = await app.inject({ method: 'GET', url: '/scheduler/metrics' });
  assert.equal(schedulerMetrics.statusCode, 200);
  assert.equal(typeof schedulerMetrics.json().process.pid, 'number');
  assert.equal(schedulerMetrics.json().queue.length, 2);

  const resources = await app.inject({ method: 'GET', url: '/scheduler/resources' });
  assert.equal(resources.statusCode, 200);
  const resourceBody = resources.json();
  assert.equal(resourceBody.capacities.mapsWorkerSlots, 1);
  assert.equal(resourceBody.remaining.maps, 1);
  assert.deepEqual(resourceBody.freeSlots, ['maps-worker-1']);
  assert.equal(resourceBody.limits.supportedMapsWorkerSlots, 1);
  assert.equal(resourceBody.used.maps, 0);
  assert.ok(Array.isArray(resourceBody.activeLeases));
});

test('health reports degraded with HTTP 503 when RabbitMQ is enabled but not connected', async (t) => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const context = createTestService({ clock }); // fake messaging is enabled, not connected
  const app = createApp({ service: context.service, logger: false });
  await app.ready();
  t.after(async () => { await app.close(); });

  const health = await app.inject({ method: 'GET', url: '/health' });
  assert.equal(health.statusCode, 503);
  assert.equal(health.json().status, 'degraded');
  assert.equal(health.json().rabbitmq.enabled, true);
  assert.equal(health.json().rabbitmq.connected, false);
});
