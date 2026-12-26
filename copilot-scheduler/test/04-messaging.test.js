'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const {
  createFixedClock,
  testConfig,
  createMemoryRepository,
  createFakeAmqp
} = require('./helpers');
const {
  createMessaging,
  validateEnvelope,
  EXCHANGES,
  DEAD_ROUTING_KEY
} = require('../src/messaging');
const { QUEUES, ROUTING_KEYS, MESSAGE_SCHEMA_VERSION } = require('../src/constants');

function setup(overrides = {}) {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const repository = createMemoryRepository({ clock });
  const fakeAmqp = createFakeAmqp();
  const config = {
    ...testConfig(),
    rabbitmqUrl: 'amqp://guest:guest@rabbitmq:5672',
    ...overrides
  };
  const messaging = createMessaging({
    config,
    repository,
    clock,
    amqp: fakeAmqp.lib
  });
  return { clock, repository, fakeAmqp, config, messaging };
}

function delivery(envelope, retryCount = 0) {
  return {
    content: Buffer.from(JSON.stringify(envelope), 'utf8'),
    properties: {
      headers: { 'x-retry-count': retryCount },
      messageId: envelope.messageId,
      correlationId: envelope.correlationId,
      appId: 'copilot-scheduler'
    }
  };
}

function envelopeFor(overrides = {}) {
  const messageId = randomUUID();
  return {
    messageId,
    schemaVersion: MESSAGE_SCHEMA_VERSION,
    correlationId: randomUUID(),
    eventType: 'copilot.schedule',
    routingKey: ROUTING_KEYS.scheduler,
    occurredAt: '2026-01-01T00:00:00.000Z',
    retryCount: 0,
    payload: { copilotId: 'copilot-1' },
    ...overrides
  };
}

test('RabbitMQ topology declares durable exchanges, queues, bindings, retry TTL, and DLX routing', async () => {
  const { messaging, fakeAmqp } = setup();
  await messaging.connect();

  const exchangeNames = fakeAmqp.exchanges.map((exchange) => exchange.name).sort();
  assert.deepEqual(exchangeNames, [EXCHANGES.dlq, EXCHANGES.main, EXCHANGES.retry].sort());
  for (const exchange of fakeAmqp.exchanges) {
    assert.equal(exchange.type, 'topic');
    assert.equal(exchange.options.durable, true);
  }

  const mainQueues = [
    QUEUES.scheduler, QUEUES.geographic, QUEUES.searchPlan, QUEUES.coverage,
    QUEUES.deduplication, QUEUES.extraction, QUEUES.reconcile
  ];
  for (const queueName of mainQueues) {
    const queue = fakeAmqp.queues.find((item) => item.name === queueName);
    assert.ok(queue, `queue ${queueName} must be declared`);
    assert.equal(queue.options.durable, true);
    assert.equal(queue.options.arguments['x-dead-letter-exchange'], EXCHANGES.dlq);
    assert.equal(queue.options.arguments['x-dead-letter-routing-key'], DEAD_ROUTING_KEY);
  }

  const retry = fakeAmqp.queues.find((item) => item.name === QUEUES.retry);
  assert.equal(retry.options.durable, true);
  assert.equal(retry.options.arguments['x-dead-letter-exchange'], EXCHANGES.main);
  assert.ok(fakeAmqp.bindings.some((binding) =>
    binding.queue === QUEUES.retry && binding.exchange === EXCHANGES.retry && binding.key === '#'
  ));

  const dlq = fakeAmqp.queues.find((item) => item.name === QUEUES.dlq);
  assert.equal(dlq.options.durable, true);
  assert.deepEqual(dlq.options.arguments, {});
  assert.ok(fakeAmqp.bindings.some((binding) =>
    binding.queue === QUEUES.dlq && binding.exchange === EXCHANGES.dlq && binding.key === DEAD_ROUTING_KEY
  ));
  assert.ok(fakeAmqp.bindings.some((binding) =>
    binding.queue === QUEUES.scheduler && binding.exchange === EXCHANGES.main &&
    binding.key === ROUTING_KEYS.scheduler
  ));

  const status = messaging.status();
  assert.equal(status.connected, true);
  assert.equal(status.exchanges.main, 'm08.copilot');
  assert.equal(status.queues.retry, 'm08.retry');
});

test('publisher confirms persistent envelope messages and the transactional outbox relay marks rows published', async () => {
  const { messaging, repository, fakeAmqp, clock } = setup();
  await messaging.connect();
  const correlationId = randomUUID();
  const messageId = randomUUID();

  const envelope = await messaging.publishMessage({
    routingKey: ROUTING_KEYS.scheduler,
    eventType: 'copilot.scheduled',
    payload: { copilotId: 'copilot-1' },
    messageId,
    correlationId
  });
  assert.equal(envelope.messageId, messageId);
  assert.equal(envelope.correlationId, correlationId);
  assert.equal(envelope.schemaVersion, MESSAGE_SCHEMA_VERSION);
  assert.equal(fakeAmqp.published.length, 1);
  const published = fakeAmqp.published[0];
  assert.equal(published.exchange, EXCHANGES.main);
  assert.equal(published.routingKey, ROUTING_KEYS.scheduler);
  assert.equal(published.properties.persistent, true);
  assert.equal(published.properties.contentType, 'application/json');
  assert.equal(published.properties.correlationId, correlationId);
  assert.equal(published.properties.headers['x-schema-version'], MESSAGE_SCHEMA_VERSION);
  const encoded = JSON.parse(published.content.toString('utf8'));
  assert.equal(encoded.messageId, messageId);
  assert.deepEqual(encoded.payload, { copilotId: 'copilot-1' });

  await repository.recordOutboxEvent({
    eventType: 'copilot.registered',
    routingKey: ROUTING_KEYS.scheduler,
    aggregateId: 'copilot-2',
    copilotId: 'copilot-2',
    stage: 'geographic',
    payload: { copilotId: 'copilot-2', status: 'queued' },
    now: clock.now()
  });
  const outboxBefore = await repository.listUnpublishedOutbox(10);
  assert.equal(outboxBefore.length, 1);
  const relayed = await messaging.relayOutbox({ limit: 10 });
  assert.equal(relayed.published, 1);
  assert.equal(relayed.failed, 0);
  assert.equal(fakeAmqp.published.length, 2);
  assert.equal(fakeAmqp.published[1].properties.messageId, outboxBefore[0].eventId);
  assert.equal(fakeAmqp.published[1].properties.headers['x-copilot-id'], 'copilot-2');
  assert.equal(fakeAmqp.published[1].properties.headers['x-stage'], 'geographic');
  const outboxAfter = await repository.listUnpublishedOutbox(10);
  assert.equal(outboxAfter.length, 0);
  const status = messaging.status();
  assert.equal(status.stats.outboxPublished, 1);
});

test('consumers use manual acks and deduplicate redelivered message IDs', async () => {
  const { messaging, repository, fakeAmqp } = setup();
  await messaging.connect();
  const handled = [];
  await messaging.startConsumer(async (envelope) => {
    handled.push(envelope.messageId);
  });

  const envelope = envelopeFor();
  await messaging.handleDelivery(QUEUES.scheduler, delivery(envelope, 0));
  assert.equal(handled.length, 1);
  assert.equal(fakeAmqp.acked.length, 1);
  assert.equal(fakeAmqp.nacked.length, 0);
  assert.equal(await repository.hasProcessedMessage(envelope.messageId), true);

  await messaging.handleDelivery(QUEUES.scheduler, delivery(envelope, 0));
  assert.equal(handled.length, 1);
  assert.equal(fakeAmqp.acked.length, 2);
  assert.equal(fakeAmqp.nacked.length, 0);
  const status = messaging.status();
  assert.equal(status.stats.processed, 1);
  assert.equal(status.stats.duplicates, 1);
});

test('handler failures republish with exponential retry delay, then dead-letter after max retries', async () => {
  const { messaging, fakeAmqp } = setup({
    maxRetries: 2,
    retryBaseMs: 1000,
    retryMaxDelayMs: 10000
  });
  await messaging.connect();
  let attempts = 0;
  await messaging.startConsumer(async () => {
    attempts += 1;
    throw new Error('transient handler failure');
  });

  const envelope = envelopeFor();
  const publishCountBefore = () => fakeAmqp.published.length;

  await messaging.handleDelivery(QUEUES.scheduler, delivery(envelope, 0));
  assert.equal(attempts, 1);
  assert.equal(publishCountBefore(), 1);
  const retry1 = fakeAmqp.published[0];
  assert.equal(retry1.exchange, EXCHANGES.retry);
  assert.equal(retry1.routingKey, ROUTING_KEYS.scheduler);
  assert.equal(retry1.properties.persistent, true);
  assert.equal(retry1.properties.expiration, '1000');
  assert.equal(retry1.properties.headers['x-retry-count'], 1);
  assert.equal(retry1.properties.headers['x-original-routing-key'], ROUTING_KEYS.scheduler);
  const retry1Envelope = JSON.parse(retry1.content.toString('utf8'));
  assert.equal(retry1Envelope.retryCount, 1);
  assert.equal(retry1Envelope.messageId, envelope.messageId);
  assert.equal(fakeAmqp.acked.length, 1);

  await messaging.handleDelivery(QUEUES.scheduler, delivery({
    ...envelope, retryCount: 1
  }, 1));
  assert.equal(attempts, 2);
  assert.equal(publishCountBefore(), 2);
  const retry2 = fakeAmqp.published[1];
  assert.equal(retry2.exchange, EXCHANGES.retry);
  assert.equal(retry2.properties.expiration, '2000');
  assert.equal(retry2.properties.headers['x-retry-count'], 2);
  assert.equal(fakeAmqp.acked.length, 2);

  await messaging.handleDelivery(QUEUES.scheduler, delivery({
    ...envelope, retryCount: 2
  }, 2));
  assert.equal(attempts, 3);
  assert.equal(publishCountBefore(), 2);
  assert.equal(fakeAmqp.nacked.length, 1);
  assert.equal(fakeAmqp.nacked[0].requeue, false);
  assert.equal(messaging.status().stats.retried, 2);
  assert.equal(messaging.status().stats.deadLettered, 1);
});

test('malformed, oversize, and schema-incompatible messages are rejected to the DLQ and oversize publishes are blocked', async () => {
  const { messaging, fakeAmqp } = setup({ maxMessageBytes: 1024 });
  await messaging.connect();
  let handled = 0;
  await messaging.startConsumer(async () => { handled += 1; });

  await messaging.handleDelivery(QUEUES.scheduler, {
    content: Buffer.from('{not-json', 'utf8'),
    properties: { headers: {} }
  });
  await messaging.handleDelivery(QUEUES.scheduler, {
    content: Buffer.from(JSON.stringify({ messageId: 'bad', schemaVersion: 1 }), 'utf8'),
    properties: { headers: {} }
  });
  await messaging.handleDelivery(QUEUES.scheduler, {
    content: Buffer.alloc(2048, 0x61),
    properties: { headers: {} }
  });

  assert.equal(handled, 0);
  assert.equal(fakeAmqp.acked.length, 0);
  assert.equal(fakeAmqp.nacked.length, 3);
  for (const nacked of fakeAmqp.nacked) {
    assert.equal(nacked.requeue, false);
    assert.equal(nacked.allUpTo, false);
  }
  assert.equal(messaging.status().stats.deadLettered, 3);

  await assert.rejects(
    () => messaging.publishMessage({
      routingKey: ROUTING_KEYS.scheduler,
      eventType: 'copilot.schedule',
      payload: { blob: 'x'.repeat(4096) }
    }),
    (error) => error.code === 'MESSAGE_TOO_LARGE' && error.statusCode === 413
  );
  assert.equal(fakeAmqp.published.length, 0);
  const valid = envelopeFor();
  assert.equal(validateEnvelope(valid, { maxBytes: 1024 }), null);
  assert.match(validateEnvelope({ ...valid, schemaVersion: 99 }), /schemaVersion/);
  assert.match(validateEnvelope({ ...valid, messageId: 'not-a-uuid' }), /UUID/);
});
