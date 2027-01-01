'use strict';

const { randomUUID } = require('node:crypto');
const {
  QUEUES,
  ROUTING_KEYS,
  MESSAGE_SCHEMA_VERSION
} = require('./constants');
const { AppError, DependencyError } = require('./errors');

const EXCHANGES = Object.freeze({
  main: 'm08.copilot',
  retry: 'm08.copilot.retry',
  dlq: 'm08.copilot.dlx'
});

const QUEUE_BINDINGS = Object.freeze([
  Object.freeze({ queue: QUEUES.scheduler, keys: Object.freeze([ROUTING_KEYS.scheduler]) }),
  Object.freeze({ queue: QUEUES.geographic, keys: Object.freeze([ROUTING_KEYS.geographic]) }),
  Object.freeze({ queue: QUEUES.searchPlan, keys: Object.freeze([ROUTING_KEYS.searchPlan]) }),
  Object.freeze({ queue: QUEUES.coverage, keys: Object.freeze([ROUTING_KEYS.coverage]) }),
  Object.freeze({ queue: QUEUES.deduplication, keys: Object.freeze([ROUTING_KEYS.deduplication]) }),
  Object.freeze({ queue: QUEUES.extraction, keys: Object.freeze([ROUTING_KEYS.extraction]) }),
  Object.freeze({ queue: QUEUES.reconcile, keys: Object.freeze([ROUTING_KEYS.reconcile]) })
]);

const DEAD_ROUTING_KEY = 'copilot.dead';
const MAX_MESSAGE_BYTES = 256 * 1024;
const UUID_RE = /^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[1-8][0-9a-fA-F]{3}-[89abAB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}$/;

function isPlainObject(value) {
  return Boolean(value) && typeof value === 'object' && !Array.isArray(value);
}

function validateEnvelope(value, { maxBytes = MAX_MESSAGE_BYTES } = {}) {
  if (!isPlainObject(value)) return 'Message envelope must be a JSON object';
  if (value.schemaVersion !== MESSAGE_SCHEMA_VERSION) {
    return `Unsupported message schemaVersion: ${value.schemaVersion}`;
  }
  if (typeof value.messageId !== 'string' || !value.messageId) return 'messageId is required';
  if (!UUID_RE.test(value.messageId)) return 'messageId must be a UUID';
  if (typeof value.eventType !== 'string' || !value.eventType) return 'eventType is required';
  if (typeof value.routingKey !== 'string' || !value.routingKey) return 'routingKey is required';
  if (typeof value.correlationId !== 'string' || !value.correlationId) {
    return 'correlationId is required';
  }
  if (!isPlainObject(value.payload)) return 'payload must be an object';
  let encoded;
  try {
    encoded = JSON.stringify(value);
  } catch {
    return 'Message must be JSON serializable';
  }
  if (Buffer.byteLength(encoded, 'utf8') > maxBytes) {
    return `Message exceeds the ${maxBytes}-byte payload guard; publish references instead of datasets`;
  }
  return null;
}

function queueArgumentsFor(queue) {
  if (queue === QUEUES.retry) {
    // Per-message TTL expires with dead-lettering back to the main exchange,
    // preserving the original routing key.
    return { 'x-dead-letter-exchange': EXCHANGES.main };
  }
  if (queue === QUEUES.dlq) return {};
  return {
    'x-dead-letter-exchange': EXCHANGES.dlq,
    'x-dead-letter-routing-key': DEAD_ROUTING_KEY
  };
}

function createMessaging({
  config,
  repository,
  clock,
  logger = null,
  amqp = null,
  onDisconnect = null
}) {
  const maxMessageBytes = config.maxMessageBytes || MAX_MESSAGE_BYTES;
  let connection = null;
  let confirmChannel = null;
  let consumeChannel = null;
  let connected = false;
  let consuming = false;
  let closing = false;
  let lastError = null;
  let messageHandler = null;
  const stats = {
    published: 0,
    publishFailures: 0,
    outboxPublished: 0,
    outboxFailed: 0,
    consumed: 0,
    processed: 0,
    duplicates: 0,
    retried: 0,
    deadLettered: 0,
    handlerFailures: 0
  };

  function isEnabled() {
    return Boolean(config.rabbitmqUrl || amqp);
  }

  function loadAmqp() {
    if (amqp) return amqp;
    try {
      return require('amqplib');
    } catch (error) {
      throw new DependencyError(
        'The amqplib package is required for RabbitMQ messaging. Install dependencies from the updated package manifest.',
        {
          code: 'RABBITMQ_DRIVER_MISSING',
          statusCode: 503,
          service: 'rabbitmq',
          retryable: false,
          cause: error
        }
      );
    }
  }

  async function assertTopology(channel) {
    await channel.assertExchange(EXCHANGES.main, 'topic', { durable: true });
    await channel.assertExchange(EXCHANGES.retry, 'topic', { durable: true });
    await channel.assertExchange(EXCHANGES.dlq, 'topic', { durable: true });

    for (const binding of QUEUE_BINDINGS) {
      await channel.assertQueue(binding.queue, {
        durable: true,
        arguments: queueArgumentsFor(binding.queue)
      });
      for (const key of binding.keys) {
        await channel.bindQueue(binding.queue, EXCHANGES.main, key);
      }
    }

    // Retain incremental membership events durably until M09 starts consuming
    // them in T15.5; M08 must not consume its own downstream feed.
    await channel.assertQueue('m08.membership.changes', { durable: true });
    await channel.bindQueue('m08.membership.changes', EXCHANGES.main, 'membership.changed');

    await channel.assertQueue(QUEUES.retry, {
      durable: true,
      arguments: queueArgumentsFor(QUEUES.retry)
    });
    await channel.bindQueue(QUEUES.retry, EXCHANGES.retry, '#');

    await channel.assertQueue(QUEUES.dlq, {
      durable: true,
      arguments: queueArgumentsFor(QUEUES.dlq)
    });
    await channel.bindQueue(QUEUES.dlq, EXCHANGES.dlq, DEAD_ROUTING_KEY);
  }

  function handleConnectionClosed(reason) {
    const wasConnected = connected || consuming;
    connected = false;
    consuming = false;
    confirmChannel = null;
    consumeChannel = null;
    if (reason) lastError = reason.message || String(reason);
    if (wasConnected && !closing && typeof onDisconnect === 'function') {
      try {
        onDisconnect(reason);
      } catch (error) {
        logger?.error?.({ err: error }, 'RabbitMQ disconnect handler failed');
      }
    }
  }

  async function connect() {
    if (!isEnabled()) {
      return { enabled: false, connected: false, ...status() };
    }
    if (connected) return status();
    closing = false;
    const lib = loadAmqp();
    try {
      connection = await lib.connect(config.rabbitmqUrl);
      connection.on?.('error', (error) => {
        lastError = error?.message || String(error);
        logger?.error?.({ err: error }, 'RabbitMQ connection error');
      });
      connection.on?.('close', (error) => handleConnectionClosed(error));
      confirmChannel = await connection.createConfirmChannel();
      consumeChannel = await connection.createChannel();
      await consumeChannel.prefetch(config.rabbitmqPrefetch || 5);
      await assertTopology(confirmChannel);
      connected = true;
      lastError = null;
      return status();
    } catch (error) {
      lastError = error?.message || String(error);
      try { await connection?.close?.(); } catch { /* ignore */ }
      connection = null;
      confirmChannel = null;
      consumeChannel = null;
      connected = false;
      throw error;
    }
  }

  function requireChannel() {
    if (!connected || !confirmChannel) {
      throw new AppError('RabbitMQ publisher is not connected.', {
        code: 'RABBITMQ_NOT_CONNECTED',
        statusCode: 503,
        retryable: true
      });
    }
    return confirmChannel;
  }

  function buildEnvelope({
    messageId = null, correlationId = null, eventType, routingKey,
    schemaVersion = MESSAGE_SCHEMA_VERSION, payload = {}, retryCount = 0
  }) {
    const id = messageId || randomUUID();
    return {
      messageId: id,
      schemaVersion,
      correlationId: correlationId || id,
      eventType,
      routingKey,
      occurredAt: new Date(clock.now()).toISOString(),
      retryCount: Number(retryCount || 0),
      payload
    };
  }

  async function publishMessage({
    exchange = EXCHANGES.main, routingKey, payload, messageId = null,
    correlationId = null, eventType, schemaVersion = MESSAGE_SCHEMA_VERSION,
    headers = {}, expiration = null, retryCount = 0
  }) {
    if (!isEnabled()) {
      throw new AppError('RabbitMQ messaging is not configured.', {
        code: 'RABBITMQ_DISABLED', statusCode: 503, retryable: false
      });
    }
    const channel = requireChannel();
    if (!isPlainObject(payload)) {
      throw new AppError('Message payload must be a JSON object.', {
        code: 'INVALID_MESSAGE', statusCode: 400, retryable: false
      });
    }
    if (Buffer.byteLength(JSON.stringify(payload), 'utf8') > maxMessageBytes) {
      throw new AppError(
        `Message payload exceeds the ${maxMessageBytes}-byte guard; publish identifiers instead of datasets.`,
        { code: 'MESSAGE_TOO_LARGE', statusCode: 413, retryable: false }
      );
    }
    const envelope = buildEnvelope({
      messageId, correlationId, eventType, routingKey,
      schemaVersion, payload, retryCount
    });
    const failure = validateEnvelope(envelope, { maxBytes: maxMessageBytes });
    if (failure) {
      throw new AppError(failure, {
        code: 'INVALID_MESSAGE', statusCode: 400, retryable: false
      });
    }
    const body = Buffer.from(JSON.stringify(envelope), 'utf8');
    const messageHeaders = {
      'x-schema-version': envelope.schemaVersion,
      ...headers
    };
    if (retryCount) messageHeaders['x-retry-count'] = retryCount;
    const properties = {
      persistent: true,
      contentType: 'application/json',
      contentEncoding: 'utf8',
      messageId: envelope.messageId,
      correlationId: envelope.correlationId,
      timestamp: Math.floor(new Date(clock.now()).getTime() / 1000),
      type: envelope.eventType,
      appId: 'copilot-scheduler',
      headers: messageHeaders
    };
    if (expiration) properties.expiration = String(expiration);
    try {
      await new Promise((resolve, reject) => {
        channel.publish(exchange, routingKey, body, properties, (error) => {
          if (error) reject(error);
          else resolve();
        });
      });
      stats.published += 1;
      return envelope;
    } catch (error) {
      stats.publishFailures += 1;
      lastError = error?.message || String(error);
      throw error;
    }
  }

  async function relayOutbox({ limit = 100 } = {}) {
    if (!isEnabled()) return { skipped: true, reason: 'disabled', published: 0, failed: 0 };
    if (!connected) return { skipped: true, reason: 'not_connected', published: 0, failed: 0 };
    const events = await repository.listUnpublishedOutbox(limit);
    let published = 0;
    let failed = 0;
    for (const event of events) {
      try {
        const headers = {};
        if (event.copilotId) headers['x-copilot-id'] = event.copilotId;
        if (event.stage) headers['x-stage'] = event.stage;
        await publishMessage({
          exchange: EXCHANGES.main,
          routingKey: event.routingKey,
          payload: event.payload,
          messageId: event.eventId,
          correlationId: event.correlationId || event.eventId,
          eventType: event.eventType,
          schemaVersion: event.schemaVersion || MESSAGE_SCHEMA_VERSION,
          headers
        });
        await repository.markOutboxPublished(event.eventId, { now: clock.now() });
        stats.outboxPublished += 1;
        published += 1;
      } catch (error) {
        await repository.markOutboxFailed(event.eventId, error);
        stats.outboxFailed += 1;
        failed += 1;
        lastError = error?.message || String(error);
        logger?.warn?.({ eventId: event.eventId, err: error }, 'Outbox publication failed; will retry');
        break;
      }
    }
    return { skipped: false, published, failed, remaining: events.length - published };
  }

  async function handleDelivery(queue, msg) {
    if (!msg) return;
    const channel = consumeChannel;
    const ack = () => channel.ack(msg);
    const nack = (requeue) => channel.nack(msg, false, requeue);
    stats.consumed += 1;
    try {
      const raw = Buffer.isBuffer(msg.content) ? msg.content : Buffer.from(msg.content || '');
      if (raw.byteLength > maxMessageBytes) {
        stats.deadLettered += 1;
        lastError = 'message_too_large';
        nack(false);
        return;
      }
      let envelope;
      try {
        envelope = JSON.parse(raw.toString('utf8'));
      } catch {
        stats.deadLettered += 1;
        lastError = 'invalid_json';
        nack(false);
        return;
      }
      const validationError = validateEnvelope(envelope, { maxBytes: maxMessageBytes });
      if (validationError) {
        stats.deadLettered += 1;
        lastError = validationError;
        logger?.warn?.({ queue, validationError }, 'Rejecting invalid M08 message to DLQ');
        nack(false);
        return;
      }

      if (await repository.hasProcessedMessage(envelope.messageId)) {
        stats.duplicates += 1;
        ack();
        return;
      }

      try {
        await messageHandler(envelope, { queue, attempt: Number(envelope.retryCount || 0) + 1 });
        await repository.markProcessedMessage({
          messageId: envelope.messageId,
          routingKey: envelope.routingKey,
          copilotId: envelope.payload?.copilotId || envelope.payload?.aggregateId || null,
          handler: 'copilot-scheduler',
          outcome: 'processed',
          now: clock.now()
        });
        stats.processed += 1;
        ack();
      } catch (error) {
        stats.handlerFailures += 1;
        lastError = error?.message || String(error);
        const retryCount = Number(
          msg.properties?.headers?.['x-retry-count'] ??
          envelope.retryCount ??
          0
        );
        const maxRetries = Number(config.maxRetries || 5);
        const retryable = error?.retryable !== false && !(error instanceof AppError && error.statusCode === 400);
        if (retryable && retryCount < maxRetries) {
          const delayMs = Math.min(
            config.retryMaxDelayMs || 300000,
            (config.retryBaseMs || 5000) * (2 ** retryCount)
          );
          const retryEnvelope = {
            ...envelope,
            retryCount: retryCount + 1
          };
          const retryBody = Buffer.from(JSON.stringify(retryEnvelope), 'utf8');
          const headers = {
            ...(msg.properties?.headers || {}),
            'x-retry-count': retryCount + 1,
            'x-original-routing-key': envelope.routingKey,
            'x-last-error': String(error?.code || error?.message || 'handler_failed').slice(0, 500)
          };
          try {
            const publisher = requireChannel();
            await new Promise((resolve, reject) => {
              publisher.publish(EXCHANGES.retry, envelope.routingKey, retryBody, {
                persistent: true,
                contentType: 'application/json',
                contentEncoding: 'utf8',
                messageId: envelope.messageId,
                correlationId: envelope.correlationId,
                timestamp: Math.floor(new Date(clock.now()).getTime() / 1000),
                type: envelope.eventType,
                appId: 'copilot-scheduler',
                expiration: String(delayMs),
                headers
              }, (publishError) => {
                if (publishError) reject(publishError);
                else resolve();
              });
            });
            stats.retried += 1;
            ack();
          } catch (retryPublishError) {
            lastError = retryPublishError?.message || String(retryPublishError);
            // Requeue the original delivery so at-least-once processing survives
            // a temporary publisher failure instead of dropping the message.
            nack(true);
          }
        } else {
          stats.deadLettered += 1;
          logger?.warn?.({ queue, messageId: envelope.messageId, err: error }, 'M08 message retries exhausted; routing to DLQ');
          nack(false);
        }
      }
    } catch (error) {
      lastError = error?.message || String(error);
      logger?.error?.({ queue, err: error }, 'Unexpected M08 message handling failure');
      try { nack(true); } catch { /* channel may be closed */ }
    }
  }

  async function startConsumer(handler) {
    if (typeof handler !== 'function') {
      throw new TypeError('A message handler function is required');
    }
    if (!connected || !consumeChannel) {
      throw new AppError('RabbitMQ consumer channel is not connected.', {
        code: 'RABBITMQ_NOT_CONNECTED', statusCode: 503, retryable: true
      });
    }
    messageHandler = handler;
    if (consuming) return status();
    for (const binding of QUEUE_BINDINGS) {
      await consumeChannel.consume(
        binding.queue,
        (msg) => { void handleDelivery(binding.queue, msg); },
        { noAck: false }
      );
    }
    consuming = true;
    return status();
  }

  async function close() {
    closing = true;
    consuming = false;
    connected = false;
    try { await consumeChannel?.close?.(); } catch { /* ignore */ }
    try { await confirmChannel?.close?.(); } catch { /* ignore */ }
    try { await connection?.close?.(); } catch { /* ignore */ }
    consumeChannel = null;
    confirmChannel = null;
    connection = null;
  }

  function status() {
    return {
      enabled: isEnabled(),
      connected,
      consuming,
      lastError,
      exchanges: { ...EXCHANGES },
      queues: { ...QUEUES },
      bindings: QUEUE_BINDINGS.map((binding) => ({
        queue: binding.queue,
        keys: [...binding.keys]
      })),
      stats: { ...stats }
    };
  }

  return {
    isEnabled,
    connect,
    publishMessage,
    relayOutbox,
    startConsumer,
    close,
    status,
    handleDelivery
  };
}

module.exports = {
  createMessaging,
  validateEnvelope,
  EXCHANGES,
  QUEUE_BINDINGS,
  DEAD_ROUTING_KEY,
  MAX_MESSAGE_BYTES
};
