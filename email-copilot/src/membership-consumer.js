'use strict';

const amqp = require('amqplib');

const QUEUE = 'm08.membership.changes';
const INVALID_QUEUE = 'm09.membership.invalid';
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

class MembershipConsumer {
  constructor({ repository, rabbitmqUrl, logger = null }) {
    this.repository = repository;
    this.rabbitmqUrl = rabbitmqUrl;
    this.logger = logger;
    this.connection = null;
    this.channel = null;
    this.connecting = null;
    this.nextConnectAt = 0;
    this.stopped = false;
  }

  async start() {
    if (!this.rabbitmqUrl || this.stopped || this.channel || Date.now() < this.nextConnectAt) return;
    if (this.connecting) return this.connecting;
    this.connecting = this._connect().finally(() => { this.connecting = null; });
    return this.connecting;
  }

  async _connect() {
    const connection = await amqp.connect(this.rabbitmqUrl, { timeout: 5000 });
    try {
      connection.on('error', error => this.logger?.warn?.({ err: error }, 'M09 broker error'));
      connection.on('close', () => {
        if (this.connection === connection) { this.connection = null; this.channel = null; }
      });
      const channel = await connection.createConfirmChannel();
      channel.on('error', error => this.logger?.warn?.({ err: error }, 'M09 membership channel error'));
      channel.on('close', () => { if (this.channel === channel) this.channel = null; });
      await channel.prefetch(10);
      await channel.assertExchange('m08.copilot', 'topic', { durable: true });
      await channel.assertQueue(QUEUE, { durable: true });
      await channel.bindQueue(QUEUE, 'm08.copilot', 'membership.changed');
      await channel.assertQueue(INVALID_QUEUE, { durable: true });
      this.connection = connection;
      this.channel = channel;
      await channel.consume(QUEUE, message => {
        if (message) void this._handle(channel, message);
      }, { noAck: false });
    } catch (error) {
      this.nextConnectAt = Date.now() + 5000;
      await connection.close().catch(() => {});
      throw error;
    }
  }

  async _handle(channel, message) {
    try {
      let envelope;
      try { envelope = JSON.parse(message.content.toString('utf8')); } catch { envelope = null; }
      const payload = envelope?.payload;
      if (envelope?.eventType !== 'm08.membership.changed' || envelope.schemaVersion !== 1 ||
          !UUID.test(envelope.messageId || '') || !payload?.copilotId ||
          !UUID.test(payload.businessId || '') || !UUID.test(payload.emailId || '') ||
          !['upserted', 'removed'].includes(payload.action)) {
        const error = new Error('Invalid M08 membership event contract');
        error.code = 'INVALID_MEMBERSHIP_EVENT';
        throw error;
      }
      await this.repository.processMembershipEvent({
        eventId: envelope.messageId,
        schemaVersion: envelope.schemaVersion,
        copilotId: payload.copilotId,
        businessId: payload.businessId,
        emailId: payload.emailId,
        action: payload.action
      });
      channel.ack(message);
    } catch (error) {
      if (error.code === 'INVALID_MEMBERSHIP_EVENT') {
        try {
          await new Promise((resolve, reject) => channel.sendToQueue(INVALID_QUEUE,
            message.content, { persistent: true, messageId: message.properties?.messageId,
              headers: { reason: error.message } },
            failure => failure ? reject(failure) : resolve()));
          channel.ack(message);
          this.logger?.error?.({ messageId: message.properties?.messageId },
            'Invalid M08 membership event retained for review');
          return;
        } catch { /* Requeue the original delivery after reconnect. */ }
      }
      this.logger?.warn?.({ err: error, messageId: message.properties?.messageId },
        'M09 membership event deferred');
      this.nextConnectAt = Date.now() + 5000;
      await this.connection?.close().catch(() => {});
    }
  }

  async stop() {
    this.stopped = true;
    await this.connecting?.catch(() => {});
    await this.connection?.close().catch(() => {});
    this.connection = null;
    this.channel = null;
  }
}

module.exports = { MembershipConsumer, QUEUE };
