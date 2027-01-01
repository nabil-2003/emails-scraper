'use strict';

const amqp = require('amqplib');
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

const SOURCES = [
  // M07 creates this durable queue before publishing, including when M08 is down.
  { exchange: 'm07.leads', routingKey: 'lead.changed', queue: 'm07.lead.changes',
    eventType: 'm07.lead.changed' },
  { exchange: 'm06.businesses', routingKey: 'business.changed', queue: 'm08.membership.m06',
    eventType: 'm06.business.changed' }
];

class MembershipConsumer {
  constructor({ repository, rabbitmqUrl, logger = null }) {
    this.repository = repository;
    this.rabbitmqUrl = rabbitmqUrl;
    this.logger = logger;
    this.connection = null;
    this.channel = null;
    this.connecting = null;
    this.stopped = false;
    this.nextConnectAt = 0;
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
      connection.on('error', error => this.logger?.warn?.({ err: error }, 'Membership broker error'));
      connection.on('close', () => {
        if (this.connection === connection) { this.connection = null; this.channel = null; }
      });
      const channel = await connection.createConfirmChannel();
      channel.on('error', error => this.logger?.warn?.({ err: error }, 'Membership channel error'));
      channel.on('close', () => { if (this.channel === channel) this.channel = null; });
      await channel.prefetch(10);
      await channel.assertQueue('m08.membership.invalid', { durable: true });
      for (const source of SOURCES) {
        await channel.assertExchange(source.exchange, 'topic', { durable: true });
        await channel.assertQueue(source.queue, { durable: true });
        await channel.bindQueue(source.queue, source.exchange, source.routingKey);
      }
      this.connection = connection;
      this.channel = channel;
      for (const source of SOURCES) {
        await channel.consume(source.queue, message => {
          if (message) void this._handle(channel, source, message);
        }, { noAck: false });
      }
    } catch (error) {
      this.nextConnectAt = Date.now() + 5000;
      await connection.close().catch(() => {});
      throw error;
    }
  }

  async _handle(channel, source, message) {
    try {
      let event;
      try { event = JSON.parse(message.content.toString('utf8')); } catch {
        event = null;
      }
      if (!event || event.eventType !== source.eventType || event.schemaVersion !== 1 ||
          !UUID.test(event.eventId || '') || !UUID.test(event.businessId || '')) {
        const invalid = new Error(`Invalid ${source.eventType} event contract`);
        invalid.code = 'INVALID_MEMBERSHIP_EVENT';
        throw invalid;
      }
      await this.repository.processMembershipEvent(event, source.eventType);
      channel.ack(message);
    } catch (error) {
      if (error.code === 'INVALID_MEMBERSHIP_EVENT') {
        try {
          await new Promise((resolve, reject) => channel.sendToQueue('m08.membership.invalid',
            message.content, { persistent: true, contentType: message.properties?.contentType,
              messageId: message.properties?.messageId,
              headers: { source: source.eventType, reason: error.message } },
            failure => failure ? reject(failure) : resolve()));
          channel.ack(message);
          this.logger?.error?.({ source: source.eventType,
            messageId: message.properties?.messageId }, 'Invalid membership event retained for review');
          return;
        } catch { /* Retry the original delivery after reconnect. */ }
      }
      this.logger?.error?.({ err: error, source: source.eventType,
        messageId: message.properties?.messageId }, 'Membership event deferred');
      // Closing the channel requeues the unacknowledged message. Reconnect is
      // delayed so a persistent database failure cannot create a hot loop.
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

module.exports = { MembershipConsumer, SOURCES };
