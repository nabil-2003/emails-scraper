'use strict';

const amqp = require('amqplib');
const { randomUUID } = require('node:crypto');

const EXCHANGE = 'm06.businesses';
const ROUTING_KEY = 'business.changed';

class BusinessOutboxPublisher {
  constructor({ repository, rabbitmqUrl, logger = null }) {
    this.repository = repository;
    this.rabbitmqUrl = rabbitmqUrl;
    this.logger = logger;
    this.connection = null;
    this.channel = null;
    this.timer = null;
    this.pending = null;
    this.nextAttemptAt = 0;
    this.stopped = true;
  }

  async connect() {
    if (this.channel) return;
    const connection = await amqp.connect(this.rabbitmqUrl, { timeout: 5000 });
    try {
      connection.on('error', error => this.logger?.warn?.({ err: error }, 'M06 broker error'));
      connection.on('close', () => {
        if (this.connection === connection) { this.connection = null; this.channel = null; }
      });
      const channel = await connection.createConfirmChannel();
      channel.on('error', error => this.logger?.warn?.({ err: error }, 'M06 publisher error'));
      channel.on('close', () => { if (this.channel === channel) this.channel = null; });
      await channel.assertExchange(EXCHANGE, 'topic', { durable: true });
      await channel.assertQueue('m08.membership.m06', { durable: true });
      await channel.bindQueue('m08.membership.m06', EXCHANGE, ROUTING_KEY);
      this.connection = connection;
      this.channel = channel;
    } catch (error) {
      await connection.close().catch(() => {});
      throw error;
    }
  }

  async publish(row) {
    const event = {
      eventId: row.event_id,
      schemaVersion: row.schema_version,
      eventType: 'm06.business.changed',
      businessId: row.business_id,
      mergedInto: row.merged_into,
      changeKind: row.change_kind,
      occurredAt: row.occurred_at.toISOString()
    };
    let timeout;
    try {
      await Promise.race([
        new Promise((resolve, reject) => this.channel.publish(EXCHANGE, ROUTING_KEY,
          Buffer.from(JSON.stringify(event)), {
            persistent: true, contentType: 'application/json', messageId: row.event_id
          }, error => error ? reject(error) : resolve())),
        new Promise((_, reject) => {
          timeout = setTimeout(() => reject(new Error('M06 publisher confirmation timed out')), 10000);
        })
      ]);
    } finally { clearTimeout(timeout); }
  }

  async tick() {
    if (this.stopped || !this.rabbitmqUrl || this.pending || Date.now() < this.nextAttemptAt) return;
    this.pending = (async () => {
      try {
        await this.connect();
        const token = randomUUID();
        const rows = await this.repository.claimBusinessEvents(token);
        for (const row of rows) {
          try {
            await this.publish(row);
            if (!await this.repository.markBusinessEventPublished(row.event_id, token)) {
              throw new Error('M06 event claim expired before confirmation');
            }
          } catch (error) {
            await this.repository.retryBusinessEvent(row.event_id, token, error.message,
              Math.min(60000, 1000 * 2 ** Math.min(6, row.attempts)));
            throw error;
          }
        }
        this.nextAttemptAt = 0;
      } catch (error) {
        this.logger?.warn?.({ err: error }, 'M06 business publication deferred');
        this.nextAttemptAt = Date.now() + 5000;
        await this.connection?.close().catch(() => {});
        this.connection = null;
        this.channel = null;
      }
    })().finally(() => { this.pending = null; });
    await this.pending;
  }

  start() {
    this.stopped = false;
    if (!this.rabbitmqUrl) return;
    this.timer = setInterval(() => void this.tick(), 1000);
    this.timer.unref?.();
    void this.tick();
  }

  async stop() {
    this.stopped = true;
    if (this.timer) clearInterval(this.timer);
    await this.pending;
    await this.connection?.close().catch(() => {});
  }
}

module.exports = { BusinessOutboxPublisher, EXCHANGE, ROUTING_KEY };
