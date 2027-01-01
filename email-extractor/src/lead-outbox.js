'use strict';

const amqp = require('amqplib');
const { randomUUID } = require('node:crypto');

const QUEUE = 'm07.lead.changes';
const EXCHANGE = 'm07.leads';
const ROUTING_KEY = 'lead.changed';

class LeadOutboxPublisher {
  constructor({ repository, config, logger = null }) {
    this.repository = repository;
    this.config = config;
    this.logger = logger;
    this.connection = null;
    this.channel = null;
    this.timer = null;
    this.ticking = null;
    this.stopped = true;
    this.connectFailures = 0;
    this.nextConnectAt = 0;
  }

  async connect() {
    if (this.channel) return;
    const connection = await amqp.connect(this.config.rabbitmqUrl, {
      timeout: this.config.outboxConfirmTimeoutMs
    });
    try {
      connection.on('error', error =>
        this.logger?.warn?.({ err: error }, 'Lead outbox RabbitMQ connection error'));
      connection.on('close', () => {
        if (this.connection === connection) {
          this.connection = null;
          this.channel = null;
        }
      });
      const channel = await connection.createConfirmChannel();
      channel.on('error', error =>
        this.logger?.warn?.({ err: error }, 'Lead outbox RabbitMQ channel error'));
      channel.on('close', () => {
        if (this.channel === channel) {
          this.channel = null;
          if (this.connection === connection) {
            this.connection = null;
            connection.close().catch(() => {});
          }
        }
      });
      await channel.assertExchange(EXCHANGE, 'topic', { durable: true });
      await channel.assertQueue(QUEUE, { durable: true });
      await channel.bindQueue(QUEUE, EXCHANGE, ROUTING_KEY);
      this.connection = connection;
      this.channel = channel;
      this.connectFailures = 0;
      this.nextConnectAt = 0;
    } catch (error) {
      await connection.close().catch(() => {});
      throw error;
    }
  }

  async disconnect() {
    const connection = this.connection;
    this.connection = null;
    this.channel = null;
    await connection?.close().catch(() => {});
  }

  async publish(row) {
    // Consumers deduplicate by eventId and reload the current business lead.
    // The sequence is diagnostic; concurrent transaction commit order may differ.
    const envelope = {
      eventId: row.event_id,
      eventSequence: String(row.event_sequence),
      schemaVersion: row.schema_version,
      eventType: row.event_type,
      businessId: row.business_id,
      emailId: row.email_id,
      associationKey: `${row.business_id}:${row.email_id}`,
      websiteId: row.website_id,
      jobId: row.job_id,
      changeKind: row.change_kind,
      eligible: row.eligible,
      occurredAt: row.occurred_at.toISOString()
    };
    const channel = this.channel;
    if (!channel) throw new Error('RabbitMQ confirm channel is unavailable');
    let timeout;
    try {
      await Promise.race([
        new Promise((resolve, reject) => {
          channel.publish(EXCHANGE, ROUTING_KEY, Buffer.from(JSON.stringify(envelope)), {
            persistent: true,
            contentType: 'application/json',
            messageId: row.event_id,
            type: row.event_type,
            timestamp: Math.floor(row.occurred_at.getTime() / 1000)
          }, error => error ? reject(error) : resolve());
        }),
        new Promise((_, reject) => {
          timeout = setTimeout(() => reject(new Error('RabbitMQ publisher confirmation timed out')),
            this.config.outboxConfirmTimeoutMs);
        })
      ]);
    } finally {
      clearTimeout(timeout);
    }
  }

  async tick() {
    if (this.stopped || !this.config.rabbitmqUrl) return;
    if (this.ticking) return this.ticking;
    this.ticking = (async () => {
      if (!this.channel) {
        if (Date.now() < this.nextConnectAt) return;
        try {
          await this.connect();
        } catch (error) {
          this.connectFailures += 1;
          this.nextConnectAt = Date.now() + Math.min(60000,
            1000 * 2 ** Math.min(6, this.connectFailures - 1));
          this.logger?.warn?.({ err: error, nextConnectAt: this.nextConnectAt },
            'Lead outbox waiting for RabbitMQ');
          return;
        }
      }
      const claimToken = randomUUID();
      const rows = await this.repository.claimLeadEvents(
        claimToken, this.config.outboxBatchSize, this.config.outboxLeaseSeconds);
      if (!rows.length) return;
      // Confirm a bounded batch concurrently. A failed or ambiguous confirm
      // retains the same event ID for safe at-least-once redelivery.
      const confirmations = await Promise.allSettled(rows.map(row => this.publish(row)));
      let failed = false;
      await Promise.all(rows.map(async (row, index) => {
        try {
          if (confirmations[index].status === 'rejected') throw confirmations[index].reason;
          const marked = await this.repository.markLeadEventPublished(row.event_id, claimToken);
          if (!marked) {
            throw new Error('Lead outbox publication claim was lost before acknowledgment');
          }
        } catch (error) {
          failed = true;
          const delayMs = Math.min(60000, 1000 * 2 ** Math.min(6, row.attempts));
          await this.repository.retryLeadEvent(row.event_id, claimToken, error.message, delayMs)
            .catch(retryError => this.logger?.error?.({ err: retryError, eventId: row.event_id },
              'Could not persist lead event retry'));
          this.logger?.warn?.({ err: error, eventId: row.event_id },
            'Lead outbox publication failed');
        }
      }));
      if (failed) await this.disconnect();
    })().finally(() => { this.ticking = null; });
    return this.ticking;
  }

  start() {
    if (!this.stopped) return;
    this.stopped = false;
    if (!this.config.rabbitmqUrl) {
      this.logger?.warn?.('Lead outbox is retaining events until RABBITMQ_URL is configured');
      return;
    }
    this.timer = setInterval(() => {
      this.tick().catch(error =>
        this.logger?.error?.({ err: error }, 'Lead outbox tick failed'));
    }, this.config.outboxPollMs);
    this.timer.unref?.();
    this.tick().catch(error =>
      this.logger?.error?.({ err: error }, 'Lead outbox startup failed'));
  }

  async stop() {
    this.stopped = true;
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
    if (this.ticking) await this.ticking.catch(() => {});
    await this.disconnect();
  }
}

module.exports = { LeadOutboxPublisher, QUEUE, EXCHANGE, ROUTING_KEY };
