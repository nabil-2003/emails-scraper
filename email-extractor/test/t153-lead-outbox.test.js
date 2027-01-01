'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { spawn } = require('node:child_process');
const { once } = require('node:events');
const net = require('node:net');
const path = require('node:path');
const { Pool } = require('pg');
const amqp = require('amqplib');
const { EmailExtractorRepository, runMigrations } = require('../src/repository');
const { LeadOutboxPublisher, QUEUE, EXCHANGE, ROUTING_KEY } = require('../src/lead-outbox');

const enabled = process.env.T153_ISOLATED_DATABASE === '1'
  && process.env.T153_ISOLATED_RABBITMQ === '1'
  && Boolean(process.env.DATABASE_URL) && Boolean(process.env.RABBITMQ_URL);
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));

async function until(check, label, timeoutMs = 10000) {
  const started = Date.now();
  while (Date.now() - started < timeoutMs) {
    const value = await check();
    if (value) return value;
    await sleep(40);
  }
  throw new Error(`Timed out waiting for ${label}`);
}

test('M07 transactional lead outbox and RabbitMQ confirmation/recovery',
  { skip: !enabled, timeout: 30000 }, async t => {
    const pool = new Pool({ connectionString: process.env.DATABASE_URL, max: 5 });
    const repo = new EmailExtractorRepository(pool);
    const broker = await amqp.connect(process.env.RABBITMQ_URL);
    const consumer = await broker.createChannel();
    await consumer.assertQueue(QUEUE, { durable: true });
    const [businessId, websiteId, emailId, jobId] =
      Array.from({ length: 4 }, () => randomUUID());
    const config = {
      rabbitmqUrl: process.env.RABBITMQ_URL,
      outboxPollMs: 100,
      outboxBatchSize: 100,
      outboxLeaseSeconds: 2,
      outboxConfirmTimeoutMs: 1000
    };
    let publisher;
    let serviceProcess;
    const events = async () => (await pool.query(
      `SELECT * FROM email_extractor.lead_outbox
       WHERE business_id = $1 ORDER BY event_sequence`, [businessId])).rows;
    const drain = async () => {
      const messages = [];
      for (;;) {
        const message = await consumer.get(QUEUE, { noAck: false });
        if (!message) break;
        messages.push({ id: message.properties.messageId,
          envelope: JSON.parse(message.content.toString()) });
        consumer.ack(message);
      }
      return messages;
    };
    try {
      await runMigrations(pool);
      await pool.query(
        `INSERT INTO deduplication.businesses
         (business_id,canonical_name,normalized_name,status)
         VALUES ($1,'T153 business','t153 business','active')`, [businessId]);
      await pool.query(
        `INSERT INTO email_extractor.jobs(job_id,mode,batch_size,status)
         VALUES ($1,'backfill',100,'running')`, [jobId]);
      await pool.query(
        `INSERT INTO email_extractor.emails
         (email_id,normalized_email,local_part,domain,validation_status)
         VALUES ($1,$2,'contact','example.test','domain_valid')`,
        [emailId, `contact-${emailId}@example.test`]);

      await t.test('new eligible lead is durable', async () => {
        await pool.query(
          `INSERT INTO email_extractor.business_emails
           (business_id,email_id,website_id,status,quality_score,last_job_id)
           VALUES ($1,$2,$3,'confirmed',50,$4)`,
          [businessId, emailId, websiteId, jobId]);
        const rows = await events();
        assert.equal(rows.length, 1);
        assert.equal(rows[0].change_kind, 'created');
        assert.equal(rows[0].eligible, true);
        assert.equal(rows[0].schema_version, 1);
        assert.equal(rows[0].job_id, jobId);
      });

      await t.test('association and quality changes emit material updates', async () => {
        const score = () => repo.updateJobQualityBatch(
          new Map([[emailId, 70]]), new Map(),
          new Map([[emailId, {
            businessId, emailId, score: 60, associationScore: 0
          }]])
        );
        await score();
        assert.deepEqual((await events()).map(row => row.change_kind),
          ['created', 'updated', 'updated']);
        const before = await pool.query(
          `SELECT updated_at FROM email_extractor.business_emails
           WHERE business_id=$1 AND email_id=$2`, [businessId, emailId]);
        await score();
        const after = await pool.query(
          `SELECT updated_at FROM email_extractor.business_emails
           WHERE business_id=$1 AND email_id=$2`, [businessId, emailId]);
        assert.equal(after.rows[0].updated_at.getTime(), before.rows[0].updated_at.getTime());
        assert.equal((await events()).length, 3);
      });

      await t.test('unchanged observation and timestamp writes emit no duplicate', async () => {
        const before = (await events()).length;
        const repeatedJobId = randomUUID();
        await pool.query(
          `INSERT INTO email_extractor.jobs(job_id,mode,batch_size,status)
           VALUES ($1,'backfill',100,'running')`, [repeatedJobId]);
        for (let n = 0; n < 2; n++) {
          await pool.query(
            `INSERT INTO email_extractor.email_observations
               (observation_id,email_id,job_id,website_id,source_url,original_value,extraction_method)
             VALUES ($1,$2,$3,$4,'https://example.test/contact','contact@example.test','mailto')
             ON CONFLICT (job_id,website_id,source_url,email_id,extraction_method) DO NOTHING`,
            [randomUUID(), emailId, jobId, websiteId]);
        }
        await pool.query(
          `UPDATE email_extractor.business_emails SET updated_at=NOW(),
             observation_count=observation_count+1, last_job_id=$3
           WHERE business_id=$1 AND email_id=$2`, [businessId, emailId, repeatedJobId]);
        await repo.upsertBusinessEmail({
          businessId, emailId, websiteId, status: 'confirmed',
          associationScore: 0, qualityScore: 60, observationCount: 0,
          lastJobId: jobId
        });
        assert.equal((await events()).length, before);
      });

      await t.test('validation and association eligibility transitions', async () => {
        await pool.query(
          `UPDATE email_extractor.emails SET validation_status='pending' WHERE email_id=$1`, [emailId]);
        await pool.query(
          `UPDATE email_extractor.emails SET validation_status='domain_valid' WHERE email_id=$1`, [emailId]);
        await pool.query(
          `UPDATE email_extractor.business_emails SET status='uncertain'
           WHERE business_id=$1 AND email_id=$2`, [businessId, emailId]);
        await pool.query(
          `UPDATE email_extractor.business_emails SET status='likely'
           WHERE business_id=$1 AND email_id=$2`, [businessId, emailId]);
        assert.deepEqual((await events()).slice(-4).map(row => [row.change_kind, row.eligible]),
          [['removed', false], ['created', true], ['removed', false], ['created', true]]);
      });

      await t.test('concurrent validation and association insertion cannot lose eligibility', async () => {
        const raceBusiness = randomUUID();
        const raceEmail = randomUUID();
        await pool.query(
          `INSERT INTO deduplication.businesses
           (business_id,canonical_name,normalized_name,status)
           VALUES ($1,'T153 race business','t153 race business','active')`, [raceBusiness]);
        await pool.query(
          `INSERT INTO email_extractor.emails
           (email_id,normalized_email,local_part,domain,validation_status)
           VALUES ($1,$2,'race','example.test','pending')`,
          [raceEmail, `race-${raceEmail}@example.test`]);
        const validator = await pool.connect();
        const association = await pool.connect();
        try {
          await validator.query('BEGIN');
          await validator.query(
            `UPDATE email_extractor.emails SET validation_status='domain_valid'
             WHERE email_id=$1`, [raceEmail]);
          await association.query('BEGIN');
          const insertion = association.query(
            `INSERT INTO email_extractor.business_emails
             (business_id,email_id,status,quality_score)
             VALUES ($1,$2,'confirmed',50)`, [raceBusiness, raceEmail]);
          await sleep(50);
          await validator.query('COMMIT');
          await insertion;
          await association.query('COMMIT');
        } finally {
          await validator.query('ROLLBACK').catch(() => {});
          await association.query('ROLLBACK').catch(() => {});
          validator.release();
          association.release();
        }
        const emitted = await pool.query(
          `SELECT change_kind, eligible FROM email_extractor.lead_outbox
           WHERE business_id=$1 AND email_id=$2`, [raceBusiness, raceEmail]);
        assert.deepEqual(emitted.rows, [{ change_kind: 'created', eligible: true }]);
      });

      await t.test('rollback removes both lead change and event', async () => {
        const before = (await events()).length;
        const client = await pool.connect();
        try {
          await client.query('BEGIN');
          await client.query(
            `UPDATE email_extractor.business_emails SET quality_score=80
             WHERE business_id=$1 AND email_id=$2`, [businessId, emailId]);
          assert.equal((await client.query(
            'SELECT COUNT(*)::int AS count FROM email_extractor.lead_outbox WHERE business_id=$1',
            [businessId])).rows[0].count, before + 1);
          await client.query('ROLLBACK');
        } finally {
          client.release();
        }
        assert.equal((await events()).length, before);
        assert.equal((await pool.query(
          `SELECT quality_score FROM email_extractor.business_emails
           WHERE business_id=$1 AND email_id=$2`, [businessId, emailId])).rows[0].quality_score, 60);
      });

      await t.test('broker outage recovers and confirms pending events', async () => {
        publisher = new LeadOutboxPublisher({
          repository: repo, config: { ...config, rabbitmqUrl: 'amqp://127.0.0.1:1' }
        });
        publisher.start();
        await until(() => publisher.connectFailures > 0, 'initial broker failure');
        await pool.query(
          `UPDATE email_extractor.business_emails SET quality_score=quality_score+1
           WHERE business_id=$1 AND email_id=$2`, [businessId, emailId]);
        assert.ok((await events()).every(row => row.published_at === null));
        publisher.config.rabbitmqUrl = process.env.RABBITMQ_URL;
        publisher.nextConnectAt = 0;
        await publisher.tick();
        await until(async () => (await events()).every(row => row.published_at),
          'confirmed publication');
        const delivered = await drain();
        assert.ok(delivered.some(row => row.envelope.businessId === businessId));
        assert.ok(delivered.every(row => row.id === row.envelope.eventId));
        assert.ok(delivered.every(row => row.envelope.schemaVersion === 1 &&
          row.envelope.associationKey === `${row.envelope.businessId}:${row.envelope.emailId}`));
        const [firstEvent] = await events();
        const created = delivered.find(row => row.id === firstEvent.event_id);
        assert.equal(created.envelope.emailId, emailId);
        assert.equal(created.envelope.websiteId, websiteId);
        assert.equal(created.envelope.jobId, jobId);
        const bound = await consumer.checkExchange(EXCHANGE);
        assert.ok(bound);
        assert.equal(ROUTING_KEY, 'lead.changed');
        await publisher.stop();
        publisher = null;
      });

      await t.test('new publisher recovers pending outbox after restart', async () => {
        await pool.query(
          `UPDATE email_extractor.business_emails SET quality_score=quality_score+1
           WHERE business_id=$1 AND email_id=$2`, [businessId, emailId]);
        const pending = (await events()).at(-1);
        assert.equal(pending.published_at, null);
        publisher = new LeadOutboxPublisher({ repository: repo, config });
        publisher.start();
        await until(async () => (await events()).at(-1).published_at, 'restart publication');
        assert.ok((await drain()).some(row => row.id === pending.event_id));
        await publisher.stop();
        publisher = null;
      });

      await t.test('unexpected M07 process termination recovers pending event', async () => {
        await pool.query(
          `UPDATE email_extractor.business_emails SET quality_score=quality_score+1
           WHERE business_id=$1 AND email_id=$2`, [businessId, emailId]);
        const pending = (await events()).at(-1);
        const port = await new Promise((resolve, reject) => {
          const socket = net.createServer();
          socket.once('error', reject);
          socket.listen(0, '127.0.0.1', () => {
            const chosen = socket.address().port;
            socket.close(() => resolve(chosen));
          });
        });
        const launch = rabbitmqUrl => {
          const child = spawn(process.execPath,
            [path.join(__dirname, '../src/server.js')], {
              env: { ...process.env, RABBITMQ_URL: rabbitmqUrl,
                EXTRACTOR_PORT: String(port), EXTRACTOR_BROWSER_FALLBACK: 'false' },
              stdio: 'ignore'
            });
          serviceProcess = child;
          return child;
        };
        const healthy = () => until(async () => {
          try { return (await fetch(`http://127.0.0.1:${port}/health`)).ok; }
          catch { return false; }
        }, 'M07 process health');
        const unavailable = launch('amqp://127.0.0.1:1');
        await healthy();
        await sleep(200);
        assert.equal((await events()).at(-1).published_at, null);
        unavailable.kill('SIGKILL');
        await once(unavailable, 'exit');
        serviceProcess = null;
        const recovered = launch(process.env.RABBITMQ_URL);
        await healthy();
        await until(async () => (await events()).at(-1).published_at,
          'M07 process restart publication');
        assert.ok((await drain()).some(row => row.id === pending.event_id));
        recovered.kill('SIGTERM');
        await once(recovered, 'exit');
        serviceProcess = null;
      });

      await t.test('concurrent updates and ambiguous confirm retain idempotent event ID', async () => {
        const before = (await events()).length;
        await Promise.all([0, 1].map(() => pool.query(
          `UPDATE email_extractor.business_emails SET quality_score=quality_score+1
           WHERE business_id=$1 AND email_id=$2`, [businessId, emailId])));
        assert.equal((await events()).length, before + 2);
        const target = (await events()).at(-1);
        let loseAck = true;
        const ambiguousRepo = {
          claimLeadEvents: (...args) => repo.claimLeadEvents(...args),
          markLeadEventPublished: async (...args) => {
            if (loseAck && args[0] === target.event_id) {
              loseAck = false;
              return false;
            }
            return repo.markLeadEventPublished(...args);
          },
          retryLeadEvent: (...args) => repo.retryLeadEvent(...args)
        };
        publisher = new LeadOutboxPublisher({ repository: ambiguousRepo, config });
        publisher.start();
        await until(async () => (await events()).at(-1).attempts === 1, 'ambiguous confirmation');
        await publisher.stop();
        publisher = null;
        await sleep(1100);
        publisher = new LeadOutboxPublisher({ repository: repo, config });
        publisher.start();
        await until(async () => (await events()).at(-1).published_at, 'duplicate recovery');
        const delivered = await drain();
        const duplicate = delivered.filter(row => row.id === target.event_id);
        assert.equal(duplicate.length, 2);
        assert.equal(new Set(duplicate.map(row => row.envelope.eventId)).size, 1);
        await publisher.stop();
        publisher = null;
      });

      await t.test('one confirmed event reaches independently bound downstream queues', async () => {
        const shadowQueue = `t153.shadow.${randomUUID()}`;
        await consumer.assertQueue(shadowQueue, { durable: true });
        await consumer.bindQueue(shadowQueue, EXCHANGE, ROUTING_KEY);
        try {
          await pool.query(
            `UPDATE email_extractor.business_emails SET quality_score=quality_score+1
             WHERE business_id=$1 AND email_id=$2`, [businessId, emailId]);
          const target = (await events()).at(-1);
          publisher = new LeadOutboxPublisher({ repository: repo, config });
          publisher.start();
          await until(async () => (await events()).at(-1).published_at,
            'confirmed fanout publication');
          const primary = await drain();
          const shadow = await until(async () => consumer.get(shadowQueue, { noAck: false }),
            'shadow queue delivery');
          assert.ok(primary.some(row => row.id === target.event_id));
          assert.equal(shadow.properties.messageId, target.event_id);
          consumer.ack(shadow);
          await publisher.stop();
          publisher = null;
        } finally {
          await consumer.deleteQueue(shadowQueue).catch(() => {});
        }
      });

      await t.test('measure publication overhead on equivalent eligible lead sets', async () => {
        const groupSize = 100;
        const createGroup = async label => {
          const created = await pool.query(
            `INSERT INTO deduplication.businesses
               (business_id, canonical_name, normalized_name, status)
             SELECT gen_random_uuid(), $1 || '-' || n, $1 || '-' || n, 'active'
             FROM generate_series(1, $2::int) AS n RETURNING business_id`,
            [`t153-${label}-${randomUUID()}`, groupSize]);
          const ids = created.rows.map(row => row.business_id);
          await pool.query(
            `INSERT INTO email_extractor.business_emails
               (business_id, email_id, status, quality_score, last_job_id)
             SELECT business_id, $1, 'confirmed', 50, $3
             FROM unnest($2::uuid[]) AS business_id`, [emailId, ids, jobId]);
          return ids;
        };
        const baselineIds = await createGroup('baseline');
        const eventIds = await createGroup('events');
        const updatePlan = async ids => {
          const result = await pool.query(
            `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)
             UPDATE email_extractor.business_emails
             SET quality_score = quality_score + 1
             WHERE business_id = ANY($1::uuid[]) AND email_id = $2`,
            [ids, emailId]);
          const plan = result.rows[0]['QUERY PLAN'][0];
          return { executionMs: plan['Execution Time'],
            sharedHits: plan.Plan['Shared Hit Blocks'],
            triggerMs: (plan.Triggers || []).reduce((total, item) => total + item.Time, 0) };
        };
        const baseline = [];
        const withEvents = [];
        for (let round = 0; round < 2; round++) {
          await pool.query(`ALTER TABLE email_extractor.business_emails
            DISABLE TRIGGER email_extractor_business_email_lead_event`);
          try { baseline.push(await updatePlan(baselineIds)); }
          finally {
            await pool.query(`ALTER TABLE email_extractor.business_emails
              ENABLE TRIGGER email_extractor_business_email_lead_event`);
          }
          withEvents.push(await updatePlan(eventIds));
        }
        const emitted = await pool.query(
          `SELECT COUNT(*)::int AS count FROM email_extractor.lead_outbox
           WHERE business_id = ANY($1::uuid[]) AND change_kind = 'updated'`, [eventIds]);
        assert.equal(emitted.rows[0].count, groupSize * 2);
        t.diagnostic(JSON.stringify({ groupSize, rounds: 2, baseline, withEvents,
          addedEvents: emitted.rows[0].count }));
      });

      await t.test('bounded confirm batches drain durable backlog', async () => {
        const pending = async () => (await pool.query(
          `SELECT COUNT(*)::int AS count FROM email_extractor.lead_outbox
           WHERE published_at IS NULL`)).rows[0].count;
        const before = await pending();
        assert.ok(before >= 200);
        const started = performance.now();
        publisher = new LeadOutboxPublisher({ repository: repo, config });
        publisher.start();
        await until(async () => (await pending()) === 0, 'batch publication', 15000);
        const elapsedMs = performance.now() - started;
        await publisher.stop();
        publisher = null;
        t.diagnostic(JSON.stringify({ publishedEvents: before,
          elapsedMs: Number(elapsedMs.toFixed(1)),
          eventsPerSecond: Number((before * 1000 / elapsedMs).toFixed(1)) }));
      });
    } finally {
      if (serviceProcess && serviceProcess.exitCode === null) {
        serviceProcess.kill('SIGKILL');
        await once(serviceProcess, 'exit').catch(() => {});
      }
      await publisher?.stop().catch(() => {});
      await consumer.close().catch(() => {});
      await broker.close().catch(() => {});
      await pool.end();
    }
  });
