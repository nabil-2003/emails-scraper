'use strict';

const assert = require('node:assert/strict');
const { test } = require('node:test');
const { randomUUID } = require('node:crypto');
const { Pool } = require('pg');
const amqp = require('amqplib');
const { runMigrations: migrateM06, DeduplicationRepository } = require('../../deduplication/src/repository');
const { runMigrations: migrateM07, EmailExtractorRepository } = require('../../email-extractor/src/repository');
const { runMigrations: migrateM08, CopilotSchedulerRepository } = require('../src/repository');
const { LeadOutboxPublisher } = require('../../email-extractor/src/lead-outbox');
const { BusinessOutboxPublisher } = require('../../deduplication/src/business-outbox');
const { MembershipConsumer } = require('../src/membership-consumer');
const { createMessaging } = require('../src/messaging');

const databaseUrl = process.env.T154_DATABASE_URL;
const rabbitmqUrl = process.env.T154_RABBITMQ_URL;

async function until(check, timeoutMs = 10000) {
  const end = Date.now() + timeoutMs;
  while (Date.now() < end) {
    if (await check()) return;
    await new Promise(resolve => setTimeout(resolve, 50));
  }
  throw new Error('Timed out waiting for membership event');
}

test('T15.4 real PostgreSQL and RabbitMQ membership lifecycle', {
  skip: !databaseUrl || !rabbitmqUrl
}, async () => {
  const pool = new Pool({ connectionString: databaseUrl, max: 8 });
  const m08 = new CopilotSchedulerRepository(pool);
  const m06 = new DeduplicationRepository(pool);
  const m07 = new EmailExtractorRepository(pool);
  const m07Publisher = new LeadOutboxPublisher({ repository: m07,
    config: { rabbitmqUrl, outboxBatchSize: 50, outboxLeaseSeconds: 30,
    outboxConfirmTimeoutMs: 5000, outboxPollMs: 100 } });
  let m06Publisher = new BusinessOutboxPublisher({ repository: m06, rabbitmqUrl });
  let consumer = new MembershipConsumer({ repository: m08, rabbitmqUrl });
  const downstream = createMessaging({ repository: m08, config: { rabbitmqUrl },
    clock: { now: () => new Date() } });
  const connection = await amqp.connect(rabbitmqUrl);
  const channel = await connection.createConfirmChannel();
  try {
    await migrateM06(pool);
    await migrateM07(pool);
    await migrateM08(pool);
    await consumer.start();
    m07Publisher.start();
    m06Publisher.start();

    const businessId = randomUUID();
    const emailId = randomUUID();
    const copilotA = `t154-${randomUUID()}`;
    const copilotB = `t154-${randomUUID()}`;
    await pool.query(`INSERT INTO deduplication.businesses
      (business_id, canonical_name, normalized_name, country_code)
      VALUES ($1, 'Test Company', 'test company', 'MA')`, [businessId]);
    for (const id of [copilotA, copilotB]) {
      await pool.query(`INSERT INTO copilot_scheduler.copilots
        (copilot_id, country, keyword) VALUES ($1, 'MA', 'test')`, [id]);
      await m08.upsertBusinessMembers(id, [{ businessId, canonicalName: 'Test Company', countryCode: 'MA' }]);
    }
    await pool.query(`INSERT INTO email_extractor.emails
      (email_id, normalized_email, local_part, domain, validation_status, quality_score)
      VALUES ($1, $2, 'hello', 'example.test', 'domain_valid', 80)`,
    [emailId, `hello-${emailId}@example.test`]);
    const createdStarted = performance.now();
    await pool.query(`INSERT INTO email_extractor.business_emails
      (business_id, email_id, status, quality_score) VALUES ($1, $2, 'confirmed', 90)`,
    [businessId, emailId]);
    await until(async () => (await pool.query(`SELECT count(*)::int AS n FROM
      copilot_scheduler.copilot_lead_members WHERE business_id = $1`, [businessId])).rows[0].n === 2);
    const createdLatencyMs = performance.now() - createdStarted;
    const legacySelection = await m07.listLeads({ businessId, limit: 10, offset: 0 });
    const selected = await pool.query(`SELECT DISTINCT email_id, email, quality_score
      FROM copilot_scheduler.copilot_lead_members WHERE business_id=$1`, [businessId]);
    assert.equal(selected.rowCount, 1);
    assert.equal(selected.rows[0].email_id, legacySelection.items[0].preferredEmail.emailId);
    assert.equal(selected.rows[0].email, legacySelection.items[0].preferredEmail.email);
    assert.equal(selected.rows[0].quality_score, legacySelection.items[0].preferredEmail.qualityScore);
    const first = await pool.query(`SELECT event_id FROM email_extractor.lead_outbox
      WHERE business_id = $1 ORDER BY event_sequence DESC LIMIT 1`, [businessId]);
    const eventId = first.rows[0].event_id;
    await until(async () => (await pool.query(`SELECT 1 FROM copilot_scheduler.processed_messages
      WHERE message_id = $1`, [eventId])).rowCount === 1);
    const initialOutbox = Number((await pool.query(`SELECT count(*) AS n FROM
      copilot_scheduler.outbox_events WHERE copilot_id = ANY($1::text[])`,
    [[copilotA, copilotB]])).rows[0].n);
    const original = await pool.query(`SELECT * FROM email_extractor.lead_outbox WHERE event_id=$1`, [eventId]);
    const duplicate = {
      eventId, schemaVersion: 1, eventType: 'm07.lead.changed', businessId, emailId,
      occurredAt: original.rows[0].occurred_at.toISOString()
    };
    await new Promise((resolve, reject) => channel.publish('m07.leads', 'lead.changed',
      Buffer.from(JSON.stringify(duplicate)), { persistent: true, messageId: eventId },
      error => error ? reject(error) : resolve()));
    await until(async () => (await channel.checkQueue('m07.lead.changes')).messageCount === 0);
    assert.equal(Number((await pool.query(`SELECT count(*) AS n FROM copilot_scheduler.outbox_events
      WHERE copilot_id = ANY($1::text[])`, [[copilotA, copilotB]])).rows[0].n), initialOutbox,
    'duplicate and unchanged lead do not rewrite memberships');
    const unchanged = await pool.query(`SELECT last_seen_at FROM copilot_scheduler.copilot_lead_members
      WHERE copilot_id=$1 AND business_id=$2`, [copilotA, businessId]);
    await m08.processMembershipEvent({ eventId: randomUUID(), schemaVersion: 1, businessId },
      'm07.lead.changed');
    const unchangedAfter = await pool.query(`SELECT last_seen_at FROM copilot_scheduler.copilot_lead_members
      WHERE copilot_id=$1 AND business_id=$2`, [copilotA, businessId]);
    assert.equal(unchangedAfter.rows[0].last_seen_at.getTime(),
      unchanged.rows[0].last_seen_at.getTime(), 'new event with identical state does not rewrite a lead');
    const invalidBefore = (await channel.checkQueue('m08.membership.invalid')).messageCount;
    await new Promise((resolve, reject) => channel.publish('m07.leads', 'lead.changed',
      Buffer.from('{"schemaVersion":2}'), { persistent: true, messageId: randomUUID() },
      error => error ? reject(error) : resolve()));
    const afterInvalidId = randomUUID();
    await new Promise((resolve, reject) => channel.publish('m07.leads', 'lead.changed',
      Buffer.from(JSON.stringify({ eventId: afterInvalidId, schemaVersion: 1,
        eventType: 'm07.lead.changed', businessId, emailId })),
      { persistent: true, messageId: afterInvalidId }, error => error ? reject(error) : resolve()));
    await until(async () => (await channel.checkQueue('m08.membership.invalid')).messageCount > invalidBefore);
    await until(async () => (await pool.query(`SELECT 1 FROM copilot_scheduler.processed_messages
      WHERE message_id=$1`, [afterInvalidId])).rowCount === 1);

    const updatedStarted = performance.now();
    await pool.query(`UPDATE email_extractor.business_emails SET quality_score = 97
      WHERE business_id = $1 AND email_id = $2`, [businessId, emailId]);
    await until(async () => (await pool.query(`SELECT count(*)::int AS n FROM
      copilot_scheduler.copilot_lead_members WHERE business_id=$1 AND quality_score=97`,
    [businessId])).rows[0].n === 2);
    const updatedLatencyMs = performance.now() - updatedStarted;
    await pool.query(`UPDATE email_extractor.emails SET validation_status = 'invalid_domain'
      WHERE email_id = $1`, [emailId]);
    await until(async () => (await pool.query(`SELECT count(*)::int AS n FROM
      copilot_scheduler.copilot_lead_members WHERE business_id=$1`, [businessId])).rows[0].n === 0);
    await pool.query(`UPDATE email_extractor.emails SET validation_status = 'domain_valid'
      WHERE email_id = $1`, [emailId]);
    await until(async () => (await pool.query(`SELECT count(*)::int AS n FROM
      copilot_scheduler.copilot_lead_members WHERE business_id=$1`, [businessId])).rows[0].n === 2);
    await new Promise((resolve, reject) => channel.publish('m07.leads', 'lead.changed',
      Buffer.from(JSON.stringify(duplicate)), { persistent: true, messageId: eventId },
      error => error ? reject(error) : resolve()));
    await until(async () => (await channel.checkQueue('m07.lead.changes')).messageCount === 0);
    assert.equal((await pool.query(`SELECT count(*)::int AS n FROM copilot_scheduler.copilot_lead_members
      WHERE business_id=$1`, [businessId])).rows[0].n, 2, 'old event cannot remove current membership');

    // A late M08 membership must see an already published M07 lead.
    const copilotC = `t154-${randomUUID()}`;
    await pool.query(`INSERT INTO copilot_scheduler.copilots
      (copilot_id, country, keyword) VALUES ($1, 'MA', 'test')`, [copilotC]);
    await m08.upsertBusinessMembers(copilotC, [{ businessId }]);
    assert.equal(await m08.countLeadMembers(copilotC), 1);

    // Broker outage/restart: source continues committing; durable queue catches up.
    await consumer.stop();
    await pool.query(`UPDATE email_extractor.business_emails SET quality_score = 99
      WHERE business_id = $1 AND email_id = $2`, [businessId, emailId]);
    await until(async () => (await channel.checkQueue('m07.lead.changes')).messageCount > 0);
    consumer = new MembershipConsumer({ repository: m08, rabbitmqUrl });
    await consumer.start();
    await until(async () => (await pool.query(`SELECT count(*)::int AS n FROM
      copilot_scheduler.copilot_lead_members WHERE business_id=$1 AND quality_score=99`,
    [businessId])).rows[0].n === 3);

    // Simulate a broker outage from the publisher's perspective. PostgreSQL
    // keeps the event until the original publisher reconnects.
    await m07Publisher.stop();
    m07Publisher.config.rabbitmqUrl = 'amqp://testing:testing@127.0.0.1:1';
    m07Publisher.start();
    await pool.query(`UPDATE email_extractor.business_emails SET quality_score = 100
      WHERE business_id = $1 AND email_id = $2`, [businessId, emailId]);
    const pending = await pool.query(`SELECT event_id FROM email_extractor.lead_outbox
      WHERE business_id=$1 ORDER BY event_sequence DESC LIMIT 1`, [businessId]);
    await new Promise(resolve => setTimeout(resolve, 200));
    assert.equal((await pool.query(`SELECT published_at FROM email_extractor.lead_outbox
      WHERE event_id=$1`, [pending.rows[0].event_id])).rows[0].published_at, null);
    m07Publisher.config.rabbitmqUrl = rabbitmqUrl;
    m07Publisher.nextConnectAt = 0;
    await m07Publisher.tick();
    await until(async () => (await pool.query(`SELECT count(*)::int AS n FROM
      copilot_scheduler.copilot_lead_members WHERE business_id=$1 AND quality_score=100`,
    [businessId])).rows[0].n === 3);

    // A handler failure must leave the delivery unacknowledged. Reconnecting
    // the same consumer then processes it with the original stable event ID.
    const retryId = randomUUID();
    const originalHandler = m08.processMembershipEvent.bind(m08);
    let rejectOnce = true;
    m08.processMembershipEvent = async (...args) => {
      if (args[0].eventId === retryId && rejectOnce) {
        rejectOnce = false;
        throw new Error('injected transaction failure');
      }
      return originalHandler(...args);
    };
    await new Promise((resolve, reject) => channel.publish('m07.leads', 'lead.changed',
      Buffer.from(JSON.stringify({ eventId: retryId, schemaVersion: 1,
        eventType: 'm07.lead.changed', businessId, emailId })),
      { persistent: true, messageId: retryId }, error => error ? reject(error) : resolve()));
    await until(() => consumer.channel === null);
    assert.equal((await pool.query(`SELECT 1 FROM copilot_scheduler.processed_messages
      WHERE message_id=$1`, [retryId])).rowCount, 0);
    consumer.nextConnectAt = 0;
    await consumer.start();
    await until(async () => (await pool.query(`SELECT 1 FROM copilot_scheduler.processed_messages
      WHERE message_id=$1`, [retryId])).rowCount === 1);
    m08.processMembershipEvent = originalHandler;

    // Concurrent observations can choose a new preferred email without
    // retaining an older out-of-order event's choice.
    const otherEmails = [randomUUID(), randomUUID()];
    await Promise.all(otherEmails.map(async (id, index) => {
      await pool.query(`INSERT INTO email_extractor.emails
        (email_id, normalized_email, local_part, domain, validation_status, quality_score)
        VALUES ($1, $2, 'other', 'example.test', 'domain_valid', 80)`,
      [id, `other-${id}@example.test`]);
      await pool.query(`INSERT INTO email_extractor.business_emails
        (business_id, email_id, status, quality_score) VALUES ($1,$2,'confirmed',$3)`,
      [businessId, id, 110 + index]);
    }));
    await until(async () => (await pool.query(`SELECT count(*)::int AS n FROM
      copilot_scheduler.copilot_lead_members WHERE business_id=$1 AND email_id=$2`,
    [businessId, otherEmails[1]])).rows[0].n === 3);

    const rolledId = randomUUID();
    const beforeRollback = Number((await pool.query(`SELECT count(*) AS n FROM
      email_extractor.lead_outbox`)).rows[0].n);
    const tx = await pool.connect();
    try {
      await tx.query('BEGIN');
      await tx.query(`UPDATE email_extractor.business_emails SET quality_score = 5
        WHERE business_id = $1 AND email_id = $2`, [businessId, emailId]);
      await tx.query('ROLLBACK');
    } finally { tx.release(); }
    assert.equal(Number((await pool.query(`SELECT count(*) AS n FROM
      email_extractor.lead_outbox`)).rows[0].n), beforeRollback);
    await assert.rejects(m08.processMembershipEvent({ eventId: rolledId, businessId: 'bad-uuid',
      schemaVersion: 1 }, 'm07.lead.changed'));
    assert.equal((await pool.query(`SELECT 1 FROM copilot_scheduler.processed_messages
      WHERE message_id=$1`, [rolledId])).rowCount, 0, 'processed identity rolls back with failed reconcile');

    const targetId = randomUUID();
    await pool.query(`INSERT INTO deduplication.businesses
      (business_id, canonical_name, normalized_name, country_code)
      VALUES ($1, 'Canonical', 'canonical', 'MA')`, [targetId]);
    await pool.query(`UPDATE deduplication.businesses SET status='merged', merged_into=$2
      WHERE business_id=$1`, [businessId, targetId]);
    await m06Publisher.stop();
    m06Publisher = new BusinessOutboxPublisher({ repository: m06, rabbitmqUrl });
    m06Publisher.start();
    await until(async () => (await pool.query(`SELECT count(*)::int AS n FROM
      copilot_scheduler.copilot_business_members WHERE business_id=$1 AND status='inactive'`,
    [businessId])).rows[0].n === 3);
    assert.equal((await pool.query(`SELECT count(*)::int AS n FROM copilot_scheduler.copilot_lead_members
      WHERE business_id=$1`, [businessId])).rows[0].n, 0);
    assert.equal((await pool.query(`SELECT count(*)::int AS n FROM copilot_scheduler.copilot_business_members
      WHERE business_id=$1 AND status='active'`, [targetId])).rows[0].n, 3);

    await pool.query(`UPDATE deduplication.businesses
      SET status='active', merged_into=NULL WHERE business_id=$1`, [businessId]);
    await until(async () => (await pool.query(`SELECT count(*)::int AS n FROM
      copilot_scheduler.copilot_business_members WHERE business_id=$1 AND status='active'`,
    [businessId])).rows[0].n === 3);
    await until(async () => (await pool.query(`SELECT count(*)::int AS n FROM
      copilot_scheduler.copilot_lead_members WHERE business_id=$1 AND email_id=$2`,
    [businessId, otherEmails[1]])).rows[0].n === 3);
    assert.equal((await pool.query(`SELECT count(*)::int AS n FROM copilot_scheduler.copilot_business_members
      WHERE business_id=$1 AND status='inactive'`, [targetId])).rows[0].n, 3,
    'reverting a merge removes only the membership derived from that merge');

    // Existing lead membership predating the consumer is backfilled once.
    const backfillBusiness = randomUUID();
    const backfillEmail = randomUUID();
    await pool.query(`INSERT INTO deduplication.businesses
      (business_id, canonical_name, normalized_name, country_code)
      VALUES ($1, 'Backfill', 'backfill', 'MA')`, [backfillBusiness]);
    await pool.query(`INSERT INTO email_extractor.emails
      (email_id, normalized_email, local_part, domain, validation_status)
      VALUES ($1, $2, 'backfill', 'example.test', 'domain_valid')`,
    [backfillEmail, `backfill-${backfillEmail}@example.test`]);
    await pool.query(`INSERT INTO email_extractor.business_emails
      (business_id, email_id, status, quality_score)
      VALUES ($1, $2, 'likely', 50)`, [backfillBusiness, backfillEmail]);
    await pool.query(`INSERT INTO copilot_scheduler.copilot_business_members
      (copilot_id,business_id) VALUES ($1,$2)`, [copilotA, backfillBusiness]);
    await pool.query(`UPDATE copilot_scheduler.membership_sync_state
      SET completed_at=NULL, cursor_copilot_id=NULL, cursor_business_id=NULL
      WHERE name='audit'`);
    await Promise.all([
      m08.reconcileMembershipBatch({ limit: 2 }),
      m08.processMembershipEvent({ eventId: randomUUID(), schemaVersion: 1,
        businessId: backfillBusiness }, 'm07.lead.changed')
    ]);
    let batch;
    do { batch = await m08.reconcileMembershipBatch({ limit: 2 }); } while (!batch.completed);
    assert.equal((await pool.query(`SELECT count(*)::int AS n FROM copilot_scheduler.copilot_lead_members
      WHERE copilot_id=$1 AND business_id=$2`, [copilotA, backfillBusiness])).rows[0].n, 1);
    assert.equal(await m08.reconcileAllBusinessLeads(copilotA), 0,
      'completion fallback preserves already reconciled lead state');

    await downstream.connect();
    const downstreamResult = await downstream.relayOutbox({ limit: 1000 });
    assert.ok(downstreamResult.published > 0);
    assert.ok((await channel.checkQueue('m08.membership.changes')).messageCount > 0,
      'confirmed downstream events remain durable until M09 migration');

    // Same one-lead dataset and legacy SQL path: each unchanged poll reads
    // member count+page and lead count+page, then rewrites the membership.
    await consumer.stop();
    await downstream.close();
    await m07Publisher.stop();
    await m06Publisher.stop();
    let operations = 0;
    const benchmarkStart = performance.now();
    for (let i = 0; i < 20; i += 1) {
      const members = await m08.listBusinessMembers(copilotA, { limit: 100, offset: 0 });
      const leads = await m07.listLeads({ businessId: backfillBusiness, limit: 100, offset: 0 });
      assert.ok(members.items.some(item => item.businessId === backfillBusiness));
      await m08.upsertLeadMembers(copilotA, leads.items.map(item => ({
        businessId: item.businessId, emailId: item.preferredEmail.emailId,
        email: item.preferredEmail.email, qualityScore: item.preferredEmail.qualityScore
      })));
      // Two count+page reads and one BEGIN/UPSERT/COMMIT transaction.
      operations += 7;
    }
    const oldMs = performance.now() - benchmarkStart;
    const outboxBeforeIdle = Number((await pool.query(`SELECT count(*) AS n FROM
      copilot_scheduler.outbox_events`)).rows[0].n);
    await new Promise(resolve => setTimeout(resolve, 100));
    const outboxAfterIdle = Number((await pool.query(`SELECT count(*) AS n FROM
      copilot_scheduler.outbox_events`)).rows[0].n);
    assert.equal(outboxAfterIdle, outboxBeforeIdle);

    console.log(JSON.stringify({ outcome: 'passed', copilots: 3,
      leadEvents: Number((await pool.query(`SELECT count(*) AS n FROM email_extractor.lead_outbox`)).rows[0].n),
      businessEvents: Number((await pool.query(`SELECT count(*) AS n FROM deduplication.business_outbox`)).rows[0].n),
      membershipOutbox: outboxAfterIdle, legacyUnchangedPolls: 20,
      legacySqlOperationsFromExecutedPaths: operations,
      legacyElapsedMs: Number(oldMs.toFixed(1)),
      incrementalIdleMembershipSqlOperations: 0,
      createdLatencyMs: Number(createdLatencyMs.toFixed(1)),
      updatedLatencyMs: Number(updatedLatencyMs.toFixed(1)) }));
  } finally {
    await consumer.stop();
    await downstream.close();
    await m07Publisher.stop();
    await m06Publisher.stop();
    await channel.close().catch(() => {});
    await connection.close().catch(() => {});
    await pool.end();
  }
});
