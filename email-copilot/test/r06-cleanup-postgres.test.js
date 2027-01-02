'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { Pool } = require('pg');
const { EmailCopilotRepository, runMigrations: migrateM09 } = require('../src/repository');
const { runMigrations: migrateM08 } = require('../../copilot-scheduler/src/repository');
const { runMigrations: migrateM07 } = require('../../email-extractor/src/repository');

test('completed parent cleanup is bounded, guarded, restart-safe and preserves evidence', {
  skip: !process.env.TEST_DATABASE_URL && 'TEST_DATABASE_URL is required'
}, async () => {
  const pool = new Pool({ connectionString: process.env.TEST_DATABASE_URL, max: 5 });
  const repo = new EmailCopilotRepository(pool);
  const tag = randomUUID();
  const parent = `r06-${tag}`;
  const other = `r06-other-${tag}`;
  const child = `r06-child-${tag}`;
  const otherChild = `r06-other-child-${tag}`;
  const job = randomUUID();
  const otherJob = randomUUID();
  const website = randomUUID();
  const otherWebsite = randomUUID();
  const page = randomUUID();
  const otherPage = randomUUID();
  const email = randomUUID();
  const observation = randomUUID();
  const candidate = randomUUID();
  const batch = randomUUID();
  const sharedUrl = `https://shared-${tag}.example/`;
  const ownUrl = `https://own-${tag}.example/`;
  try {
    await migrateM07(pool); await migrateM08(pool); await migrateM09(pool);
    for (const [id, status, announced] of [[parent, 'completed', true], [other, 'failed', false]]) {
      await pool.query(`INSERT INTO email_copilot.external_copilots
        (external_id, completed_announced_at) VALUES ($1, $2)`, [id, announced ? new Date() : null]);
      await pool.query(`INSERT INTO copilot_scheduler.copilots
        (copilot_id, country, keyword, status) VALUES ($1, 'MA', 'dentist', $2)`,
      [id === parent ? child : otherChild, status]);
      await pool.query(`INSERT INTO email_copilot.child_copilots
        (child_id, external_id, scope_key, country_code, keyword, source_query,
         scheduling_group, m08_copilot_id) VALUES ($1, $2, 'one', 'MA', 'dentist', 'dentist', $2, $3)`,
      [id === parent ? `${child}-mapping` : `${otherChild}-mapping`, id, id === parent ? child : otherChild]);
    }
    for (const [id, copilot, state] of [[job, child, 'completed'], [otherJob, otherChild, 'failed']]) {
      await pool.query(`INSERT INTO email_extractor.jobs
        (job_id, mode, batch_size, status) VALUES ($1, 'incremental', 10, $2)`, [id, state]);
      await pool.query(`INSERT INTO copilot_scheduler.external_jobs
        (copilot_id, stage, kind, external_id, request_key, status)
        VALUES ($1, 'extraction', 'm07.extraction_job', $2, $3, $4)`,
      [copilot, id, `r06-${id}`, state]);
    }
    for (const [task, jobId, state] of [[website, job, 'completed'], [otherWebsite, otherJob, 'failed']]) {
      await pool.query(`INSERT INTO email_extractor.website_tasks
        (task_id, job_id, website_id, normalized_url, hostname, status)
        VALUES ($1, $2, $3, $4, 'example.org', $5)`,
      [task, jobId, task, sharedUrl, state]);
    }
    for (const [id, jobId, task, url, state] of [[page, job, website, ownUrl, 'completed'],
      [otherPage, otherJob, otherWebsite, sharedUrl, 'failed']]) {
      await pool.query(`INSERT INTO email_extractor.page_tasks
        (page_task_id, job_id, website_task_id, website_id, url, normalized_url, status)
        VALUES ($1, $2, $3, $4, $5, $5, $6)`, [id, jobId, task, task, url, state]);
    }
    await pool.query(`INSERT INTO email_extractor.page_tasks
      (page_task_id, job_id, website_task_id, website_id, url, normalized_url, status)
      VALUES ($1, $2, $3, $4, $5, $5, 'completed')`,
    [randomUUID(), job, website, website, sharedUrl]);
    await pool.query(`INSERT INTO email_extractor.crawl_cache
      (cache_key, normalized_url, availability, html, expires_at)
      VALUES ($1, $2, 'available', repeat('x', 1000), now() - interval '1 minute'),
             ($3, $4, 'available', repeat('y', 1000), now() - interval '1 minute')`,
    [`own-${tag}`, ownUrl, `shared-${tag}`, sharedUrl]);
    await pool.query(`INSERT INTO email_extractor.emails
      (email_id, normalized_email, local_part, domain) VALUES ($1, $2, 'a', 'example.org')`,
    [email, `a-${tag}@example.org`]);
    await pool.query(`INSERT INTO email_extractor.email_observations
      (observation_id, email_id, job_id, website_id, website_task_id, page_task_id,
       source_url, original_value, extraction_method)
      VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'mailto')`,
    [observation, email, job, website, website, page, ownUrl, `a-${tag}@example.org`]);
    await pool.query(`INSERT INTO email_copilot.delivery_batches
      (batch_id, external_id, status, request_body, acknowledged_at)
      VALUES ($1, $2, 'pending', '{}', NULL)`, [batch, parent]);
    await pool.query(`INSERT INTO email_copilot.delivery_candidates
      (candidate_id, external_id, child_id, dedupe_key, company_name, email, payload,
       status, batch_id) VALUES ($1, $2, $3, $4, 'Company', $5, '{}', 'batched', $6)`,
    [candidate, parent, `${child}-mapping`, `r06-${tag}`, `a-${tag}@example.org`, batch]);

    assert.equal(await repo.cleanupCompletedParentBatch({ externalId: parent, batchSize: 1 }), null,
      'unresolved delivery must protect all intermediate state');
    await pool.query(`UPDATE email_copilot.external_copilots
      SET quota_exhausted_at = now() WHERE external_id = $1`, [parent]);
    await pool.query(`UPDATE email_copilot.delivery_batches
      SET status = 'retry', error = '{"ambiguous":true}'::jsonb WHERE batch_id = $1`, [batch]);
    assert.equal(await repo.cleanupCompletedParentBatch({ externalId: parent, batchSize: 1 }), null,
      'ambiguous acknowledgement must still protect intermediate state after quota');
    await pool.query(`UPDATE email_copilot.delivery_batches
      SET status = 'partial', error = '{"reason":"quota_exhausted_before_delivery"}'::jsonb
      WHERE batch_id = $1`, [batch]);
    await pool.query(`UPDATE email_copilot.delivery_candidates
      SET status = 'held_partial' WHERE candidate_id = $1`, [candidate]);
    const quotaDry = await repo.cleanupCompletedParentBatch({ externalId: parent, batchSize: 1, dryRun: true });
    assert.equal(quotaDry.phase, 'cache', 'audited quota-held work may be cleaned after completion');
    await pool.query(`UPDATE email_copilot.delivery_batches
      SET status = 'acknowledged', acknowledged_at = now() WHERE batch_id = $1`, [batch]);
    await pool.query(`UPDATE email_copilot.delivery_candidates
      SET status = 'acknowledged' WHERE candidate_id = $1`, [candidate]);
    const dry = await repo.cleanupCompletedParentBatch({ externalId: parent, batchSize: 1, dryRun: true });
    assert.equal(dry.phase, 'cache');
    assert.equal(dry.rows, 1);
    assert.equal((await pool.query(`SELECT 1 FROM email_extractor.crawl_cache WHERE cache_key=$1`,
      [`own-${tag}`])).rowCount, 1);

    const restartedRepo = new EmailCopilotRepository(pool);
    const batches = await Promise.all([repo.cleanupCompletedParentBatch({ externalId: parent, batchSize: 1 }),
      restartedRepo.cleanupCompletedParentBatch({ externalId: parent, batchSize: 1 })]);
    assert.equal(batches.filter((item) => item?.phase === 'cache' && item.rows === 1).length,
      1, 'concurrent cleanup must not delete the same cache entry twice');
    for (let i = 0; i < 30; i += 1) {
      const progress = await repo.cleanupCompletedParentBatch({ externalId: parent, batchSize: 1 });
      if (!progress) break;
    }
    const state = await pool.query(`SELECT * FROM email_copilot.completion_cleanup
      WHERE external_id=$1`, [parent]);
    assert.equal(state.rows[0].phase, 'done');
    assert.equal(await repo.cleanupCompletedParentBatch({ externalId: parent, batchSize: 1 }), null);
    assert.equal((await pool.query(`SELECT 1 FROM email_extractor.crawl_cache
      WHERE cache_key=$1`, [`own-${tag}`])).rowCount, 0);
    assert.equal((await pool.query(`SELECT 1 FROM email_extractor.crawl_cache
      WHERE cache_key=$1`, [`shared-${tag}`])).rowCount, 1);
    assert.equal((await pool.query(`SELECT 1 FROM email_extractor.page_tasks
      WHERE job_id=$1`, [job])).rowCount, 0);
    assert.equal((await pool.query(`SELECT 1 FROM email_extractor.website_tasks
      WHERE job_id=$1`, [job])).rowCount, 0);
    assert.equal((await pool.query(`SELECT 1 FROM email_extractor.page_tasks
      WHERE job_id=$1`, [otherJob])).rowCount, 1);
    const preserved = await pool.query(`SELECT o.source_url, o.page_task_id, e.normalized_email
      FROM email_extractor.email_observations o JOIN email_extractor.emails e USING (email_id)
      WHERE o.observation_id=$1`, [observation]);
    assert.equal(preserved.rows[0].source_url, ownUrl);
    assert.equal(preserved.rows[0].page_task_id, null);
    assert.equal(preserved.rows[0].normalized_email, `a-${tag}@example.org`);
    assert.equal((await pool.query(`SELECT 1 FROM email_copilot.delivery_batches
      WHERE batch_id=$1 AND status='acknowledged'`, [batch])).rowCount, 1);
  } finally {
    await pool.query(`DELETE FROM email_copilot.delivery_candidates WHERE candidate_id=$1`, [candidate]);
    await pool.query(`DELETE FROM email_copilot.delivery_batches WHERE batch_id=$1`, [batch]);
    await pool.query(`DELETE FROM email_copilot.child_copilots WHERE external_id = ANY($1)`, [[parent, other]]);
    await pool.query(`DELETE FROM email_copilot.completion_cleanup WHERE external_id=$1`, [parent]);
    await pool.query(`DELETE FROM email_copilot.external_copilots WHERE external_id = ANY($1)`, [[parent, other]]);
    await pool.query(`DELETE FROM copilot_scheduler.copilots WHERE copilot_id = ANY($1)`, [[child, otherChild]]);
    await pool.query(`DELETE FROM email_extractor.email_observations WHERE observation_id=$1`, [observation]);
    await pool.query(`DELETE FROM email_extractor.emails WHERE email_id=$1`, [email]);
    await pool.query(`DELETE FROM email_extractor.jobs WHERE job_id = ANY($1)`, [[job, otherJob]]);
    await pool.query(`DELETE FROM email_extractor.crawl_cache WHERE cache_key = ANY($1)`, [[`own-${tag}`, `shared-${tag}`]]);
    await pool.end();
  }
});
