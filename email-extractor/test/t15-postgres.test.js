'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { Pool } = require('pg');
const { EmailExtractorRepository } = require('../src/repository');
const { ExtractionService } = require('../src/service');

test('M07 optimized queries preserve metrics, lead selection, validation and quality scores',
  { skip: process.env.T15_ISOLATED_DATABASE !== '1' || !process.env.DATABASE_URL }, async () => {
    const pool = new Pool({ connectionString: process.env.DATABASE_URL, max: 1 });
    const client = await pool.connect();
    const repo = new EmailExtractorRepository(client);
    const [jobId, business1, business2, website1, website2, task1, task2,
      page1, page2, page3, email1, email2, email3] =
      Array.from({ length: 13 }, () => randomUUID());
    const city = `t15-${randomUUID()}`;
    try {
      await client.query('BEGIN');
      await client.query(
        `INSERT INTO email_extractor.jobs(job_id,mode,batch_size,status)
         VALUES ($1,'backfill',100,'running')`, [jobId]);
      for (const [id, name] of [[business1, 'First'], [business2, 'Second']]) {
        await client.query(
          `INSERT INTO deduplication.businesses
             (business_id,canonical_name,normalized_name,country_code,city,normalized_city,status)
           VALUES ($1,$2,$3,'ZZ',$4,$4,'active')`, [id, name, name.toLowerCase(), city]);
      }
      for (const [id, n] of [[website1, 1], [website2, 2]]) {
        await client.query(
          `INSERT INTO deduplication.websites
             (website_id,normalized_url,hostname,registered_domain,scheme,path)
           VALUES ($1,$2,$3,$3,'https','/')`,
          [id, `https://t15-${n}.example/`, `t15-${n}.example`]);
      }
      for (const [taskId, websiteId, n, status] of [
        [task1, website1, 1, 'completed'], [task2, website2, 2, 'pending']]) {
        await client.query(
          `INSERT INTO email_extractor.website_tasks
             (task_id,job_id,website_id,normalized_url,hostname,registered_domain,status)
           VALUES ($1,$2,$3,$4,$5,$5,$6)`,
          [taskId, jobId, websiteId, `https://t15-${n}.example/`,
            `t15-${n}.example`, status]);
      }
      for (const [pageId, taskId, websiteId, n, method, status] of [
        [page1, task1, website1, 1, 'http', 'completed'],
        [page2, task1, website1, 2, 'browser', 'completed'],
        [page3, task2, website2, 3, 'http', 'pending']]) {
        await client.query(
          `INSERT INTO email_extractor.page_tasks
             (page_task_id,job_id,website_task_id,website_id,url,normalized_url,status,
              fetch_method,response_bytes,elapsed_ms)
           VALUES ($1,$2,$3,$4,$5,$5,$6,$7,100,20)`,
          [pageId, jobId, taskId, websiteId, `https://t15-${n}.example/`, status, method]);
      }
      for (const [id, n, status] of [
        [email1, 1, 'domain_valid'], [email2, 2, 'pending'], [email3, 3, 'domain_valid']]) {
        await client.query(
          `INSERT INTO email_extractor.emails
             (email_id,normalized_email,local_part,domain,registered_domain,validation_status,quality_score)
           VALUES ($1,$2,$3,$4,$4,$5,5)`,
          [id, `t15-${n}-${city}@example.com`, `t15-${n}`, 'example.com', status]);
      }
      for (const [businessId, emailId, websiteId, score] of [
        [business1, email1, website1, 70], [business2, email2, website2, 60],
        [business1, email3, website2, 90]]) {
        await client.query(
          `INSERT INTO email_extractor.business_emails
             (business_id,email_id,website_id,status,association_score,quality_score)
           VALUES ($1,$2,$3,'confirmed',50,$4)`, [businessId, emailId, websiteId, score]);
      }
      for (const [websiteId, emailId] of [[website1, email1], [website2, email2]]) {
        await client.query(
          `INSERT INTO email_extractor.website_emails(website_id,email_id,quality_score)
           VALUES ($1,$2,5)`, [websiteId, emailId]);
      }
      for (const [emailId, websiteId, taskId, pageId, n] of [
        [email1, website1, task1, page1, 1],
        [email1, website1, task1, page2, 2],
        [email2, website2, task2, page3, 3]]) {
        await client.query(
          `INSERT INTO email_extractor.email_observations
             (observation_id,email_id,job_id,website_id,website_task_id,page_task_id,
              source_url,page_kind,original_value,extraction_method)
           VALUES ($1,$2,$3,$4,$5,$6,$7,'contact',$8,'visible_text')`,
          [randomUUID(), emailId, jobId, websiteId, taskId, pageId,
            `https://t15-${n}.example/contact`, `t15-${n}@example.com`]);
      }
      const metrics = await repo.getJobLiveMetrics(jobId);
      assert.equal(metrics.websites_total, 2);
      assert.equal(metrics.websites_pending, 1);
      assert.equal(metrics.pages_discovered, 3);
      assert.equal(metrics.pages_completed, 2);
      assert.equal(metrics.browser_pages, 1);
      assert.equal(metrics.raw_email_occurrences, 3);
      assert.equal(metrics.unique_emails, 2);
      assert.equal(metrics.validation_backlog, 1);
      assert.equal(metrics.businesses_with_emails, 2);
      assert.equal(metrics.businesses_with_valid_emails, 1);
      assert.equal((await repo.getJobLiveMetrics(randomUUID())).websites_total, 0);
      const leads = await repo.listLeads({
        country: 'ZZ', city, jobId, validationStatus: 'all', limit: 1, offset: 1
      });
      assert.equal(leads.total, 2);
      assert.equal(leads.items.length, 1);
      assert.equal((await repo.listLeads({
        country: 'ZZ', city, validationStatus: 'all', websiteId: website1
      })).total, 0, 'website filter applies after the preferred email is selected');
      assert.deepEqual((await repo.getPendingEmailsForJob(jobId)).map(row => row.email_id), [email2]);

      const scores = async () => (await client.query(
        `SELECT
          (SELECT array_agg(quality_score ORDER BY email_id) FROM email_extractor.emails
           WHERE email_id = ANY($1::uuid[])) AS emails,
          (SELECT array_agg(quality_score ORDER BY email_id) FROM email_extractor.website_emails
           WHERE email_id = ANY($1::uuid[])) AS websites,
          (SELECT array_agg(quality_score ORDER BY email_id) FROM email_extractor.business_emails
           WHERE email_id = ANY($1::uuid[])) AS businesses`,
        [[email1, email2]]
      )).rows[0];
      const legacy = Object.create(ExtractionService.prototype);
      legacy.repository = {
        getJobQualityInputs: (...args) => repo.getJobQualityInputs(...args),
        getJobQualityCounts: (...args) => repo.getJobQualityCounts(...args),
        updateJobQualityBatch: async (emails, websites, businesses) => {
          for (const [id, score] of emails) await repo.updateEmailQualityExact(id, score);
          for (const row of websites.values()) {
            await repo.updateWebsiteEmailQuality(row.websiteId, row.emailId, row.score);
          }
          for (const row of businesses.values()) {
            await repo.updateBusinessEmailQuality(row.businessId, row.emailId,
              row.score, row.associationScore);
          }
        }
      };
      await client.query('SAVEPOINT quality');
      const oldCounts = await legacy.recomputeJobQuality(jobId);
      const oldScores = await scores();
      await client.query('ROLLBACK TO SAVEPOINT quality');
      const optimized = Object.create(ExtractionService.prototype);
      optimized.repository = repo;
      assert.deepEqual(await optimized.recomputeJobQuality(jobId), oldCounts);
      assert.deepEqual(await scores(), oldScores);
    } finally {
      await client.query('ROLLBACK').catch(() => {});
      client.release();
      await pool.end();
    }
  });
