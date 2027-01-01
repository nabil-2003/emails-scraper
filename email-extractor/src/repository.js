'use strict';

const fs = require('node:fs/promises');
const path = require('node:path');
const { randomUUID, createHash } = require('node:crypto');
const { normalizePageUrl, normalizeCity, normalizeCountryCode } = require('./normalize');
const { WEBSITE_CLAIM_ORDER } = require('./website-workers');
const { pgJson, pgText, sanitizeUnicode } = require('./unicode');

const SCHEMA = 'email_extractor';

function parseJson(value, fallback) {
  if (value === null || value === undefined) return fallback;
  return value;
}

function jobToJson(row) {
  return {
    jobId: row.job_id,
    idempotencyKey: row.idempotency_key,
    mode: row.mode,
    filters: row.filters || {},
    batchSize: row.batch_size,
    status: row.status,
    checkpoint: row.checkpoint || {},
    metrics: row.metrics || {},
    error: row.error,
    createdAt: row.created_at,
    startedAt: row.started_at,
    updatedAt: row.updated_at,
    finishedAt: row.finished_at
  };
}

function websiteTaskToJson(row) {
  return {
    taskId: row.task_id,
    jobId: row.job_id,
    websiteId: row.website_id,
    normalizedUrl: row.normalized_url,
    hostname: row.hostname,
    registeredDomain: row.registered_domain,
    isSocial: row.is_social,
    businesses: row.businesses || [],
    status: row.status,
    attempts: row.attempts,
    maxAttempts: row.max_attempts,
    nextAttemptAt: row.next_attempt_at,
    terminationReason: row.termination_reason,
    failureReason: row.failure_reason,
    lastError: row.last_error,
    pagesDiscovered: row.pages_discovered,
    pagesCompleted: row.pages_completed,
    pagesFailed: row.pages_failed,
    emailsFound: row.emails_found,
    checkpoint: row.checkpoint || {},
    metrics: row.metrics || {},
    startedAt: row.started_at,
    finishedAt: row.finished_at,
    createdAt: row.created_at,
    updatedAt: row.updated_at
  };
}

function pageTaskToJson(row) {
  return {
    pageTaskId: row.page_task_id,
    jobId: row.job_id,
    websiteTaskId: row.website_task_id,
    websiteId: row.website_id,
    url: row.url,
    normalizedUrl: row.normalized_url,
    parentUrl: row.parent_url,
    depth: row.depth,
    priority: row.priority,
    pageKind: row.page_kind,
    discoveryReason: row.discovery_reason,
    anchorText: row.anchor_text,
    status: row.status,
    attempts: row.attempts,
    maxAttempts: row.max_attempts,
    nextAttemptAt: row.next_attempt_at,
    httpStatus: row.http_status,
    contentType: row.content_type,
    finalUrl: row.final_url,
    redirectChain: row.redirect_chain || [],
    fetchMethod: row.fetch_method,
    cacheHit: row.cache_hit,
    isJsRendered: row.is_js_rendered,
    responseBytes: row.response_bytes,
    elapsedMs: row.elapsed_ms,
    failureReason: row.failure_reason,
    errorMessage: row.error_message,
    extractedCount: row.extracted_count,
    discoveredCount: row.discovered_count,
    metadata: row.metadata || {},
    discoveredAt: row.discovered_at,
    fetchedAt: row.fetched_at,
    createdAt: row.created_at,
    updatedAt: row.updated_at
  };
}

function emailToJson(row) {
  return {
    emailId: row.email_id,
    normalizedEmail: row.normalized_email,
    originalValue: row.original_value,
    localPart: row.local_part,
    domain: row.domain,
    registeredDomain: row.registered_domain,
    isExternalProvider: row.is_external_provider,
    role: row.role,
    validationStatus: row.validation_status,
    validationReason: row.validation_reason,
    syntaxValid: row.syntax_valid,
    dnsStatus: row.dns_status,
    mxStatus: row.mx_status,
    mailRoute: row.mail_route,
    mxRecords: row.mx_records || [],
    validatedAt: row.validated_at,
    nextValidationAt: row.next_validation_at,
    qualityScore: Number(row.quality_score || 0),
    mailboxVerified: false,
    deliverabilityClaimed: false,
    firstSeenAt: row.first_seen_at,
    lastSeenAt: row.last_seen_at,
    createdAt: row.created_at,
    updatedAt: row.updated_at
  };
}

function observationToJson(row) {
  return {
    observationId: row.observation_id,
    emailId: row.email_id,
    jobId: row.job_id,
    websiteId: row.website_id,
    websiteTaskId: row.website_task_id,
    pageTaskId: row.page_task_id,
    sourceUrl: row.source_url,
    pageFinalUrl: row.page_final_url,
    pageKind: row.page_kind,
    originalValue: row.original_value,
    extractionMethod: row.extraction_method,
    fetchMethod: row.fetch_method,
    context: row.context || {},
    discoveredAt: row.discovered_at,
    createdAt: row.created_at
  };
}

function websiteRowToJson(row) {
  if (!row) return null;
  return {
    websiteId: row.website_id,
    normalizedUrl: row.normalized_url,
    hostname: row.hostname,
    registeredDomain: row.registered_domain,
    scheme: row.scheme,
    path: row.path,
    query: row.query,
    isSocial: row.is_social,
    extractionStatus: row.extraction_status,
    firstObservedAt: row.first_observed_at,
    lastObservedAt: row.last_observed_at,
    observationCount: Number(row.observation_count || 0),
    businessCount: row.business_count === undefined ? undefined : Number(row.business_count),
    emailCount: row.email_count === undefined ? undefined : Number(row.email_count),
    latestTask: row.latest_task_id ? {
      taskId: row.latest_task_id,
      jobId: row.latest_job_id,
      status: row.latest_task_status,
      terminationReason: row.termination_reason,
      failureReason: row.latest_failure_reason,
      pagesCompleted: row.latest_pages_completed,
      pagesFailed: row.latest_pages_failed,
      emailsFound: row.latest_emails_found,
      updatedAt: row.latest_task_updated_at
    } : null,
    createdAt: row.created_at,
    updatedAt: row.updated_at
  };
}

function businessSummaryToJson(row) {
  if (!row) return null;
  return {
    businessId: row.business_id,
    canonicalName: row.canonical_name,
    countryCode: row.country_code,
    city: row.city,
    address: row.address,
    phonePrimary: row.phone_primary,
    websiteUrlPrimary: row.website_url_primary,
    placeId: row.place_id_primary,
    category: row.category,
    latitude: row.latitude,
    longitude: row.longitude
  };
}

function associationStatusRankSql(column) {
  return `CASE ${column} WHEN 'confirmed' THEN 4 WHEN 'likely' THEN 3 WHEN 'uncertain' THEN 2 ELSE 1 END`;
}

function addBusinessProvenanceConditions(conditions, add, alias, { sourceSessionId = null, planId = null } = {}) {
  if (planId) {
    conditions.push(`${alias}.source_plan_ids @> jsonb_build_array(${add(planId)}::text)`);
  }
  if (sourceSessionId) {
    const directCoverage = add(sourceSessionId);
    const coverageForPlans = add(sourceSessionId);
    const plansSql = `SELECT plan_entry.value
        FROM coverage_engine.sessions cov,
             jsonb_each_text(COALESCE(cov.city_data->'plans', '{}'::jsonb)) AS plan_entry
        WHERE cov.coverage_id = ${coverageForPlans}::uuid`;
    conditions.push(`(
      ${alias}.source_coverage_ids @> jsonb_build_array(${directCoverage}::text)
      OR (
        jsonb_typeof(${alias}.source_plan_ids) = 'array'
        AND ${alias}.source_plan_ids ?| ARRAY(${plansSql})
      )
    )`);
  }
}

class EmailExtractorRepository {
  constructor(pool) {
    this.pool = pool;
  }

  async ping() {
    await this.pool.query('SELECT 1');
    return true;
  }

  async createWebsiteDnsRetryJob(sourceJobId, retryJobId, idempotencyKey, maxAttempts = 3) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const source = await client.query(`SELECT job_id FROM ${SCHEMA}.jobs WHERE job_id = $1`, [sourceJobId]);
      if (!source.rowCount) throw new Error('Source extraction job was not found');
      const existing = await client.query(`SELECT * FROM ${SCHEMA}.jobs WHERE idempotency_key = $1`, [idempotencyKey]);
      if (existing.rows[0]) {
        await client.query('COMMIT');
        return { job: existing.rows[0], created: false, websiteCount: null };
      }
      const result = await client.query(
        `INSERT INTO ${SCHEMA}.jobs (job_id, idempotency_key, mode, filters, batch_size)
         VALUES ($1, $2, 'backfill', $3::jsonb, 100) RETURNING *`,
        [retryJobId, idempotencyKey, pgJson({ dnsRetrySourceJobId: sourceJobId, refresh: true })]
      );
      let websiteCount = 0;
      let cursor = null;
      for (;;) {
        const failed = await client.query(
          `SELECT * FROM ${SCHEMA}.website_tasks
           WHERE job_id = $1 AND status = 'failed' AND failure_reason = 'dns_error'
             AND ($2::uuid IS NULL OR task_id > $2)
           ORDER BY task_id LIMIT 250`, [sourceJobId, cursor]
        );
        if (!failed.rows.length) break;
        for (const original of failed.rows) {
          const taskId = randomUUID();
          await client.query(
            `INSERT INTO ${SCHEMA}.website_tasks
             (task_id, job_id, website_id, normalized_url, hostname, registered_domain, is_social,
              businesses, status, max_attempts, pages_discovered)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8::jsonb,'pending',$9,1)`,
            [taskId, retryJobId, original.website_id, original.normalized_url, original.hostname,
              original.registered_domain, original.is_social, pgJson(original.businesses || []), maxAttempts]
          );
          await client.query(
            `INSERT INTO ${SCHEMA}.page_tasks
             (page_task_id, job_id, website_task_id, website_id, url, normalized_url, depth,
              priority, page_kind, discovery_reason, status, max_attempts)
             VALUES ($1,$2,$3,$4,$5,$6,0,1000,'homepage','dns_retry','pending',$7)`,
            [randomUUID(), retryJobId, taskId, original.website_id, original.normalized_url,
              original.normalized_url, maxAttempts]
          );
        }
        websiteCount += failed.rows.length;
        cursor = failed.rows[failed.rows.length - 1].task_id;
        if (failed.rows.length < 250) break;
      }
      await client.query(`UPDATE ${SCHEMA}.jobs SET metrics = $2::jsonb WHERE job_id = $1`,
        [retryJobId, pgJson({ websitesTotal: websiteCount, pagesDiscovered: websiteCount })]);
      await client.query('COMMIT');
      return { job: result.rows[0], created: true, websiteCount };
    } catch (error) {
      await client.query('ROLLBACK').catch(() => {});
      throw error;
    } finally {
      client.release();
    }
  }

  async createJob({ jobId, idempotencyKey, mode, filters, batchSize, maxAttempts = 3 }) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const inserted = await client.query(
        `INSERT INTO ${SCHEMA}.jobs (job_id, idempotency_key, mode, filters, batch_size, status, metrics)
         VALUES ($1, $2, $3, $4::jsonb, $5, 'queued', '{}'::jsonb)
         ON CONFLICT (idempotency_key) DO NOTHING
         RETURNING *`,
        [jobId, idempotencyKey || null, mode, pgJson(filters || {}), batchSize]
      );
      if (!inserted.rows[0]) {
        if (idempotencyKey) {
          const existing = await client.query(
            `SELECT * FROM ${SCHEMA}.jobs WHERE idempotency_key = $1`,
            [idempotencyKey]
          );
          await client.query('COMMIT');
          if (existing.rows[0]) return { job: existing.rows[0], created: false, websiteCount: null };
        }
        throw new Error('Could not create extraction job');
      }
      let pages = 0;
      let websiteCount = 0;
      let cursor = null;
      for (;;) {
        const websites = await this.selectEligibleWebsites(client, {
          mode, filters: filters || {}, cursor, limit: 250
        });
        if (!websites.rows.length) break;
        for (const website of websites.rows) {
          const taskId = randomUUID();
          const normalized = normalizePageUrl(website.normalized_url) || {
            url: website.normalized_url,
            path: website.path || '/'
          };
          const task = await client.query(
            `INSERT INTO ${SCHEMA}.website_tasks
              (task_id, job_id, website_id, normalized_url, hostname, registered_domain, is_social,
               businesses, status, max_attempts, pages_discovered)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, 'pending', $9, 1)
             RETURNING task_id`,
            [
              taskId, jobId, website.website_id, normalized.url || website.normalized_url,
              website.hostname, website.registered_domain, website.is_social,
              pgJson(website.businesses || []), maxAttempts
            ]
          );
          await client.query(
            `INSERT INTO ${SCHEMA}.page_tasks
              (page_task_id, job_id, website_task_id, website_id, url, normalized_url, parent_url,
               depth, priority, page_kind, discovery_reason, status, max_attempts)
             VALUES ($1, $2, $3, $4, $5, $6, NULL, 0, 1000, 'homepage', 'website_record', 'pending', $7)
             ON CONFLICT (job_id, website_id, normalized_url) DO NOTHING`,
            [
              randomUUID(), jobId, task.rows[0].task_id, website.website_id,
              normalized.url || website.normalized_url, normalized.url || website.normalized_url, maxAttempts
            ]
          );
          pages += 1;
        }
        websiteCount += websites.rows.length;
        const last = websites.rows[websites.rows.length - 1];
        cursor = { isSocial: last.is_social, url: last.normalized_url, id: last.website_id };
        if (websites.rows.length < 250) break;
      }
      const initialMetrics = {
        websitesTotal: websiteCount,
        pagesDiscovered: pages,
        websitesProcessed: 0,
        pagesCrawled: 0,
        httpPages: 0,
        browserPages: 0,
        cacheHits: 0,
        rawEmailOccurrences: 0,
        uniqueEmails: 0,
        anomalies: 0,
        terminationReasons: {}
      };
      const updated = await client.query(
        `UPDATE ${SCHEMA}.jobs SET metrics = $2::jsonb, updated_at = NOW()
         WHERE job_id = $1 RETURNING *`,
        [jobId, pgJson(initialMetrics)]
      );
      await client.query('COMMIT');
      return { job: updated.rows[0], created: true, websiteCount };
    } catch (error) {
      await client.query('ROLLBACK').catch(() => {});
      throw error;
    } finally {
      client.release();
    }
  }

  async selectEligibleWebsites(client, { mode, filters, cursor = null, limit = null }) {
    const params = [];
    const add = (value) => {
      params.push(value);
      return `$${params.length}`;
    };
    const existsConditions = [];
    if (filters.country) existsConditions.push(`b2.country_code = ${add(normalizeCountryCode(filters.country))}`);
    if (filters.city) {
      const city = String(filters.city);
      const normalizedCity = normalizeCity(city);
      existsConditions.push(`(LOWER(b2.city) = LOWER(${add(city)}) OR b2.normalized_city = ${add(normalizedCity)})`);
    }
    if (filters.businessIds) existsConditions.push(`b2.business_id = ANY(${add(filters.businessIds)}::uuid[])`);
    if (filters.businessId) existsConditions.push(`b2.business_id = ${add(filters.businessId)}::uuid`);
    if (filters.planId) existsConditions.push(`b2.source_plan_ids @> jsonb_build_array(${add(filters.planId)}::text)`);
    if (filters.sourceSessionId) {
      addBusinessProvenanceConditions(existsConditions, add, 'b2', {
        sourceSessionId: filters.sourceSessionId
      });
    }
    const websiteConditions = [];
    if (filters.websiteId) websiteConditions.push(`w.website_id = ${add(filters.websiteId)}::uuid`);
    if (filters.includeSocial === false) websiteConditions.push('w.is_social = FALSE');
    if (filters.domain) {
      const domain = String(filters.domain).toLowerCase().replace(/^www\./, '');
      websiteConditions.push(`(w.registered_domain = ${add(domain)} OR w.hostname = ${add(domain)})`);
    }
    if (mode === 'incremental' && !filters.businessId && !filters.businessIds) {
      websiteConditions.push(`NOT EXISTS (
        SELECT 1 FROM ${SCHEMA}.website_tasks wt
        JOIN ${SCHEMA}.jobs j ON j.job_id = wt.job_id
        WHERE wt.website_id = w.website_id
          AND wt.status IN ('completed', 'failed', 'skipped')
          AND j.status = 'completed'
      )`);
    }
    const existsSql = existsConditions.length ? existsConditions.join(' AND ') : 'TRUE';
    const whereSql = websiteConditions.length ? `WHERE ${websiteConditions.join(' AND ')}` : '';
    const sql = `
      SELECT w.website_id, w.normalized_url, w.hostname, w.registered_domain, w.path, w.is_social,
             COALESCE(
               jsonb_agg(DISTINCT jsonb_build_object(
                 'businessId', b.business_id,
                 'canonicalName', b.canonical_name,
                 'countryCode', b.country_code,
                 'city', b.city,
                 'placeId', b.place_id_primary,
                 'phone', b.phone_primary,
                 'address', b.address,
                 'websiteUrl', b.website_url_primary
               )) FILTER (WHERE b.business_id IS NOT NULL),
               '[]'::jsonb
             ) AS businesses
      FROM deduplication.websites w
      LEFT JOIN deduplication.business_websites bw ON bw.website_id = w.website_id
      LEFT JOIN deduplication.businesses b ON b.business_id = bw.business_id AND b.status = 'active'
        AND (${existsSql.replace(/\bb2\./g, 'b.')})
      WHERE EXISTS (
        SELECT 1 FROM deduplication.business_websites bw2
        JOIN deduplication.businesses b2 ON b2.business_id = bw2.business_id AND b2.status = 'active'
        WHERE bw2.website_id = w.website_id AND ${existsSql}
      )
      ${whereSql ? `AND ${whereSql.replace(/^WHERE /, '')}` : ''}
      ${cursor ? `AND (w.is_social, w.normalized_url, w.website_id) >
        (${add(cursor.isSocial)}::boolean, ${add(cursor.url)}::text, ${add(cursor.id)}::uuid)` : ''}
      GROUP BY w.website_id
      ORDER BY w.is_social ASC, w.normalized_url ASC, w.website_id ASC
      ${limit === null ? '' : `LIMIT ${add(limit)}`}`;
    return client.query(sql, params);
  }

  async getJob(jobId) {
    const result = await this.pool.query(`SELECT * FROM ${SCHEMA}.jobs WHERE job_id = $1`, [jobId]);
    return result.rows[0] || null;
  }

  async listJobs({ status = null, limit = 100, offset = 0 } = {}) {
    const params = [];
    let whereSql = '';
    if (status) {
      params.push(status);
      whereSql = 'WHERE status = $1';
    }
    const count = await this.pool.query(
      `SELECT COUNT(*)::int AS total FROM ${SCHEMA}.jobs ${whereSql}`,
      params
    );
    const rows = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.jobs ${whereSql}
       ORDER BY created_at DESC, job_id ASC
       LIMIT $${params.length + 1} OFFSET $${params.length + 2}`,
      [...params, limit, offset]
    );
    return { total: count.rows[0].total, items: rows.rows.map(jobToJson) };
  }

  async updateJobStatus(jobId, status, patch = {}) {
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.jobs SET
         status = $2,
         error = CASE WHEN $3::boolean THEN $4::jsonb ELSE error END,
         started_at = CASE WHEN $5::boolean THEN NOW() ELSE started_at END,
         finished_at = CASE WHEN $6::boolean THEN NOW() ELSE finished_at END,
         updated_at = NOW()
       WHERE job_id = $1 RETURNING *`,
      [
        jobId, status,
        Object.hasOwn(patch, 'error'), patch.error ? pgJson(patch.error) : null,
        Boolean(patch.setStarted), Boolean(patch.setFinished)
      ]
    );
    return result.rows[0] || null;
  }

  async markJobRunning(jobId) {
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.jobs SET status = 'running', error = NULL,
         started_at = COALESCE(started_at, NOW()), updated_at = NOW()
       WHERE job_id = $1 AND status IN ('queued', 'running') RETURNING *`,
      [jobId]
    );
    return result.rows[0] || null;
  }

  async updateJobProgress(jobId, checkpoint, metrics) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      await client.query(
        `UPDATE ${SCHEMA}.jobs SET checkpoint = $2::jsonb, metrics = $3::jsonb, updated_at = NOW()
         WHERE job_id = $1`,
        [jobId, pgJson(checkpoint || {}), pgJson(metrics || {})]
      );
      await client.query(
        `INSERT INTO ${SCHEMA}.job_checkpoints (job_id, checkpoint_key, cursor, updated_at)
         VALUES ($1, 'website_tasks', $2::jsonb, NOW())
         ON CONFLICT (job_id, checkpoint_key) DO UPDATE SET cursor = EXCLUDED.cursor, updated_at = NOW()`,
        [jobId, pgJson(checkpoint || {})]
      );
      await client.query('COMMIT');
    } catch (error) {
      await client.query('ROLLBACK').catch(() => {});
      throw error;
    } finally {
      client.release();
    }
  }

  async markJobCompleted(jobId, checkpoint, metrics) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const updated = await client.query(
        `UPDATE ${SCHEMA}.jobs SET status = 'completed', checkpoint = $2::jsonb, metrics = $3::jsonb,
           finished_at = NOW(), updated_at = NOW()
         WHERE job_id = $1 AND status IN ('queued', 'running') RETURNING *`,
        [jobId, pgJson(checkpoint || {}), pgJson(metrics || {})]
      );
      if (updated.rowCount) {
        await client.query(
          `INSERT INTO ${SCHEMA}.job_checkpoints (job_id, checkpoint_key, cursor, updated_at)
           VALUES ($1, 'website_tasks', $2::jsonb, NOW())
           ON CONFLICT (job_id, checkpoint_key) DO UPDATE SET cursor = EXCLUDED.cursor, updated_at = NOW()`,
          [jobId, pgJson(checkpoint || {})]
        );
      }
      await client.query('COMMIT');
      return updated.rows[0] || null;
    } catch (error) {
      await client.query('ROLLBACK').catch(() => {});
      throw error;
    } finally {
      client.release();
    }
  }

  async pauseJob(jobId) {
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.jobs SET status = 'paused', updated_at = NOW()
       WHERE job_id = $1 AND status IN ('queued', 'running') RETURNING *`,
      [jobId]
    );
    return result.rows[0] || null;
  }

  async resumeJob(jobId) {
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.jobs SET status = 'running', error = NULL, updated_at = NOW()
       WHERE job_id = $1 AND status IN ('paused', 'failed') RETURNING *`,
      [jobId]
    );
    return result.rows[0] || null;
  }

  async recoverJobs({ force = false, limit = 100 } = {}) {
    const running = await this.pool.query(
      `SELECT job_id FROM ${SCHEMA}.jobs WHERE status IN ('queued', 'running')
       ORDER BY updated_at ASC, job_id ASC LIMIT $1`,
      [limit]
    );
    const leaseCondition = force ? 'TRUE' : '(lease_expires_at IS NULL OR lease_expires_at < NOW())';
    const activeJobs = `SELECT job_id FROM ${SCHEMA}.jobs WHERE status IN ('queued', 'running')`;
    await this.pool.query(
      `UPDATE ${SCHEMA}.page_tasks
       SET status = 'pending', lease_owner = NULL, lease_expires_at = NULL,
           lease_generation = lease_generation + 1, updated_at = NOW()
       WHERE status = 'running' AND job_id IN (${activeJobs}) AND ${leaseCondition}`
    );
    await this.pool.query(
      `UPDATE ${SCHEMA}.website_tasks
       SET status = 'pending', lease_owner = NULL, lease_expires_at = NULL,
           lease_generation = lease_generation + 1, updated_at = NOW()
       WHERE status = 'running' AND job_id IN (${activeJobs}) AND ${leaseCondition}`
    );
    return running.rows.map((row) => row.job_id);
  }

  async listRunnableJobIds(limit, excludeJobIds = []) {
    const result = await this.pool.query(
      `SELECT j.job_id FROM ${SCHEMA}.jobs j
       WHERE j.status IN ('queued', 'running')
         AND j.job_id <> ALL($2::uuid[])
         AND (
           EXISTS (SELECT 1 FROM ${SCHEMA}.website_tasks wt
                   WHERE wt.job_id = j.job_id AND wt.status IN ('pending', 'deferred')
                     AND wt.next_attempt_at <= NOW())
           OR EXISTS (SELECT 1 FROM ${SCHEMA}.email_observations o
                      JOIN ${SCHEMA}.emails e ON e.email_id = o.email_id
                      WHERE o.job_id = j.job_id
                        AND (e.validation_status = 'pending' OR
                          (e.validation_status = 'temporary_failure' AND
                           (e.next_validation_at IS NULL OR e.next_validation_at <= NOW()))))
           OR NOT EXISTS (SELECT 1 FROM ${SCHEMA}.website_tasks wt
                          WHERE wt.job_id = j.job_id AND wt.status IN ('pending', 'deferred', 'running'))
         )
       ORDER BY j.updated_at ASC, j.job_id ASC LIMIT $1`,
      [limit, excludeJobIds]
    );
    return result.rows.map((row) => row.job_id);
  }

  async claimWebsiteTasks(jobId, limit, workerId, leaseSeconds) {
    const result = await this.pool.query(
      `WITH candidates AS (
         SELECT task_id FROM ${SCHEMA}.website_tasks
         WHERE job_id = $1
           AND EXISTS (SELECT 1 FROM ${SCHEMA}.jobs j WHERE j.job_id = $1 AND j.status = 'running')
           AND ((status = 'pending' AND next_attempt_at <= NOW())
                OR (status = 'deferred' AND next_attempt_at <= NOW()))
         ORDER BY ${WEBSITE_CLAIM_ORDER}
         FOR UPDATE SKIP LOCKED
         LIMIT $2
       )
       UPDATE ${SCHEMA}.website_tasks wt SET
         status = 'running',
         attempts = wt.attempts + 1,
         lease_owner = $3,
         lease_expires_at = NOW() + ($4::int * INTERVAL '1 second'),
         lease_generation = wt.lease_generation + 1,
         started_at = COALESCE(wt.started_at, NOW()),
         updated_at = NOW()
       FROM candidates c
       WHERE wt.task_id = c.task_id
       RETURNING wt.*`,
      [jobId, limit, workerId, leaseSeconds]
    );
    return result.rows;
  }

  async countEligibleWebsiteTasks(jobId, exceptTaskId = null) {
    const result = await this.pool.query(
      `SELECT COUNT(*)::int AS count
       FROM ${SCHEMA}.website_tasks
       WHERE job_id = $1
         AND ($2::uuid IS NULL OR task_id <> $2)
         AND status IN ('pending', 'deferred')
         AND next_attempt_at <= NOW()`,
      [jobId, exceptTaskId]
    );
    return result.rows[0].count;
  }

  async listOpenPageTasks(websiteTaskId, { afterId = null, limit = 250 } = {}) {
    const result = await this.pool.query(
      `SELECT page_task_id, normalized_url, page_kind, status
       FROM ${SCHEMA}.page_tasks
       WHERE website_task_id = $1 AND status IN ('pending', 'deferred')
         AND ($2::uuid IS NULL OR page_task_id > $2)
       ORDER BY page_task_id LIMIT $3`,
      [websiteTaskId, afterId, limit]
    );
    return result.rows;
  }

  async skipPageTasks(pageTaskIds, failureReason) {
    if (!pageTaskIds.length) return 0;
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.page_tasks SET
         status = 'skipped',
         failure_reason = $2,
         lease_owner = NULL,
         lease_expires_at = NULL,
         fetched_at = NOW(),
         updated_at = NOW()
       WHERE page_task_id = ANY($1::uuid[])
         AND status IN ('pending', 'deferred')`,
      [pageTaskIds, failureReason]
    );
    return result.rowCount;
  }

  async getWebsiteTask(taskId) {
    const result = await this.pool.query(`SELECT * FROM ${SCHEMA}.website_tasks WHERE task_id = $1`, [taskId]);
    return result.rows[0] || null;
  }

  async renewWebsiteTaskLease(taskId, workerId, leaseSeconds, leaseGeneration = null) {
    const params = [taskId, workerId, leaseSeconds];
    const fence = leaseGeneration == null ? '' : ' AND lease_generation = $4';
    if (leaseGeneration != null) params.push(leaseGeneration);
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.website_tasks SET lease_expires_at = NOW() + ($3::int * INTERVAL '1 second'), updated_at = NOW()
       WHERE task_id = $1 AND lease_owner = $2 AND status = 'running'${fence}
       RETURNING task_id`,
      params
    );
    return result.rowCount > 0;
  }

  async updateWebsiteTaskProgress(taskId, { checkpoint, metrics, pagesDiscovered, pagesCompleted, pagesFailed, emailsFound, workerId = null, leaseGeneration = null }) {
    const fenced = workerId != null && leaseGeneration != null;
    const params = [
      taskId,
      checkpoint === undefined ? null : pgJson(checkpoint),
      metrics === undefined ? null : pgJson(metrics),
      pagesDiscovered ?? null, pagesCompleted ?? null, pagesFailed ?? null, emailsFound ?? null
    ];
    let fence = '';
    if (fenced) {
      params.push(workerId, leaseGeneration);
      fence = ' AND status = \'running\' AND lease_owner = $8 AND lease_generation = $9';
    }
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.website_tasks SET
         checkpoint = COALESCE($2::jsonb, checkpoint),
         metrics = COALESCE($3::jsonb, metrics),
         pages_discovered = COALESCE($4::int, pages_discovered),
         pages_completed = COALESCE($5::int, pages_completed),
         pages_failed = COALESCE($6::int, pages_failed),
         emails_found = COALESCE($7::int, emails_found),
         updated_at = NOW()
       WHERE task_id = $1${fence}
       RETURNING task_id`,
      params
    );
    return result.rowCount > 0;
  }

  async completeWebsiteTask(taskId, {
    status = 'completed', terminationReason = null, failureReason = null, lastError = null,
    metrics = {}, checkpoint = {}, pagesDiscovered, pagesCompleted, pagesFailed,    emailsFound, nextAttemptAt = null, workerId = null, leaseGeneration = null
  }) {
    const fenced = workerId != null && leaseGeneration != null;
    const params = [
      taskId, status, terminationReason, failureReason, lastError,
      pgJson(metrics || {}), pgJson(checkpoint || {}),
      pagesDiscovered ?? null, pagesCompleted ?? null, pagesFailed ?? null, emailsFound ?? null,
      nextAttemptAt
    ];
    let fence = '';
    if (fenced) {
      params.push(workerId, leaseGeneration);
      fence = ' AND status = \'running\' AND lease_owner = $13 AND lease_generation = $14';
    }
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.website_tasks SET
         status = $2,
         termination_reason = $3,
         failure_reason = $4,
         last_error = $5,
         metrics = $6::jsonb,
         checkpoint = $7::jsonb,
         pages_discovered = COALESCE($8::int, pages_discovered),
         pages_completed = COALESCE($9::int, pages_completed),
         pages_failed = COALESCE($10::int, pages_failed),
         emails_found = COALESCE($11::int, emails_found),
         next_attempt_at = COALESCE($12::timestamptz, next_attempt_at),
         lease_owner = NULL,
         lease_expires_at = NULL,
         finished_at = CASE WHEN $2 IN ('completed', 'failed', 'skipped') THEN NOW() ELSE finished_at END,
         updated_at = NOW()
       WHERE task_id = $1${fence} RETURNING *`,
      params
    );
    return result.rows[0] || null;
  }

  async releaseWebsiteTask(taskId, { decrementAttempt = false, workerId = null, leaseGeneration = null } = {}) {
    const fenced = workerId != null && leaseGeneration != null;
    const params = [taskId, decrementAttempt];
    const fence = fenced ? ' AND status = \'running\' AND lease_owner = $3 AND lease_generation = $4' : '';
    if (fenced) params.push(workerId, leaseGeneration);
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.website_tasks SET
         status = 'pending',
         attempts = CASE WHEN $2::boolean THEN GREATEST(0, attempts - 1) ELSE attempts END,
         lease_owner = NULL,
         lease_expires_at = NULL,
         updated_at = NOW()
       WHERE task_id = $1${fence}`,
      params
    );
    return result.rowCount > 0;
  }

  async createPageTask({
    jobId, websiteTaskId, websiteId, url, normalizedUrl, parentUrl = null,
    depth = 0, priority = 0, pageKind = 'other', discoveryReason = null, anchorText = null,
    maxAttempts = 3
  }) {
    const result = await this.pool.query(
      `INSERT INTO ${SCHEMA}.page_tasks
        (page_task_id, job_id, website_task_id, website_id, url, normalized_url, parent_url,
         depth, priority, page_kind, discovery_reason, anchor_text, status, max_attempts)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, 'pending', $13)
       ON CONFLICT (job_id, website_id, normalized_url) DO UPDATE SET
         priority = GREATEST(page_tasks.priority, EXCLUDED.priority),
         page_kind = CASE WHEN EXCLUDED.priority > page_tasks.priority
                          THEN EXCLUDED.page_kind ELSE page_tasks.page_kind END,
         updated_at = NOW()
       WHERE page_tasks.status = 'pending'
         AND EXCLUDED.priority > page_tasks.priority
       RETURNING *, (xmax = 0) AS inserted`,
      [
        randomUUID(), jobId, websiteTaskId, websiteId, url, normalizedUrl, parentUrl,
        depth, priority, pageKind, discoveryReason, anchorText, maxAttempts
      ]
    );
    return result.rows[0] || null;
  }

  async claimNextPageTask(websiteTaskId, workerId, leaseSeconds) {
    const result = await this.pool.query(
      `WITH candidate AS (
         SELECT page_task_id FROM ${SCHEMA}.page_tasks pt
         WHERE website_task_id = $1
           AND EXISTS (SELECT 1 FROM ${SCHEMA}.jobs j WHERE j.job_id = pt.job_id AND j.status = 'running') AND status = 'pending' AND next_attempt_at <= NOW()
         ORDER BY priority DESC, depth ASC, created_at ASC, page_task_id ASC
         FOR UPDATE SKIP LOCKED
         LIMIT 1
       )
       UPDATE ${SCHEMA}.page_tasks pt SET
         status = 'running',
         attempts = pt.attempts + 1,
         lease_owner = $2,
         lease_expires_at = NOW() + ($3::int * INTERVAL '1 second'),
         lease_generation = pt.lease_generation + 1,
         updated_at = NOW()
       FROM candidate c
       WHERE pt.page_task_id = c.page_task_id
       RETURNING pt.*`,
      [websiteTaskId, workerId, leaseSeconds]
    );
    return result.rows[0] || null;
  }

  async completePageTask(pageTaskId, {
    httpStatus = null, contentType = null, finalUrl = null, redirectChain = [],
    fetchMethod = null, cacheHit = false, isJsRendered = false, responseBytes = null,
    elapsedMs = null, extractedCount = 0, discoveredCount = 0, metadata = {},
    workerId = null, leaseGeneration = null
  }) {
    const fenced = workerId != null && leaseGeneration != null;
    const params = [
      pageTaskId, httpStatus, contentType, finalUrl, pgJson(redirectChain || []),
      fetchMethod, Boolean(cacheHit), Boolean(isJsRendered), responseBytes, elapsedMs,
      extractedCount, discoveredCount, pgJson(metadata || {})
    ];
    let fence = '';
    if (fenced) {
      params.push(workerId, leaseGeneration);
      fence = ' AND status = \'running\' AND lease_owner = $14 AND lease_generation = $15';
    }
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.page_tasks SET
         status = 'completed',
         http_status = $2,
         content_type = $3,
         final_url = $4,
         redirect_chain = $5::jsonb,
         fetch_method = $6,
         cache_hit = $7,
         is_js_rendered = $8,
         response_bytes = $9,
         elapsed_ms = $10,
         extracted_count = $11,
         discovered_count = $12,
         metadata = $13::jsonb,
         failure_reason = NULL,
         error_message = NULL,
         fetched_at = NOW(),
         lease_owner = NULL,
         lease_expires_at = NULL,
         updated_at = NOW()
       WHERE page_task_id = $1${fence} RETURNING *`,
      params
    );
    return result.rows[0] || null;
  }

  async failPageTask(pageTaskId, {
    status = 'failed', httpStatus = null, contentType = null, finalUrl = null,
    redirectChain = [], fetchMethod = null, failureReason = null, errorMessage = null,
    elapsedMs = null, nextAttemptAt = null, metadata = null,
    workerId = null, leaseGeneration = null
  }) {
    const fenced = workerId != null && leaseGeneration != null;
    const params = [
      pageTaskId, status, httpStatus, contentType, finalUrl,
      redirectChain && redirectChain.length ? pgJson(redirectChain) : null,
      fetchMethod, failureReason, errorMessage, elapsedMs,
      metadata ? pgJson(metadata) : null, nextAttemptAt
    ];
    let fence = '';
    if (fenced) {
      params.push(workerId, leaseGeneration);
      fence = ' AND status = \'running\' AND lease_owner = $13 AND lease_generation = $14';
    }
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.page_tasks SET
         status = $2,
         http_status = COALESCE($3, http_status),
         content_type = COALESCE($4, content_type),
         final_url = COALESCE($5, final_url),
         redirect_chain = CASE WHEN $6::jsonb IS NULL THEN redirect_chain ELSE $6::jsonb END,
         fetch_method = COALESCE($7, fetch_method),
         failure_reason = $8,
         error_message = $9,
         elapsed_ms = COALESCE($10, elapsed_ms),
         metadata = CASE WHEN $11::jsonb IS NULL THEN metadata ELSE metadata || $11::jsonb END,
         next_attempt_at = COALESCE($12::timestamptz, next_attempt_at),
         fetched_at = CASE WHEN $2 IN ('completed', 'failed', 'skipped') THEN NOW() ELSE fetched_at END,
         lease_owner = NULL,
         lease_expires_at = NULL,
         updated_at = NOW()
       WHERE page_task_id = $1${fence} RETURNING *`,
      params
    );
    return result.rows[0] || null;
  }

  async releasePageTask(pageTaskId, {
    decrementAttempt = true, workerId = null, leaseGeneration = null,
    nextAttemptAt = null, metadata = null
  } = {}) {
    const fenced = workerId != null && leaseGeneration != null;
    const params = [pageTaskId, decrementAttempt, nextAttemptAt, metadata ? pgJson(metadata) : null];
    const fence = fenced ? ' AND status = \'running\' AND lease_owner = $5 AND lease_generation = $6' : '';
    if (fenced) params.push(workerId, leaseGeneration);
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.page_tasks SET
         status = 'pending',
         attempts = CASE WHEN $2::boolean THEN GREATEST(0, attempts - 1) ELSE attempts END,
         next_attempt_at = COALESCE($3::timestamptz, next_attempt_at),
         metadata = CASE WHEN $4::jsonb IS NULL THEN metadata ELSE metadata || $4::jsonb END,
         lease_owner = NULL,
         lease_expires_at = NULL,
         updated_at = NOW()
       WHERE page_task_id = $1${fence}`,
      params
    );
    return result.rowCount > 0;
  }

  async reclaimExpiredTasks(jobId) {
    await this.pool.query(
      `UPDATE ${SCHEMA}.page_tasks
       SET status = 'pending', lease_owner = NULL, lease_expires_at = NULL,
           lease_generation = lease_generation + 1, updated_at = NOW()
       WHERE job_id = $1 AND status = 'running'
         AND (lease_expires_at IS NULL OR lease_expires_at < NOW())`,
      [jobId]
    );
    await this.pool.query(
      `UPDATE ${SCHEMA}.website_tasks
       SET status = 'pending', lease_owner = NULL, lease_expires_at = NULL,
           lease_generation = lease_generation + 1, updated_at = NOW()
       WHERE job_id = $1 AND status = 'running'
         AND (lease_expires_at IS NULL OR lease_expires_at < NOW())`,
      [jobId]
    );
  }

  async reclaimExpiredRunningTasks() {
    const activeJobs = `SELECT job_id FROM ${SCHEMA}.jobs WHERE status IN ('queued', 'running')`;
    const pages = await this.pool.query(
      `UPDATE ${SCHEMA}.page_tasks
       SET status = 'pending', lease_owner = NULL, lease_expires_at = NULL,
           lease_generation = lease_generation + 1, updated_at = NOW()
       WHERE status = 'running' AND job_id IN (${activeJobs})
         AND (lease_expires_at IS NULL OR lease_expires_at < NOW())`
    );
    const websites = await this.pool.query(
      `UPDATE ${SCHEMA}.website_tasks
       SET status = 'pending', lease_owner = NULL, lease_expires_at = NULL,
           lease_generation = lease_generation + 1, updated_at = NOW()
       WHERE status = 'running' AND job_id IN (${activeJobs})
         AND (lease_expires_at IS NULL OR lease_expires_at < NOW())`
    );
    return pages.rowCount + websites.rowCount;
  }

  async getNextPageTaskDueAt(websiteTaskId) {
    const result = await this.pool.query(
      `SELECT MIN(next_attempt_at) AS next_due FROM ${SCHEMA}.page_tasks
       WHERE website_task_id = $1 AND status = 'pending'`,
      [websiteTaskId]
    );
    return result.rows[0]?.next_due || null;
  }

  async getPageTaskCounts(websiteTaskId) {
    const result = await this.pool.query(
      `SELECT
         COUNT(*)::int AS total,
         COUNT(*) FILTER (WHERE status = 'pending')::int AS pending,
         COUNT(*) FILTER (WHERE status = 'running')::int AS running,
         COUNT(*) FILTER (WHERE status = 'completed')::int AS completed,
         COUNT(*) FILTER (WHERE status = 'failed')::int AS failed,
         COUNT(*) FILTER (WHERE status = 'skipped')::int AS skipped,
         COUNT(*) FILTER (WHERE status = 'deferred')::int AS deferred,
         COUNT(*) FILTER (WHERE cache_hit = TRUE)::int AS cache_hits,
         COUNT(*) FILTER (WHERE fetch_method = 'browser')::int AS browser_pages,
         COUNT(*) FILTER (WHERE fetch_method = 'http')::int AS http_pages
       FROM ${SCHEMA}.page_tasks WHERE website_task_id = $1`,
      [websiteTaskId]
    );
    return result.rows[0];
  }

  async getJobTaskCounts(jobId) {
    const result = await this.pool.query(
      `SELECT
         (SELECT COUNT(*)::int FROM ${SCHEMA}.website_tasks WHERE job_id = $1 AND status = 'pending') AS websites_pending,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.website_tasks WHERE job_id = $1 AND status = 'running') AS websites_running,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.website_tasks WHERE job_id = $1 AND status = 'deferred') AS websites_deferred,
         (SELECT MIN(next_attempt_at) FROM ${SCHEMA}.website_tasks WHERE job_id = $1 AND status IN ('pending', 'deferred')) AS next_website_attempt_at,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.page_tasks WHERE job_id = $1 AND status = 'pending') AS pages_pending,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.page_tasks WHERE job_id = $1 AND status = 'running') AS pages_running,
         (SELECT MIN(next_attempt_at) FROM ${SCHEMA}.page_tasks WHERE job_id = $1 AND status = 'pending') AS next_page_attempt_at`,
      [jobId]
    );
    return result.rows[0];
  }

  async listSettledBusinessIds(jobId, businessIds = []) {
    if (!Array.isArray(businessIds) || businessIds.length === 0) return [];
    const result = await this.pool.query(
      `SELECT requested.id AS business_id
       FROM unnest($2::uuid[]) AS requested(id)
       WHERE NOT EXISTS (
         SELECT 1
         FROM ${SCHEMA}.website_tasks wt
         CROSS JOIN LATERAL jsonb_array_elements(COALESCE(wt.businesses, '[]'::jsonb)) AS elem
         WHERE wt.job_id = $1
           AND elem->>'businessId' = requested.id::text
           AND wt.status IN ('pending', 'running', 'deferred')
       )`,
      [jobId, businessIds]
    );
    return result.rows.map((row) => row.business_id);
  }

  async getWebsiteTaskEmailsFound(websiteTaskId) {
    const result = await this.pool.query(
      `SELECT COUNT(DISTINCT email_id)::int AS count FROM ${SCHEMA}.email_observations
       WHERE website_task_id = $1`,
      [websiteTaskId]
    );
    return result.rows[0].count;
  }

  async getPageFailureSummary(websiteTaskId) {
    const result = await this.pool.query(
      `SELECT failure_reason AS reason, COUNT(*)::int AS count
       FROM ${SCHEMA}.page_tasks
       WHERE website_task_id = $1 AND status IN ('failed', 'skipped') AND failure_reason IS NOT NULL
       GROUP BY failure_reason`,
      [websiteTaskId]
    );
    return Object.fromEntries(result.rows.map((row) => [row.reason, row.count]));
  }

  async getFreshCache(normalizedUrl) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.crawl_cache
       WHERE normalized_url = $1 AND availability = 'available'
         AND last_success_at IS NOT NULL AND (expires_at IS NULL OR expires_at > NOW())`,
      [normalizedUrl]
    );
    return result.rows[0] || null;
  }

  async getCacheEntry(normalizedUrl) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.crawl_cache WHERE normalized_url = $1`,
      [normalizedUrl]
    );
    return result.rows[0] || null;
  }

  async upsertCacheSuccess({
    normalizedUrl, httpStatus, finalUrl, redirectChain = [], contentType, fetchMethod,
    html = null, htmlBytes = null, contentHash = null, extraction = {}, expiresAt
  }) {
    const cacheKey = createHash('sha256').update(normalizedUrl).digest('hex');
    // PostgreSQL TEXT cannot contain NUL bytes; some public pages do.
    // Lone UTF-16 surrogates are removed with the same pass. Valid pairs stay.
    const safeHtml = typeof html === 'string' ? sanitizeUnicode(html.replace(/\u0000/g, '')) : html;
    const result = await this.pool.query(
      `INSERT INTO ${SCHEMA}.crawl_cache
        (cache_key, normalized_url, availability, http_status, final_url, redirect_chain, content_type,
         fetch_method, html, html_bytes, content_hash, extraction, failure_reason, error_message,
         transient_failure, consecutive_failures, last_success_at, last_checked_at, expires_at)
       VALUES ($1, $2, 'available', $3, $4, $5::jsonb, $6, $7, $8, $9, $10, $11::jsonb, NULL, NULL,
               FALSE, 0, NOW(), NOW(), $12)
       ON CONFLICT (normalized_url) DO UPDATE SET
         cache_key = EXCLUDED.cache_key,
         availability = 'available',
         http_status = EXCLUDED.http_status,
         final_url = EXCLUDED.final_url,
         redirect_chain = EXCLUDED.redirect_chain,
         content_type = EXCLUDED.content_type,
         fetch_method = EXCLUDED.fetch_method,
         html = EXCLUDED.html,
         html_bytes = EXCLUDED.html_bytes,
         content_hash = EXCLUDED.content_hash,
         extraction = EXCLUDED.extraction,
         failure_reason = NULL,
         error_message = NULL,
         transient_failure = FALSE,
         consecutive_failures = 0,
         last_success_at = NOW(),
         last_checked_at = NOW(),
         expires_at = EXCLUDED.expires_at,
         updated_at = NOW()
       RETURNING *`,
      [
        cacheKey, normalizedUrl, httpStatus, finalUrl, pgJson(redirectChain || []),
        contentType, fetchMethod, safeHtml, htmlBytes, contentHash, pgJson(extraction || {}),
        expiresAt
      ]
    );
    return result.rows[0];
  }

  async recordCacheFailure({
    normalizedUrl, availability = 'unavailable', httpStatus = null, finalUrl = null,
    redirectChain = [], contentType = null, fetchMethod = null, failureReason, errorMessage,
    transient = false
  }) {
    const cacheKey = createHash('sha256').update(normalizedUrl).digest('hex');
    const result = await this.pool.query(
      `INSERT INTO ${SCHEMA}.crawl_cache
        (cache_key, normalized_url, availability, http_status, final_url, redirect_chain, content_type,
         fetch_method, failure_reason, error_message, transient_failure, consecutive_failures,
         last_checked_at)
       VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7, $8, $9, $10, $11, 1, NOW())
       ON CONFLICT (normalized_url) DO UPDATE SET
         cache_key = EXCLUDED.cache_key,
         availability = CASE WHEN EXCLUDED.transient_failure AND crawl_cache.availability = 'available'
                             THEN 'available' ELSE EXCLUDED.availability END,
         http_status = EXCLUDED.http_status,
         final_url = EXCLUDED.final_url,
         redirect_chain = EXCLUDED.redirect_chain,
         content_type = EXCLUDED.content_type,
         fetch_method = EXCLUDED.fetch_method,
         failure_reason = EXCLUDED.failure_reason,
         error_message = EXCLUDED.error_message,
         transient_failure = EXCLUDED.transient_failure,
         consecutive_failures = crawl_cache.consecutive_failures + 1,
         last_checked_at = NOW(),
         updated_at = NOW()
       RETURNING *`,
      [
        cacheKey, normalizedUrl, availability, httpStatus, finalUrl,
        pgJson(redirectChain || []), contentType, fetchMethod, failureReason, errorMessage, Boolean(transient)
      ]
    );
    return result.rows[0];
  }

  async getDnsCache(hostname, recordType) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.dns_cache WHERE hostname = $1 AND record_type = $2`,
      [hostname, recordType]
    );
    return result.rows[0] || null;
  }

  async upsertDnsCache({
    hostname, recordType, records = [], status, reason = null, expiresAt,
    transient = false, lastSuccessAt = null
  }) {
    await this.pool.query(
      `INSERT INTO ${SCHEMA}.dns_cache
        (hostname, record_type, records, status, reason, expires_at, transient,
         last_checked_at, last_success_at)
       VALUES ($1, $2, $3::jsonb, $4, $5, $6, $7, NOW(), $8)
       ON CONFLICT (hostname, record_type) DO UPDATE SET
         records = EXCLUDED.records,
         status = EXCLUDED.status,
         reason = EXCLUDED.reason,
         expires_at = EXCLUDED.expires_at,
         transient = EXCLUDED.transient,
         last_checked_at = NOW(),
         last_success_at = COALESCE(EXCLUDED.last_success_at, dns_cache.last_success_at),
         updated_at = NOW()`,
      [
        hostname, recordType, pgJson(records || []), status, reason,
        expiresAt, Boolean(transient), lastSuccessAt
      ]
    );
  }

  async findOrCreateEmail({
    emailId, normalizedEmail, originalValue, localPart, domain, registeredDomain,
    isExternalProvider, role, validationStatus = 'pending', syntaxValid = true
  }) {
    const result = await this.pool.query(
      `INSERT INTO ${SCHEMA}.emails
        (email_id, normalized_email, original_value, local_part, domain, registered_domain,
         is_external_provider, role, validation_status, syntax_valid)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
       ON CONFLICT (normalized_email) DO UPDATE SET
         last_seen_at = NOW(),
         updated_at = NOW(),
         original_value = COALESCE(emails.original_value, EXCLUDED.original_value)
       RETURNING *`,
      [
        emailId, normalizedEmail, pgText(originalValue) || normalizedEmail, pgText(localPart), domain,
        registeredDomain, Boolean(isExternalProvider), role, validationStatus, Boolean(syntaxValid)
      ]
    );
    return result.rows[0];
  }

  async getEmailById(emailId) {
    const result = await this.pool.query(`SELECT * FROM ${SCHEMA}.emails WHERE email_id = $1`, [emailId]);
    return result.rows[0] || null;
  }

  async getEmailByNormalized(normalizedEmail) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.emails WHERE normalized_email = $1`,
      [normalizedEmail]
    );
    return result.rows[0] || null;
  }

  async updateEmailQuality(emailId, qualityScore) {
    await this.pool.query(
      `UPDATE ${SCHEMA}.emails SET quality_score = GREATEST(quality_score, $2), updated_at = NOW()
       WHERE email_id = $1`,
      [emailId, qualityScore]
    );
  }

  async updateEmailQualityExact(emailId, qualityScore) {
    await this.pool.query(
      `UPDATE ${SCHEMA}.emails SET quality_score = GREATEST(quality_score, $2), updated_at = NOW()
       WHERE email_id = $1`,
      [emailId, qualityScore]
    );
  }

  async updateWebsiteEmailQuality(websiteId, emailId, qualityScore) {
    await this.pool.query(
      `UPDATE ${SCHEMA}.website_emails SET quality_score = GREATEST(quality_score, $3), updated_at = NOW()
       WHERE website_id = $1 AND email_id = $2`,
      [websiteId, emailId, qualityScore]
    );
  }

  async updateBusinessEmailQuality(businessId, emailId, qualityScore, associationScore) {
    await this.pool.query(
      `UPDATE ${SCHEMA}.business_emails SET
         quality_score = GREATEST(quality_score, $3),
         association_score = GREATEST(association_score, $4),
         updated_at = NOW()
       WHERE business_id = $1 AND email_id = $2`,
      [businessId, emailId, qualityScore, associationScore]
    );
  }

  async updateJobQualityBatch(emailBest, websiteBest, businessBest) {
    if (emailBest.size) {
      await this.pool.query(
        `UPDATE ${SCHEMA}.emails e SET
           quality_score = GREATEST(e.quality_score, scores.quality_score), updated_at = NOW()
         FROM UNNEST($1::uuid[], $2::double precision[]) AS scores(email_id, quality_score)
         WHERE e.email_id = scores.email_id AND scores.quality_score > e.quality_score`,
        [[...emailBest.keys()], [...emailBest.values()]]
      );
    }
    if (websiteBest.size) {
      const rows = [...websiteBest.values()];
      await this.pool.query(
        `UPDATE ${SCHEMA}.website_emails we SET
           quality_score = GREATEST(we.quality_score, scores.quality_score), updated_at = NOW()
         FROM UNNEST($1::uuid[], $2::uuid[], $3::double precision[])
           AS scores(website_id, email_id, quality_score)
         WHERE we.website_id = scores.website_id AND we.email_id = scores.email_id
           AND scores.quality_score > we.quality_score`,
        [rows.map(row => row.websiteId), rows.map(row => row.emailId), rows.map(row => row.score)]
      );
    }
    if (businessBest.size) {
      const rows = [...businessBest.values()];
      await this.pool.query(
        `UPDATE ${SCHEMA}.business_emails be SET
           quality_score = GREATEST(be.quality_score, scores.quality_score),
           association_score = GREATEST(be.association_score, scores.association_score),
           updated_at = NOW()
         FROM UNNEST($1::uuid[], $2::uuid[], $3::double precision[], $4::double precision[])
           AS scores(business_id, email_id, quality_score, association_score)
         WHERE be.business_id = scores.business_id AND be.email_id = scores.email_id
           AND (scores.quality_score > be.quality_score
             OR scores.association_score > be.association_score)`,
        [rows.map(row => row.businessId), rows.map(row => row.emailId),
          rows.map(row => row.score), rows.map(row => row.associationScore)]
      );
    }
  }

  async getJobQualityInputs(jobId, emailIds = null, { limit = 500, offset = 0 } = {}) {
    const result = await this.pool.query(
      `SELECT o.email_id, o.website_id, o.source_url, o.page_kind, o.extraction_method,
              o.website_task_id, o.page_task_id, wt.businesses,
              w.hostname, w.registered_domain AS website_registered_domain, w.path AS website_path,
              pt.metadata AS page_metadata,
              e.normalized_email, e.local_part, e.domain, e.registered_domain, e.role,
              e.is_external_provider, e.validation_status,
              be.business_id, be.status AS association_status, be.evidence, be.association_score
       FROM ${SCHEMA}.email_observations o
       JOIN ${SCHEMA}.emails e ON e.email_id = o.email_id
       JOIN ${SCHEMA}.website_tasks wt ON wt.task_id = o.website_task_id
       JOIN deduplication.websites w ON w.website_id = o.website_id
       LEFT JOIN ${SCHEMA}.page_tasks pt ON pt.page_task_id = o.page_task_id
       LEFT JOIN ${SCHEMA}.business_emails be
         ON be.email_id = o.email_id AND be.website_id = o.website_id
       WHERE o.job_id = $1 AND ($2::uuid[] IS NULL OR o.email_id = ANY($2::uuid[]))
       ORDER BY o.observation_id, be.business_id NULLS FIRST
       LIMIT $3 OFFSET $4`,
      [jobId, emailIds, limit, offset]
    );
    return result.rows;
  }

  async getJobQualityCounts(jobId, emailIds = null) {
    const result = await this.pool.query(
      `SELECT COUNT(DISTINCT o.email_id)::int AS emails,
              COUNT(DISTINCT (o.website_id, o.email_id))::int AS website_emails,
              COUNT(DISTINCT (be.business_id, o.email_id)) FILTER (WHERE be.business_id IS NOT NULL)::int AS business_emails
       FROM ${SCHEMA}.email_observations o
       LEFT JOIN ${SCHEMA}.business_emails be
         ON be.email_id = o.email_id AND be.website_id = o.website_id
       WHERE o.job_id = $1 AND ($2::uuid[] IS NULL OR o.email_id = ANY($2::uuid[]))`,
      [jobId, emailIds]
    );
    return { emails: result.rows[0].emails,
      websiteEmails: result.rows[0].website_emails,
      businessEmails: result.rows[0].business_emails };
  }

  async updateEmailValidation(emailId, result, { jobId = null, retrySeconds = 300 } = {}) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const updated = await client.query(
        `UPDATE ${SCHEMA}.emails SET
           validation_status = $2,
           validation_reason = $3,
           syntax_valid = $4,
           dns_status = $5,
           mx_status = $6,
           mail_route = $7,
           mx_records = $8::jsonb,
           validated_at = NOW(),
           next_validation_at = CASE WHEN $9::boolean THEN NOW() + ($10::int * INTERVAL '1 second') ELSE NULL END,
           updated_at = NOW()
         WHERE email_id = $1 RETURNING *`,
        [
          emailId, result.status, result.reason || null, Boolean(result.syntaxValid),
          result.dnsStatus || null, result.mxStatus || null, result.mailRoute || null,
          pgJson(result.mxRecords || []), Boolean(result.temporary),
          result.temporary ? Math.max(0, Number(retrySeconds) || 0) : 0
        ]
      );
      if (!updated.rows[0]) {
        await client.query('COMMIT');
        return null;
      }
      const attemptRow = await client.query(
        `SELECT COALESCE(MAX(attempt), 0) + 1 AS attempt FROM ${SCHEMA}.email_validations WHERE email_id = $1`,
        [emailId]
      );
      await client.query(
        `INSERT INTO ${SCHEMA}.email_validations
          (email_id, job_id, attempt, status, reason, syntax_valid, domain, dns_status, mx_status,
           mail_route, mx_records, a_records, temporary, cache_hit, duration_ms, details)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::jsonb, $12::jsonb, $13, $14, $15, $16::jsonb)`,
        [
          emailId, jobId, attemptRow.rows[0].attempt, result.status, result.reason || null,
          Boolean(result.syntaxValid), result.domain || null, result.dnsStatus || null,
          result.mxStatus || null, result.mailRoute || null, pgJson(result.mxRecords || []),
          pgJson(result.aRecords || []), Boolean(result.temporary), Boolean(result.cacheHit),
          result.durationMs ?? null, pgJson(result.details || {})
        ]
      );
      await client.query('COMMIT');
      return updated.rows[0];
    } catch (error) {
      await client.query('ROLLBACK').catch(() => {});
      throw error;
    } finally {
      client.release();
    }
  }

  async insertObservation({
    observationId = randomUUID(), emailId, jobId, websiteId, websiteTaskId, pageTaskId,
    sourceUrl, pageFinalUrl = null, pageKind = null, originalValue, extractionMethod,
    fetchMethod = null, context = {}
  }) {
    const result = await this.pool.query(
      `INSERT INTO ${SCHEMA}.email_observations
        (observation_id, email_id, job_id, website_id, website_task_id, page_task_id,
         source_url, page_final_url, page_kind, original_value, extraction_method,
         fetch_method, context, discovered_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13::jsonb, NOW())
       ON CONFLICT (job_id, website_id, source_url, email_id, extraction_method) DO NOTHING
       RETURNING *`,
      [
        observationId, emailId, jobId, websiteId, websiteTaskId, pageTaskId,
        pgText(sourceUrl), pgText(pageFinalUrl), pgText(pageKind), pgText(originalValue), extractionMethod,
        fetchMethod, pgJson(context || {})
      ]
    );
    return result.rows[0] || null;
  }

  async upsertWebsiteEmail({
    websiteId, emailId, bestSourceUrl, bestPageKind, bestExtractionMethod,
    qualityScore, observationCount = 0, lastJobId = null
  }) {
    await this.pool.query(
      `INSERT INTO ${SCHEMA}.website_emails
        (website_id, email_id, best_source_url, best_page_kind, best_extraction_method,
         quality_score, observation_count, last_job_id, first_seen_at, last_seen_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NOW(), NOW())
       ON CONFLICT (website_id, email_id) DO UPDATE SET
         best_source_url = CASE WHEN EXCLUDED.quality_score > website_emails.quality_score
                                THEN EXCLUDED.best_source_url ELSE website_emails.best_source_url END,
         best_page_kind = CASE WHEN EXCLUDED.quality_score > website_emails.quality_score
                               THEN EXCLUDED.best_page_kind ELSE website_emails.best_page_kind END,
         best_extraction_method = CASE WHEN EXCLUDED.quality_score > website_emails.quality_score
                                       THEN EXCLUDED.best_extraction_method ELSE website_emails.best_extraction_method END,
         quality_score = GREATEST(website_emails.quality_score, EXCLUDED.quality_score),
         observation_count = website_emails.observation_count + EXCLUDED.observation_count,
         last_job_id = COALESCE(EXCLUDED.last_job_id, website_emails.last_job_id),
         last_seen_at = NOW(),
         updated_at = NOW()`,
      [
        websiteId, emailId, bestSourceUrl, bestPageKind, bestExtractionMethod,
        qualityScore, observationCount, lastJobId
      ]
    );
  }

  async upsertBusinessEmail({
    businessId, emailId, websiteId, status, associationScore, qualityScore,
    evidence = {}, bestSourceUrl, bestPageKind, bestExtractionMethod,
    observationCount = 0, lastJobId = null
  }) {
    await this.pool.query(
      `INSERT INTO ${SCHEMA}.business_emails
        (business_id, email_id, website_id, status, association_score, quality_score,
         evidence, best_source_url, best_page_kind, best_extraction_method,
         observation_count, last_job_id, first_seen_at, last_seen_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8, $9, $10, $11, $12, NOW(), NOW())
       ON CONFLICT (business_id, email_id) DO UPDATE SET
         status = CASE
           WHEN ${associationStatusRankSql('EXCLUDED.status')} > ${associationStatusRankSql(`business_emails.status`)}
           THEN EXCLUDED.status ELSE business_emails.status END,
         website_id = CASE WHEN EXCLUDED.association_score >= business_emails.association_score
                           THEN COALESCE(EXCLUDED.website_id, business_emails.website_id)
                           ELSE business_emails.website_id END,
         association_score = GREATEST(business_emails.association_score, EXCLUDED.association_score),
         quality_score = GREATEST(business_emails.quality_score, EXCLUDED.quality_score),
         evidence = CASE WHEN EXCLUDED.association_score >= business_emails.association_score
                         THEN EXCLUDED.evidence ELSE business_emails.evidence END,
         best_source_url = CASE WHEN EXCLUDED.quality_score > business_emails.quality_score
                                THEN EXCLUDED.best_source_url ELSE business_emails.best_source_url END,
         best_page_kind = CASE WHEN EXCLUDED.quality_score > business_emails.quality_score
                               THEN EXCLUDED.best_page_kind ELSE business_emails.best_page_kind END,
         best_extraction_method = CASE WHEN EXCLUDED.quality_score > business_emails.quality_score
                                       THEN EXCLUDED.best_extraction_method ELSE business_emails.best_extraction_method END,
         observation_count = business_emails.observation_count + EXCLUDED.observation_count,
         last_job_id = COALESCE(EXCLUDED.last_job_id, business_emails.last_job_id),
         last_seen_at = NOW(),
         updated_at = NOW()`,
      [
        businessId, emailId, websiteId, status, associationScore, qualityScore,
        pgJson(evidence || {}), bestSourceUrl, bestPageKind, bestExtractionMethod,
        observationCount, lastJobId
      ]
    );
  }

  async getPendingEmailsForJob(jobId, limit = 200) {
    const result = await this.pool.query(
      `SELECT e.* FROM ${SCHEMA}.emails e
       WHERE (e.validation_status = 'pending'
              OR (e.validation_status = 'temporary_failure'
                  AND (e.next_validation_at IS NULL OR e.next_validation_at <= NOW())))
         AND EXISTS (SELECT 1 FROM ${SCHEMA}.email_observations o
                     WHERE o.job_id = $1 AND o.email_id = e.email_id)
       ORDER BY e.normalized_email LIMIT $2`,
      [jobId, limit]
    );
    return result.rows;
  }

  async getTemporaryEmailsForJob(jobId, limit = 100) {
    const result = await this.pool.query(
      `SELECT DISTINCT e.email_id, e.normalized_email FROM ${SCHEMA}.emails e
       JOIN ${SCHEMA}.email_observations o ON o.email_id = e.email_id
       WHERE o.job_id = $1 AND e.validation_status = 'temporary_failure'
       ORDER BY e.email_id LIMIT $2`, [jobId, limit]
    );
    return result.rows;
  }

  async recordAnomaly(jobId, code, details = {}, refs = {}) {
    const result = await this.pool.query(
      `INSERT INTO ${SCHEMA}.anomalies
        (job_id, website_id, website_task_id, page_task_id, email_id, code, details)
       VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb)
       RETURNING *`,
      [
        jobId || null, refs.websiteId || null, refs.websiteTaskId || null,
        refs.pageTaskId || null, refs.emailId || null, code, pgJson(details || {})
      ]
    );
    return result.rows[0];
  }

  async listWebsites({ country = null, city = null, domain = null, websiteId = null,
    sourceSessionId = null, planId = null, extractionStatus = null, taskStatus = null, isSocial = null,
    limit = 100, offset = 0 } = {}) {
    const params = [];
    const where = [];
    const add = (value) => {
      params.push(value);
      return `$${params.length}`;
    };
    if (websiteId) where.push(`w.website_id = ${add(websiteId)}::uuid`);
    if (domain) {
      const d = String(domain).toLowerCase().replace(/^www\./, '');
      where.push(`(w.registered_domain = ${add(d)} OR w.hostname = ${add(d)})`);
    }
    if (extractionStatus) where.push(`w.extraction_status = ${add(extractionStatus)}`);
    if (isSocial !== null && isSocial !== undefined) where.push(`w.is_social = ${add(Boolean(isSocial))}`);
    const businessConditions = [];
    if (country) businessConditions.push(`b.country_code = ${add(normalizeCountryCode(country))}`);
    if (city) {
      const c = String(city);
      businessConditions.push(`(LOWER(b.city) = LOWER(${add(c)}) OR b.normalized_city = ${add(normalizeCity(c))})`);
    }
    addBusinessProvenanceConditions(businessConditions, add, 'b', {
      sourceSessionId,
      planId
    });
    if (businessConditions.length) {
      where.push(`EXISTS (
        SELECT 1 FROM deduplication.business_websites bwf
        JOIN deduplication.businesses b ON b.business_id = bwf.business_id AND b.status = 'active'
        WHERE bwf.website_id = w.website_id AND ${businessConditions.join(' AND ')}
      )`);
    }
    if (taskStatus) {
      where.push(`lt.status = ${add(taskStatus)}`);
    }
    const whereSql = where.length ? `WHERE ${where.join(' AND ')}` : '';
    const baseFrom = `
      FROM deduplication.websites w
      LEFT JOIN LATERAL (
        SELECT wt.task_id, wt.job_id, wt.status, wt.termination_reason, wt.failure_reason,
               wt.pages_completed, wt.pages_failed, wt.emails_found, wt.updated_at
        FROM ${SCHEMA}.website_tasks wt
        WHERE wt.website_id = w.website_id
        ORDER BY wt.created_at DESC LIMIT 1
      ) lt ON TRUE`;
    const count = await this.pool.query(
      `SELECT COUNT(*)::int AS total ${baseFrom} ${whereSql}`,
      params
    );
    const rows = await this.pool.query(
      `SELECT w.*,
              (SELECT COUNT(*)::int FROM ${SCHEMA}.website_emails we WHERE we.website_id = w.website_id) AS email_count,
              (SELECT COUNT(DISTINCT bw.business_id)::int FROM deduplication.business_websites bw
               JOIN deduplication.businesses b ON b.business_id = bw.business_id AND b.status = 'active'
               WHERE bw.website_id = w.website_id) AS business_count,
              lt.task_id AS latest_task_id, lt.job_id AS latest_job_id, lt.status AS latest_task_status,
              lt.termination_reason, lt.failure_reason AS latest_failure_reason,
              lt.pages_completed AS latest_pages_completed, lt.pages_failed AS latest_pages_failed,
              lt.emails_found AS latest_emails_found, lt.updated_at AS latest_task_updated_at
       ${baseFrom} ${whereSql}
       ORDER BY w.normalized_url ASC, w.website_id ASC
       LIMIT ${add(limit)} OFFSET ${add(offset)}`,
      params
    );
    return { total: count.rows[0].total, items: rows.rows.map(websiteRowToJson) };
  }

  async getWebsiteRow(websiteId) {
    const result = await this.pool.query(
      `SELECT w.*,
              (SELECT COUNT(*)::int FROM ${SCHEMA}.website_emails we WHERE we.website_id = w.website_id) AS email_count,
              (SELECT COUNT(DISTINCT bw.business_id)::int FROM deduplication.business_websites bw
               JOIN deduplication.businesses b ON b.business_id = bw.business_id AND b.status = 'active'
               WHERE bw.website_id = w.website_id) AS business_count
       FROM deduplication.websites w WHERE w.website_id = $1`,
      [websiteId]
    );
    return result.rows[0] || null;
  }

  async listWebsiteEmails(websiteId, { limit = 100, offset = 0 } = {}) {
    const website = await this.getWebsiteRow(websiteId);
    if (!website) return null;
    const total = await this.pool.query(
      `SELECT COUNT(*)::int AS total FROM ${SCHEMA}.website_emails WHERE website_id = $1`,
      [websiteId]
    );
    const rows = await this.pool.query(
      `SELECT e.*, we.best_source_url, we.best_page_kind, we.best_extraction_method,
              we.observation_count, we.quality_score AS website_quality_score,
              we.first_seen_at AS website_first_seen_at, we.last_seen_at AS website_last_seen_at,
              COALESCE((
                SELECT jsonb_agg(jsonb_build_object(
                  'businessId', be.business_id,
                  'canonicalName', b.canonical_name,
                  'status', be.status,
                  'associationScore', be.association_score,
                  'qualityScore', be.quality_score,
                  'evidence', be.evidence
                ) ORDER BY be.quality_score DESC)
                FROM ${SCHEMA}.business_emails be
                LEFT JOIN deduplication.businesses b ON b.business_id = be.business_id
                WHERE be.email_id = e.email_id AND be.website_id = we.website_id
              ), '[]'::jsonb) AS associations
       FROM ${SCHEMA}.website_emails we
       JOIN ${SCHEMA}.emails e ON e.email_id = we.email_id
       WHERE we.website_id = $1
       ORDER BY we.quality_score DESC, e.quality_score DESC, e.normalized_email ASC
       LIMIT $2 OFFSET $3`,
      [websiteId, limit, offset]
    );
    const tasks = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.website_tasks WHERE website_id = $1 ORDER BY created_at DESC LIMIT 20`,
      [websiteId]
    );
    const businesses = await this.pool.query(
      `SELECT b.* FROM deduplication.businesses b
       JOIN deduplication.business_websites bw ON bw.business_id = b.business_id
       WHERE bw.website_id = $1 AND b.status = 'active'
       ORDER BY b.canonical_name, b.business_id`,
      [websiteId]
    );
    return {
      website: websiteRowToJson(website),
      businesses: businesses.rows.map(businessSummaryToJson),
      tasks: tasks.rows.map(websiteTaskToJson),
      total: total.rows[0].total,
      items: rows.rows.map((row) => ({
        ...emailToJson(row),
        sourceUrl: row.best_source_url,
        pageKind: row.best_page_kind,
        extractionMethod: row.best_extraction_method,
        observationCount: row.observation_count,
        websiteQualityScore: Number(row.website_quality_score || 0),
        associations: row.associations || []
      }))
    };
  }

  async listEmails({
    country = null, city = null, businessId = null, websiteId = null,
    sourceSessionId = null, planId = null, validationStatus = null, jobId = null, role = null,
    associationStatus = null, q = null, limit = 100, offset = 0
  } = {}) {
    const params = [];
    const where = [];
    const add = (value) => {
      params.push(value);
      return `$${params.length}`;
    };
    if (validationStatus) where.push(`e.validation_status = ${add(validationStatus)}`);
    if (role) where.push(`e.role = ${add(role)}`);
    if (q) where.push(`e.normalized_email ILIKE ${add(`%${String(q)}%`)}`);
    if (businessId) {
      where.push(`EXISTS (SELECT 1 FROM ${SCHEMA}.business_emails bef
        WHERE bef.email_id = e.email_id AND bef.business_id = ${add(businessId)}::uuid)`);
    }
    if (websiteId) {
      where.push(`EXISTS (SELECT 1 FROM ${SCHEMA}.website_emails wef
        WHERE wef.email_id = e.email_id AND wef.website_id = ${add(websiteId)}::uuid)`);
    }
    if (jobId) {
      where.push(`EXISTS (SELECT 1 FROM ${SCHEMA}.email_observations ofj
        WHERE ofj.email_id = e.email_id AND ofj.job_id = ${add(jobId)}::uuid)`);
    }
    if (associationStatus) {
      where.push(`EXISTS (SELECT 1 FROM ${SCHEMA}.business_emails beas
        WHERE beas.email_id = e.email_id AND beas.status = ${add(associationStatus)})`);
    }
    const businessConditions = [];
    if (country) businessConditions.push(`b.country_code = ${add(normalizeCountryCode(country))}`);
    if (city) {
      const c = String(city);
      businessConditions.push(`(LOWER(b.city) = LOWER(${add(c)}) OR b.normalized_city = ${add(normalizeCity(c))})`);
    }
    addBusinessProvenanceConditions(businessConditions, add, 'b', {
      sourceSessionId,
      planId
    });
    if (businessConditions.length) {
      where.push(`EXISTS (
        SELECT 1 FROM ${SCHEMA}.business_emails bec
        JOIN deduplication.businesses b ON b.business_id = bec.business_id AND b.status = 'active'
        WHERE bec.email_id = e.email_id AND ${businessConditions.join(' AND ')}
      )`);
    }
    const whereSql = where.length ? `WHERE ${where.join(' AND ')}` : '';
    const count = await this.pool.query(
      `SELECT COUNT(*)::int AS total FROM ${SCHEMA}.emails e ${whereSql}`,
      params
    );
    const rows = await this.pool.query(
      `SELECT e.*,
              (SELECT COUNT(*)::int FROM ${SCHEMA}.email_observations o WHERE o.email_id = e.email_id) AS observation_count,
              (SELECT COUNT(*)::int FROM ${SCHEMA}.website_emails we WHERE we.email_id = e.email_id) AS website_count,
              (SELECT COUNT(*)::int FROM ${SCHEMA}.business_emails be WHERE be.email_id = e.email_id) AS business_count,
              (SELECT COUNT(*)::int FROM ${SCHEMA}.business_emails be
               WHERE be.email_id = e.email_id AND be.status IN ('confirmed', 'likely')) AS qualified_business_count,
              (SELECT COUNT(*)::int FROM ${SCHEMA}.business_emails be
               WHERE be.email_id = e.email_id AND be.status = 'uncertain') AS uncertain_business_count
       FROM ${SCHEMA}.emails e ${whereSql}
       ORDER BY e.quality_score DESC, e.normalized_email ASC
       LIMIT ${add(limit)} OFFSET ${add(offset)}`,
      params
    );
    return {
      total: count.rows[0].total,
      items: rows.rows.map((row) => ({
        ...emailToJson(row),
        observationCount: row.observation_count,
        websiteCount: row.website_count,
        businessCount: row.business_count,
        qualifiedBusinessCount: row.qualified_business_count,
        uncertainBusinessCount: row.uncertain_business_count
      }))
    };
  }

  async getEmailDetail(emailId) {
    const emailResult = await this.pool.query(`SELECT * FROM ${SCHEMA}.emails WHERE email_id = $1`, [emailId]);
    const row = emailResult.rows[0];
    if (!row) return null;
    const [observations, validations, associations, websites] = await Promise.all([
      this.pool.query(
        `SELECT o.*, w.normalized_url AS website_url
         FROM ${SCHEMA}.email_observations o
         LEFT JOIN deduplication.websites w ON w.website_id = o.website_id
         WHERE o.email_id = $1 ORDER BY o.discovered_at DESC, o.observation_id
         LIMIT 500`,
        [emailId]
      ),
      this.pool.query(
        `SELECT * FROM ${SCHEMA}.email_validations WHERE email_id = $1
         ORDER BY created_at DESC, validation_id DESC LIMIT 50`,
        [emailId]
      ),
      this.pool.query(
        `SELECT be.*, b.canonical_name, b.country_code, b.city, b.place_id_primary,
                w.normalized_url AS website_url
         FROM ${SCHEMA}.business_emails be
         LEFT JOIN deduplication.businesses b ON b.business_id = be.business_id
         LEFT JOIN deduplication.websites w ON w.website_id = be.website_id
         WHERE be.email_id = $1 ORDER BY be.quality_score DESC, be.business_id`,
        [emailId]
      ),
      this.pool.query(
        `SELECT we.*, w.normalized_url, w.hostname, w.registered_domain
         FROM ${SCHEMA}.website_emails we
         LEFT JOIN deduplication.websites w ON w.website_id = we.website_id
         WHERE we.email_id = $1 ORDER BY we.quality_score DESC, we.website_id`,
        [emailId]
      )
    ]);
    return {
      ...emailToJson(row),
      observations: observations.rows.map((obs) => ({
        ...observationToJson(obs),
        websiteUrl: obs.website_url
      })),
      validations: validations.rows.map((validation) => ({
        validationId: validation.validation_id,
        jobId: validation.job_id,
        attempt: validation.attempt,
        status: validation.status,
        reason: validation.reason,
        syntaxValid: validation.syntax_valid,
        domain: validation.domain,
        dnsStatus: validation.dns_status,
        mxStatus: validation.mx_status,
        mailRoute: validation.mail_route,
        mxRecords: validation.mx_records || [],
        aRecords: validation.a_records || [],
        temporary: validation.temporary,
        cacheHit: validation.cache_hit,
        durationMs: validation.duration_ms,
        details: validation.details || {},
        createdAt: validation.created_at
      })),
      associations: associations.rows.map((assoc) => ({
        businessId: assoc.business_id,
        canonicalName: assoc.canonical_name,
        countryCode: assoc.country_code,
        city: assoc.city,
        placeId: assoc.place_id_primary,
        websiteId: assoc.website_id,
        websiteUrl: assoc.website_url,
        status: assoc.status,
        associationScore: Number(assoc.association_score || 0),
        qualityScore: Number(assoc.quality_score || 0),
        evidence: assoc.evidence || {},
        sourceUrl: assoc.best_source_url,
        pageKind: assoc.best_page_kind,
        extractionMethod: assoc.best_extraction_method,
        observationCount: assoc.observation_count
      })),
      websites: websites.rows.map((website) => ({
        websiteId: website.website_id,
        normalizedUrl: website.normalized_url,
        hostname: website.hostname,
        registeredDomain: website.registered_domain,
        bestSourceUrl: website.best_source_url,
        bestPageKind: website.best_page_kind,
        bestExtractionMethod: website.best_extraction_method,
        qualityScore: Number(website.quality_score || 0),
        observationCount: website.observation_count
      }))
    };
  }

  async listBusinessEmails(businessId, { status = null, limit = 100, offset = 0 } = {}) {
    const businessResult = await this.pool.query(
      `SELECT * FROM deduplication.businesses WHERE business_id = $1 AND status = 'active'`,
      [businessId]
    );
    const business = businessResult.rows[0];
    if (!business) return null;
    const params = [businessId];
    let where = 'be.business_id = $1';
    if (status) {
      params.push(status);
      where += ` AND be.status = $${params.length}`;
    }
    const count = await this.pool.query(
      `SELECT COUNT(*)::int AS total FROM ${SCHEMA}.business_emails be WHERE ${where}`,
      params
    );
    const statusCounts = await this.pool.query(
      `SELECT status, COUNT(*)::int AS count FROM ${SCHEMA}.business_emails
       WHERE business_id = $1 GROUP BY status`,
      [businessId]
    );
    const rows = await this.pool.query(
      `SELECT be.*, e.normalized_email, e.original_value, e.local_part, e.domain, e.registered_domain,
              e.is_external_provider, e.role, e.validation_status, e.validation_reason,
              e.syntax_valid, e.dns_status, e.mx_status, e.mail_route, e.mx_records,
              e.validated_at, e.next_validation_at, e.quality_score AS email_quality_score,
              e.first_seen_at AS email_first_seen_at, e.last_seen_at AS email_last_seen_at,
              e.created_at AS email_created_at, e.updated_at AS email_updated_at,
              w.normalized_url AS website_url, w.hostname AS website_hostname
       FROM ${SCHEMA}.business_emails be
       JOIN ${SCHEMA}.emails e ON e.email_id = be.email_id
       LEFT JOIN deduplication.websites w ON w.website_id = be.website_id
       WHERE ${where}
       ORDER BY be.quality_score DESC, e.quality_score DESC, e.normalized_email ASC
       LIMIT $${params.length + 1} OFFSET $${params.length + 2}`,
      [...params, limit, offset]
    );
    const allQualified = await this.pool.query(
      `SELECT be.business_id, be.email_id, be.status, be.association_score, be.quality_score,
              e.normalized_email, e.validation_status, e.role
       FROM ${SCHEMA}.business_emails be
       JOIN ${SCHEMA}.emails e ON e.email_id = be.email_id
       WHERE be.business_id = $1 AND be.status IN ('confirmed', 'likely')
         AND e.validation_status = 'domain_valid' AND e.role NOT IN ('no_reply', 'technical')
       ORDER BY be.quality_score DESC, e.quality_score DESC, e.normalized_email ASC
       LIMIT 1`,
      [businessId]
    );
    const preferred = allQualified.rows[0] || null;
    const countsByStatus = { confirmed: 0, likely: 0, uncertain: 0, rejected: 0 };
    for (const row of statusCounts.rows) countsByStatus[row.status] = row.count;
    return {
      business: businessSummaryToJson(business),
      countsByStatus,
      preferredEmail: preferred ? {
        emailId: preferred.email_id,
        normalizedEmail: preferred.normalized_email,
        validationStatus: preferred.validation_status,
        associationStatus: preferred.status,
        qualityScore: Number(preferred.quality_score || 0)
      } : null,
      total: count.rows[0].total,
      items: rows.rows.map((row) => ({
        emailId: row.email_id,
        normalizedEmail: row.normalized_email,
        originalValue: row.original_value,
        role: row.role,
        isExternalProvider: row.is_external_provider,
        validationStatus: row.validation_status,
        validationReason: row.validation_reason,
        dnsStatus: row.dns_status,
        mxStatus: row.mx_status,
        mailRoute: row.mail_route,
        validatedAt: row.validated_at,
        mailboxVerified: false,
        deliverabilityClaimed: false,
        qualityScore: Number(row.quality_score || 0),
        emailQualityScore: Number(row.email_quality_score || 0),
        associationStatus: row.status,
        associationScore: Number(row.association_score || 0),
        evidence: row.evidence || {},
        sourceUrl: row.best_source_url,
        pageKind: row.best_page_kind,
        extractionMethod: row.best_extraction_method,
        observationCount: row.observation_count,
        websiteId: row.website_id,
        websiteUrl: row.website_url,
        isPreferred: Boolean(preferred && preferred.email_id === row.email_id)
      }))
    };
  }

  async listLeads({
    country = null, city = null, businessId = null, websiteId = null,
    sourceSessionId = null, planId = null, jobId = null, validationStatus = 'domain_valid',
    minScore = null, limit = 100, offset = 0
  } = {}) {
    const params = [];
    const where = [];
    const add = (value) => {
      params.push(value);
      return `$${params.length}`;
    };
    const validationParam = add(validationStatus || 'domain_valid');
    const minScoreParam = add(minScore);
    where.push(`b.status = 'active'`);
    if (country) where.push(`b.country_code = ${add(normalizeCountryCode(country))}`);
    if (city) {
      const c = String(city);
      where.push(`(LOWER(b.city) = LOWER(${add(c)}) OR b.normalized_city = ${add(normalizeCity(c))})`);
    }
    addBusinessProvenanceConditions(where, add, 'b', {
      sourceSessionId,
      planId
    });
    if (businessId) where.push(`b.business_id = ${add(businessId)}::uuid`);
    if (websiteId) where.push(`be.website_id = ${add(websiteId)}::uuid`);
    const jobCondition = jobId
      ? `AND EXISTS (SELECT 1 FROM ${SCHEMA}.email_observations o
                     WHERE o.email_id = e2.email_id AND o.job_id = ${add(jobId)}::uuid
                       AND o.website_id = be2.website_id)`
      : '';
    const whereSql = where.length ? `WHERE ${where.join(' AND ')}` : '';
    const lateral = `
      JOIN LATERAL (
        SELECT be2.* FROM ${SCHEMA}.business_emails be2
        JOIN ${SCHEMA}.emails e2 ON e2.email_id = be2.email_id
        WHERE be2.business_id = b.business_id
          AND be2.status IN ('confirmed', 'likely')
          AND e2.role NOT IN ('no_reply', 'technical')
          AND (${validationParam}::text = 'all' OR e2.validation_status = ${validationParam}::text)
          AND (${minScoreParam}::double precision IS NULL OR be2.quality_score >= ${minScoreParam}::double precision)
          ${jobCondition}
        ORDER BY be2.quality_score DESC, e2.quality_score DESC, e2.normalized_email ASC
        LIMIT 1
      ) be ON TRUE`;
    const fromSql = `
      FROM deduplication.businesses b
      ${lateral}
      JOIN ${SCHEMA}.emails e ON e.email_id = be.email_id
      LEFT JOIN deduplication.websites w ON w.website_id = be.website_id`;
    // Counting qualified businesses does not need to sort and fetch each
    // business's preferred email. A website filter is applied after choosing
    // that email, so retain the lateral selection for that case.
    const countFrom = websiteId ? `FROM deduplication.businesses b ${lateral}`
      : `FROM deduplication.businesses b`;
    const countEligibility = websiteId ? '' : ` AND EXISTS (
      SELECT 1 FROM ${SCHEMA}.business_emails be2
      JOIN ${SCHEMA}.emails e2 ON e2.email_id = be2.email_id
      WHERE be2.business_id = b.business_id
        AND be2.status IN ('confirmed', 'likely')
        AND e2.role NOT IN ('no_reply', 'technical')
        AND (${validationParam}::text = 'all' OR e2.validation_status = ${validationParam}::text)
        AND (${minScoreParam}::double precision IS NULL OR be2.quality_score >= ${minScoreParam}::double precision)
        ${jobCondition}
    )`;
    const count = await this.pool.query(
      `SELECT COUNT(*)::int AS total ${countFrom} ${whereSql}${countEligibility}`,
      params
    );
    const rows = await this.pool.query(
      `SELECT b.*, e.email_id, e.normalized_email, e.original_value, e.local_part, e.domain,
              e.registered_domain, e.is_external_provider, e.role, e.validation_status,
              e.validation_reason, e.syntax_valid, e.dns_status, e.mx_status, e.mail_route,
              e.mx_records, e.validated_at, e.next_validation_at, e.quality_score AS email_quality_score,
              e.first_seen_at AS email_first_seen_at, e.last_seen_at AS email_last_seen_at,
              e.created_at AS email_created_at, e.updated_at AS email_updated_at,
              be.status AS association_status, be.association_score,
              be.quality_score AS association_quality_score, be.website_id,
              be.best_source_url, be.best_page_kind, be.best_extraction_method,
              be.evidence, be.observation_count, be.last_job_id,
              w.normalized_url AS website_url, w.hostname AS website_hostname,
              w.registered_domain AS website_registered_domain, w.is_social AS website_is_social
       ${fromSql} ${whereSql}
       ORDER BY be.quality_score DESC, b.canonical_name ASC, b.business_id ASC
       LIMIT ${add(limit)} OFFSET ${add(offset)}`,
      params
    );
    return {
      total: count.rows[0].total,
      items: rows.rows.map((row) => ({
        businessId: row.business_id,
        companyName: row.canonical_name,
        countryCode: row.country_code,
        city: row.city,
        address: row.address,
        phone: row.phone_primary,
        placeId: row.place_id_primary,
        placeIdReliable: row.place_id_reliable,
        category: row.category,
        latitude: row.latitude,
        longitude: row.longitude,
        website: row.website_url ? {
          websiteId: row.website_id,
          normalizedUrl: row.website_url,
          hostname: row.website_hostname,
          registeredDomain: row.website_registered_domain,
          isSocial: row.website_is_social
        } : null,
        preferredEmail: {
          emailId: row.email_id,
          email: row.normalized_email,
          originalValue: row.original_value,
          role: row.role,
          isExternalProvider: row.is_external_provider,
          validationStatus: row.validation_status,
          validationReason: row.validation_reason,
          mailboxVerified: false,
          deliverabilityClaimed: false,
          associationStatus: row.association_status,
          associationScore: Number(row.association_score || 0),
          qualityScore: Number(row.association_quality_score || 0),
          emailQualityScore: Number(row.email_quality_score || 0),
          evidence: row.evidence || {},
          sourceUrl: row.best_source_url,
          pageKind: row.best_page_kind,
          extractionMethod: row.best_extraction_method,
          observationCount: row.observation_count
        },
        emailValidationStatus: row.validation_status,
        sourceUrl: row.best_source_url
      }))
    };
  }

  async listAnomalies({ jobId = null, websiteId = null, code = null, limit = 100, offset = 0 } = {}) {
    const params = [];
    const where = [];
    const add = (value) => {
      params.push(value);
      return `$${params.length}`;
    };
    if (jobId) where.push(`job_id = ${add(jobId)}::uuid`);
    if (websiteId) where.push(`website_id = ${add(websiteId)}::uuid`);
    if (code) where.push(`code = ${add(code)}`);
    const whereSql = where.length ? `WHERE ${where.join(' AND ')}` : '';
    const count = await this.pool.query(
      `SELECT COUNT(*)::int AS total FROM ${SCHEMA}.anomalies ${whereSql}`,
      params
    );
    const rows = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.anomalies ${whereSql}
       ORDER BY anomaly_id ASC LIMIT ${add(limit)} OFFSET ${add(offset)}`,
      params
    );
    return {
      total: count.rows[0].total,
      items: rows.rows.map((row) => ({
        anomalyId: row.anomaly_id,
        jobId: row.job_id,
        websiteId: row.website_id,
        websiteTaskId: row.website_task_id,
        pageTaskId: row.page_task_id,
        emailId: row.email_id,
        code: row.code,
        details: row.details || {},
        createdAt: row.created_at
      }))
    };
  }

  async getJobLiveMetrics(jobId) {
    const result = await this.pool.query(
      `WITH website_stats AS (
         SELECT COUNT(*)::int AS websites_total,
           COUNT(*) FILTER (WHERE status = 'pending')::int AS websites_pending,
           COUNT(*) FILTER (WHERE status = 'running')::int AS websites_running,
           COUNT(*) FILTER (WHERE status = 'completed')::int AS websites_completed,
           COUNT(*) FILTER (WHERE status = 'failed')::int AS websites_failed,
           COUNT(*) FILTER (WHERE status = 'deferred')::int AS websites_deferred,
           COUNT(*) FILTER (WHERE status = 'skipped')::int AS websites_skipped,
           COUNT(*) FILTER (WHERE is_social)::int AS websites_social,
           COUNT(DISTINCT website_id)::int AS websites_discovered,
           COUNT(DISTINCT registered_domain)::int AS unique_domains
         FROM ${SCHEMA}.website_tasks WHERE job_id = $1
       ), page_stats AS (
         SELECT COUNT(*)::int AS pages_discovered,
           COUNT(*) FILTER (WHERE status = 'pending')::int AS pages_pending,
           COUNT(*) FILTER (WHERE status = 'running')::int AS pages_running,
           COUNT(*) FILTER (WHERE status = 'completed')::int AS pages_completed,
           COUNT(*) FILTER (WHERE status = 'failed')::int AS pages_failed,
           COUNT(*) FILTER (WHERE status = 'skipped')::int AS pages_skipped,
           COUNT(*) FILTER (WHERE status = 'deferred')::int AS pages_deferred,
           COUNT(*) FILTER (WHERE cache_hit = TRUE)::int AS cache_hits,
           COUNT(*) FILTER (WHERE fetch_method = 'browser')::int AS browser_pages,
           COUNT(*) FILTER (WHERE fetch_method = 'http')::int AS http_pages,
           COUNT(*) FILTER (WHERE fetch_method = 'cache')::int AS cache_pages,
           COALESCE(SUM(response_bytes), 0)::bigint AS bytes_downloaded,
           COALESCE(AVG(elapsed_ms), 0)::double precision AS avg_page_elapsed_ms
         FROM ${SCHEMA}.page_tasks WHERE job_id = $1
       ), observation_stats AS (
         SELECT COUNT(*)::int AS raw_email_occurrences,
           COUNT(DISTINCT email_id)::int AS unique_emails,
           COUNT(DISTINCT website_id)::int AS websites_with_emails
         FROM ${SCHEMA}.email_observations WHERE job_id = $1
       ), job_emails AS MATERIALIZED (
         SELECT DISTINCT email_id FROM ${SCHEMA}.email_observations WHERE job_id = $1
       ), email_validation AS MATERIALIZED (
         SELECT e.email_id, e.validation_status, e.next_validation_at
         FROM job_emails je JOIN ${SCHEMA}.emails e ON e.email_id = je.email_id
       ), validation_stats AS (
         SELECT COUNT(*) FILTER (WHERE e.validation_status = 'pending'
           OR (e.validation_status = 'temporary_failure'
             AND (e.next_validation_at IS NULL OR e.next_validation_at <= NOW())))::int AS validation_backlog,
           COUNT(*) FILTER (WHERE e.validation_status = 'temporary_failure'
             AND e.next_validation_at > NOW())::int AS validation_deferred
         FROM email_validation e
       ), association_stats AS (
         SELECT COUNT(DISTINCT be.business_id) FILTER (WHERE be.status IN ('confirmed', 'likely'))::int
             AS businesses_with_emails,
           COUNT(DISTINCT be.business_id) FILTER (WHERE be.status IN ('confirmed', 'likely')
             AND e.validation_status = 'domain_valid')::int AS businesses_with_valid_emails,
           COUNT(DISTINCT be.business_id) FILTER (WHERE be.status = 'uncertain')::int
             AS businesses_with_uncertain_emails,
           COUNT(*) FILTER (WHERE be.status = 'uncertain')::int AS uncertain_associations
         FROM ${SCHEMA}.email_observations o
         JOIN ${SCHEMA}.business_emails be ON be.email_id = o.email_id AND be.website_id = o.website_id
         LEFT JOIN email_validation e ON e.email_id = be.email_id
         WHERE o.job_id = $1
       )
       SELECT website_stats.*, page_stats.*, observation_stats.*, validation_stats.*,
         association_stats.*,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.anomalies WHERE job_id = $1) AS anomalies
       FROM website_stats CROSS JOIN page_stats CROSS JOIN observation_stats
         CROSS JOIN validation_stats CROSS JOIN association_stats`,
      [jobId]
    );
    const validation = await this.pool.query(
      `SELECT e.validation_status, COUNT(DISTINCT e.email_id)::int AS count
       FROM ${SCHEMA}.emails e
       JOIN ${SCHEMA}.email_observations o ON o.email_id = e.email_id
       WHERE o.job_id = $1
       GROUP BY e.validation_status`,
      [jobId]
    );
    const anomalies = await this.pool.query(
      `SELECT code, COUNT(*)::int AS count FROM ${SCHEMA}.anomalies
       WHERE job_id = $1 GROUP BY code ORDER BY code`,
      [jobId]
    );
    const terminations = await this.pool.query(
      `SELECT COALESCE(termination_reason, 'unspecified') AS reason, COUNT(*)::int AS count
       FROM ${SCHEMA}.website_tasks WHERE job_id = $1 AND status IN ('completed', 'failed', 'deferred', 'skipped')
       GROUP BY 1 ORDER BY 1`,
      [jobId]
    );
    return {
      ...result.rows[0],
      validationByStatus: Object.fromEntries(validation.rows.map((row) => [row.validation_status, row.count])),
      anomaliesByCode: Object.fromEntries(anomalies.rows.map((row) => [row.code, row.count])),
      terminationReasons: Object.fromEntries(terminations.rows.map((row) => [row.reason, row.count]))
    };
  }

  async claimLeadEvents(claimToken, limit, leaseSeconds) {
    const result = await this.pool.query(
      `WITH due AS (
         SELECT event_id FROM ${SCHEMA}.lead_outbox
         WHERE published_at IS NULL AND next_attempt_at <= NOW()
           AND (lease_expires_at IS NULL OR lease_expires_at <= NOW())
         ORDER BY event_sequence
         FOR UPDATE SKIP LOCKED LIMIT $2
       )
       UPDATE ${SCHEMA}.lead_outbox o
       SET claim_token = $1, lease_expires_at = NOW() + ($3::int * INTERVAL '1 second')
       FROM due WHERE o.event_id = due.event_id RETURNING o.*`,
      [claimToken, limit, leaseSeconds]
    );
    return result.rows.sort((a, b) =>
      BigInt(a.event_sequence) < BigInt(b.event_sequence) ? -1
        : BigInt(a.event_sequence) > BigInt(b.event_sequence) ? 1 : 0);
  }

  async markLeadEventPublished(eventId, claimToken) {
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.lead_outbox SET published_at = NOW(),
         claim_token = NULL, lease_expires_at = NULL, last_error = NULL
       WHERE event_id = $1 AND claim_token = $2 AND published_at IS NULL
       RETURNING event_id`,
      [eventId, claimToken]
    );
    return result.rowCount === 1;
  }

  async retryLeadEvent(eventId, claimToken, error, delayMs) {
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.lead_outbox SET attempts = attempts + 1,
         next_attempt_at = NOW() + ($4::int * INTERVAL '1 millisecond'),
         claim_token = NULL, lease_expires_at = NULL, last_error = $3
       WHERE event_id = $1 AND claim_token = $2 AND published_at IS NULL
       RETURNING event_id`,
      [eventId, claimToken, String(error).slice(0, 2000), delayMs]
    );
    return result.rowCount === 1;
  }

  async getServiceMetrics() {
    const result = await this.pool.query(
      `SELECT
         (SELECT COUNT(*)::int FROM deduplication.websites) AS m06_websites,
         (SELECT COUNT(*)::int FROM deduplication.businesses WHERE status = 'active') AS m06_businesses,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.jobs) AS jobs,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.jobs WHERE status = 'running') AS jobs_running,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.jobs WHERE status = 'paused') AS jobs_paused,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.jobs WHERE status = 'completed') AS jobs_completed,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.jobs WHERE status = 'failed') AS jobs_failed,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.website_tasks) AS website_tasks,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.website_tasks WHERE status = 'completed') AS website_tasks_completed,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.page_tasks) AS page_tasks,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.page_tasks WHERE status = 'completed') AS page_tasks_completed,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.emails) AS emails,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.email_observations) AS email_observations,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.business_emails) AS business_emails,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.business_emails WHERE status = 'uncertain') AS uncertain_associations,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.website_emails) AS website_emails,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.anomalies) AS anomalies,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.crawl_cache) AS cache_entries,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.crawl_cache
          WHERE availability = 'available' AND last_success_at IS NOT NULL
            AND (expires_at IS NULL OR expires_at > NOW())) AS cache_fresh_entries,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.dns_cache) AS dns_cache_entries,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.dns_cache WHERE expires_at > NOW()) AS dns_cache_fresh_entries`
    );
    const validation = await this.pool.query(
      `SELECT validation_status, COUNT(*)::int AS count FROM ${SCHEMA}.emails GROUP BY validation_status`
    );
    const associations = await this.pool.query(
      `SELECT status, COUNT(*)::int AS count FROM ${SCHEMA}.business_emails GROUP BY status`
    );
    return {
      ...result.rows[0],
      validationByStatus: Object.fromEntries(validation.rows.map((row) => [row.validation_status, row.count])),
      associationsByStatus: Object.fromEntries(associations.rows.map((row) => [row.status, row.count]))
    };
  }

  async getRegistrySummary() {
    const result = await this.pool.query(
      `SELECT
         (SELECT COUNT(*)::int FROM ${SCHEMA}.emails) AS emails,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.email_observations) AS observations,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.website_emails) AS website_emails,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.business_emails) AS business_emails,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.business_emails WHERE status IN ('confirmed', 'likely')) AS qualified_associations,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.business_emails WHERE status = 'uncertain') AS uncertain_associations,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.anomalies) AS anomalies`
    );
    return result.rows[0];
  }
}

async function runMigrations(pool) {
  const directory = path.join(__dirname, '..', 'db', 'migrations');
  const files = (await fs.readdir(directory)).filter((file) => file.endsWith('.sql')).sort();
  const client = await pool.connect();
  try {
    await client.query(`CREATE SCHEMA IF NOT EXISTS ${SCHEMA}`);
    await client.query(
      `CREATE TABLE IF NOT EXISTS ${SCHEMA}.schema_migrations (
         version TEXT PRIMARY KEY,
         applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
       )`
    );
    for (const file of files) {
      const version = file.replace(/\.sql$/, '');
      const applied = await client.query(
        `SELECT 1 FROM ${SCHEMA}.schema_migrations WHERE version = $1`,
        [version]
      );
      if (applied.rowCount) continue;
      const sql = await fs.readFile(path.join(directory, file), 'utf8');
      await client.query('BEGIN');
      try {
        await client.query(sql);
        await client.query(`INSERT INTO ${SCHEMA}.schema_migrations (version) VALUES ($1)`, [version]);
        await client.query('COMMIT');
      } catch (error) {
        await client.query('ROLLBACK');
        throw error;
      }
    }
  } finally {
    client.release();
  }
}

module.exports = {
  EmailExtractorRepository,
  runMigrations,
  jobToJson,
  websiteTaskToJson,
  pageTaskToJson,
  emailToJson,
  observationToJson,
  websiteRowToJson,
  businessSummaryToJson
};
