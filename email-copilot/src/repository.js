'use strict';

const fs = require('node:fs/promises');
const path = require('node:path');
const { randomUUID } = require('node:crypto');

const SCHEMA = 'email_copilot';

function json(value, fallback = {}) {
  if (value === null || value === undefined) return fallback;
  return value;
}

function externalToJson(row) {
  if (!row) return null;
  return {
    externalId: row.external_id,
    remoteStatus: row.remote_status,
    searchQuery: row.search_query,
    targetAudience: json(row.target_audience, {}),
    subscriptionId: row.subscription_id,
    runningAnnouncedAt: row.running_announced_at,
    completedAnnouncedAt: row.completed_announced_at,
    remoteStoppedAt: row.remote_stopped_at,
    quotaExhaustedAt: row.quota_exhausted_at,
    quotaLimit: row.quota_limit === undefined ? null : row.quota_limit,
    quotaImported: row.quota_imported === undefined ? null : row.quota_imported,
    quotaRemaining: row.quota_remaining === undefined ? null : row.quota_remaining,
    lastSeenAt: row.last_seen_at,
    lastStatusPollAt: row.last_status_poll_at,
    scopeError: row.scope_error,
    lastError: row.last_error,
    createdAt: row.created_at,
    updatedAt: row.updated_at
  };
}

function childToJson(row) {
  if (!row) return null;
  return {
    childId: row.child_id,
    externalId: row.external_id,
    scopeKey: row.scope_key,
    countryCode: row.country_code,
    countryInput: row.country_input,
    city: row.city,
    cityKey: row.city_key,
    keyword: row.keyword,
    sourceQuery: row.source_query,
    schedulingGroup: row.scheduling_group,
    m08CopilotId: row.m08_copilot_id,
    status: row.status,
    remotePaused: row.remote_paused,
    leadCursor: json(row.lead_cursor, {}),
    createdAt: row.created_at,
    updatedAt: row.updated_at
  };
}

function candidateToJson(row) {
  if (!row) return null;
  return {
    candidateId: row.candidate_id,
    externalId: row.external_id,
    childId: row.child_id,
    businessId: row.business_id,
    emailId: row.email_id,
    dedupeKey: row.dedupe_key,
    companyName: row.company_name,
    email: row.email,
    payload: json(row.payload, {}),
    status: row.status,
    batchId: row.batch_id,
    createdAt: row.created_at
  };
}

function batchToJson(row) {
  if (!row) return null;
  return {
    batchId: row.batch_id,
    externalId: row.external_id,
    attempt: Number(row.attempt || 0),
    status: row.status,
    requestBody: json(row.request_body, {}),
    responseBody: row.response_body,
    imported: row.imported,
    duplicates: row.duplicates,
    quotaRejected: row.quota_rejected === undefined ? null : row.quota_rejected,
    error: row.error,
    nextAttemptAt: row.next_attempt_at,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
    acknowledgedAt: row.acknowledged_at
  };
}

class EmailCopilotRepository {
  constructor(pool) {
    this.pool = pool;
  }

  async ping() {
    await this.pool.query('SELECT 1');
    return true;
  }

  async upsertExternalCopilot(record) {
    const result = await this.pool.query(
      `INSERT INTO ${SCHEMA}.external_copilots
        (external_id, remote_status, search_query, target_audience, subscription_id,
         last_seen_at, scope_error, updated_at)
       VALUES ($1, $2, $3, $4::jsonb, $5, $6, $7::jsonb, $6)
       ON CONFLICT (external_id) DO UPDATE SET
         remote_status = EXCLUDED.remote_status,
         search_query = COALESCE(EXCLUDED.search_query, ${SCHEMA}.external_copilots.search_query),
         target_audience = EXCLUDED.target_audience,
         subscription_id = COALESCE(EXCLUDED.subscription_id, ${SCHEMA}.external_copilots.subscription_id),
         last_seen_at = EXCLUDED.last_seen_at,
         scope_error = EXCLUDED.scope_error,
         updated_at = EXCLUDED.updated_at
       RETURNING *`,
      [
        record.externalId,
        record.remoteStatus || null,
        record.searchQuery || null,
        JSON.stringify(record.targetAudience || {}),
        record.subscriptionId || null,
        record.now,
        record.scopeError ? JSON.stringify(record.scopeError) : null
      ]
    );
    return externalToJson(result.rows[0]);
  }

  async listExternalCopilots() {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.external_copilots ORDER BY external_id`
    );
    return result.rows.map(externalToJson);
  }

  async getExternalCopilot(externalId) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.external_copilots WHERE external_id = $1`,
      [externalId]
    );
    return externalToJson(result.rows[0]);
  }

  async patchExternal(externalId, patch, now) {
    const current = await this.getExternalCopilot(externalId);
    if (!current) return null;
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.external_copilots SET
         remote_status = COALESCE($2, remote_status),
         running_announced_at = CASE WHEN $3::boolean THEN $8 ELSE running_announced_at END,
         completed_announced_at = CASE WHEN $4::boolean THEN $8 ELSE completed_announced_at END,
         remote_stopped_at = CASE
           WHEN $5::boolean THEN $8
           WHEN $6::boolean THEN NULL
           ELSE remote_stopped_at END,
         last_status_poll_at = CASE WHEN $7::boolean THEN $8 ELSE last_status_poll_at END,
         last_error = COALESCE($9::jsonb, last_error),
         quota_exhausted_at = CASE
           WHEN $10::boolean THEN $8
           WHEN $11::boolean THEN NULL
           ELSE quota_exhausted_at END,
         quota_limit = CASE WHEN $12::integer IS NOT NULL THEN $12::integer ELSE quota_limit END,
         quota_imported = CASE WHEN $13::integer IS NOT NULL THEN $13::integer ELSE quota_imported END,
         quota_remaining = CASE WHEN $14::integer IS NOT NULL THEN $14::integer ELSE quota_remaining END,
         updated_at = $8
       WHERE external_id = $1 RETURNING *`,
      [
        externalId,
        patch.remoteStatus || null,
        Boolean(patch.announceRunning),
        Boolean(patch.announceComplete),
        Boolean(patch.stop),
        Boolean(patch.clearStop),
        Boolean(patch.polled),
        now,
        patch.lastError ? JSON.stringify(patch.lastError) : null,
        Boolean(patch.quotaExhausted),
        Boolean(patch.clearQuotaExhausted),
        Number.isInteger(patch.quotaLimit) ? patch.quotaLimit : null,
        Number.isInteger(patch.quotaImported) ? patch.quotaImported : null,
        Number.isInteger(patch.quotaRemaining) ? patch.quotaRemaining : null
      ]
    );
    return externalToJson(result.rows[0]);
  }

  async upsertSubscription(subscription, now) {
    const id = String(subscription.id);
    const result = await this.pool.query(
      `INSERT INTO ${SCHEMA}.subscriptions
        (subscription_id, plan_id, current_period_start, current_period_end, limits, usage, payload, updated_at)
       VALUES ($1, $2, $3, $4, $5::jsonb, $6::jsonb, $7::jsonb, $8)
       ON CONFLICT (subscription_id) DO UPDATE SET
         plan_id = EXCLUDED.plan_id,
         current_period_start = EXCLUDED.current_period_start,
         current_period_end = EXCLUDED.current_period_end,
         limits = EXCLUDED.limits,
         usage = EXCLUDED.usage,
         payload = EXCLUDED.payload,
         updated_at = EXCLUDED.updated_at
       RETURNING *`,
      [
        id,
        subscription.planId || null,
        subscription.currentPeriodStart || null,
        subscription.currentPeriodEnd || null,
        JSON.stringify(subscription.limits || {}),
        JSON.stringify(subscription.usage || {}),
        JSON.stringify(subscription),
        now
      ]
    );
    return result.rows[0];
  }

  async listSubscriptions() {
    const result = await this.pool.query(
      `SELECT s.*, COALESCE(array_agg(e.external_id) FILTER (WHERE e.external_id IS NOT NULL), '{}') AS external_ids
       FROM ${SCHEMA}.subscriptions s
       LEFT JOIN ${SCHEMA}.external_copilots e ON e.subscription_id = s.subscription_id
       GROUP BY s.subscription_id
       ORDER BY s.subscription_id`
    );
    return result.rows.map((row) => ({
      subscriptionId: row.subscription_id,
      planId: row.plan_id,
      currentPeriodStart: row.current_period_start,
      currentPeriodEnd: row.current_period_end,
      limits: json(row.limits, {}),
      usage: json(row.usage, {}),
      externalIds: row.external_ids || [],
      updatedAt: row.updated_at
    }));
  }

  async upsertChild(scope, now) {
    const result = await this.pool.query(
      `INSERT INTO ${SCHEMA}.child_copilots
        (child_id, external_id, scope_key, country_code, country_input, city, city_key,
         keyword, source_query, scheduling_group, updated_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
       ON CONFLICT (external_id, scope_key) DO UPDATE SET
         keyword = EXCLUDED.keyword,
         source_query = EXCLUDED.source_query,
         scheduling_group = EXCLUDED.scheduling_group,
         updated_at = EXCLUDED.updated_at
       RETURNING *`,
      [
        scope.childId, scope.externalId, scope.scopeKey, scope.countryCode, scope.countryInput,
        scope.city, scope.cityKey, scope.keyword, scope.sourceQuery, scope.schedulingGroup, now
      ]
    );
    return childToJson(result.rows[0]);
  }

  async listChildren(externalId = null) {
    const params = [];
    let where = '';
    if (externalId) {
      params.push(externalId);
      where = 'WHERE external_id = $1';
    }
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.child_copilots ${where} ORDER BY external_id, scope_key`,
      params
    );
    return result.rows.map(childToJson);
  }

  async updateChild(childId, patch, now) {
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.child_copilots SET
         m08_copilot_id = COALESCE($2, m08_copilot_id),
         status = COALESCE($3, status),
         remote_paused = COALESCE($4, remote_paused),
         lead_cursor = COALESCE($5::jsonb, lead_cursor),
         updated_at = $6
       WHERE child_id = $1 RETURNING *`,
      [
        childId,
        patch.m08CopilotId || null,
        patch.status || null,
        patch.remotePaused === undefined ? null : patch.remotePaused,
        patch.leadCursor ? JSON.stringify(patch.leadCursor) : null,
        now
      ]
    );
    return childToJson(result.rows[0]);
  }

  async insertCandidate(record) {
    const candidateId = record.candidateId || randomUUID();
    const result = await this.pool.query(
      `INSERT INTO ${SCHEMA}.delivery_candidates
        (candidate_id, external_id, child_id, business_id, email_id, dedupe_key,
         company_name, email, payload, status, created_at, updated_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::jsonb, 'pending', $10, $10)
       ON CONFLICT (external_id, dedupe_key) DO NOTHING
       RETURNING *`,
      [
        candidateId, record.externalId, record.childId, record.businessId || null,
        record.emailId || null, record.dedupeKey, record.companyName, record.email,
        JSON.stringify(record.payload), record.now || new Date()
      ]
    );
    return { inserted: Boolean(result.rows[0]), candidate: candidateToJson(result.rows[0]) };
  }

  async listPendingCandidates(externalId, limit = 100) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.delivery_candidates
       WHERE external_id = $1 AND status = 'pending'
       ORDER BY created_at, candidate_id
       LIMIT $2`,
      [externalId, limit]
    );
    return result.rows.map(candidateToJson);
  }

  async createBatch({ batchId = randomUUID(), externalId, candidates, now }) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const requestBody = { leads: candidates.map((item) => item.payload) };
      const inserted = await client.query(
        `INSERT INTO ${SCHEMA}.delivery_batches
          (batch_id, external_id, status, request_body, next_attempt_at)
         VALUES ($1, $2, 'pending', $3::jsonb, $4) RETURNING *`,
        [batchId, externalId, JSON.stringify(requestBody), now]
      );
      for (const candidate of candidates) {
        await client.query(
          `UPDATE ${SCHEMA}.delivery_candidates
           SET status = 'batched', batch_id = $2, updated_at = $3
           WHERE candidate_id = $1 AND status = 'pending'`,
          [candidate.candidateId, batchId, now]
        );
      }
      await client.query('COMMIT');
      return batchToJson(inserted.rows[0]);
    } catch (error) {
      await client.query('ROLLBACK').catch(() => {});
      throw error;
    } finally {
      client.release();
    }
  }

  async listDueBatches(now) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.delivery_batches
       WHERE status IN ('pending', 'retry')
         AND (next_attempt_at IS NULL OR next_attempt_at <= $1)
       ORDER BY created_at, batch_id`,
      [now]
    );
    return result.rows.map(batchToJson);
  }

  async saveBatchResult(batchId, patch, now) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const result = await client.query(
        `UPDATE ${SCHEMA}.delivery_batches SET
           attempt = attempt + $2,
           status = $3,
           response_body = $4::jsonb,
           imported = $5,
           duplicates = $6,
           quota_rejected = $10,
           error = $7::jsonb,
           next_attempt_at = $8,
           acknowledged_at = CASE WHEN $3 = 'acknowledged' THEN $9 ELSE acknowledged_at END,
           updated_at = $9
         WHERE batch_id = $1 RETURNING *`,
        [
          batchId,
          patch.countAttempt ? 1 : 0,
          patch.status,
          patch.responseBody ? JSON.stringify(patch.responseBody) : null,
          patch.imported ?? null,
          patch.duplicates ?? null,
          patch.error ? JSON.stringify(patch.error) : null,
          patch.nextAttemptAt || null,
          now,
          patch.quotaRejected ?? null
        ]
      );
      if (patch.externalQuota) {
        const eq = patch.externalQuota;
        await client.query(
          `UPDATE ${SCHEMA}.external_copilots SET
             quota_exhausted_at = CASE
               WHEN $2::boolean THEN $6
               WHEN $3::boolean THEN NULL
               ELSE quota_exhausted_at END,
             quota_limit = CASE WHEN $4::integer IS NOT NULL THEN $4::integer ELSE quota_limit END,
             quota_imported = CASE WHEN $5::integer IS NOT NULL THEN $5::integer ELSE quota_imported END,
             quota_remaining = CASE WHEN $7::integer IS NOT NULL THEN $7::integer ELSE quota_remaining END,
             updated_at = $6
           WHERE external_id = $1`,
          [
            result.rows[0].external_id,
            Boolean(eq.quotaExhausted),
            Boolean(eq.clearQuotaExhausted),
            Number.isInteger(eq.quotaLimit) ? eq.quotaLimit : null,
            Number.isInteger(eq.quotaImported) ? eq.quotaImported : null,
            now,
            Number.isInteger(eq.quotaRemaining) ? eq.quotaRemaining : null
          ]
        );
        if (eq.quotaExhausted) {
          // A successful quota response makes unsent work ineligible. Preserve
          // its payload and identity for audit; never treat it as acknowledged.
          await client.query(
            `UPDATE ${SCHEMA}.delivery_batches
             SET status = 'partial', next_attempt_at = NULL,
                 error = jsonb_build_object('reason', 'quota_exhausted_before_delivery', 'category', 'quota'),
                 updated_at = $2
             WHERE external_id = $1 AND status IN ('pending', 'retry')
               AND COALESCE(error->>'ambiguous', 'false') <> 'true'`,
            [result.rows[0].external_id, now]
          );
          await client.query(
            `UPDATE ${SCHEMA}.delivery_candidates c
             SET status = 'held_partial', updated_at = $2
             WHERE c.external_id = $1 AND c.status IN ('pending', 'batched')
               AND (c.batch_id IS NULL OR EXISTS (
                 SELECT 1 FROM ${SCHEMA}.delivery_batches b
                 WHERE b.batch_id = c.batch_id AND b.status = 'partial'
                   AND b.error->>'reason' = 'quota_exhausted_before_delivery'))`,
            [result.rows[0].external_id, now]
          );
        }
      }
      if (patch.candidateStatus) {
        await client.query(
          `UPDATE ${SCHEMA}.delivery_candidates
           SET status = $2, updated_at = $3
           WHERE batch_id = $1`,
          [batchId, patch.candidateStatus, now]
        );
      }
      await client.query('COMMIT');
      return batchToJson(result.rows[0]);
    } catch (error) {
      await client.query('ROLLBACK').catch(() => {});
      throw error;
    } finally {
      client.release();
    }
  }

  async countBlockingDeliveries(externalId) {
    const result = await this.pool.query(
      `SELECT
         (SELECT COUNT(*)::int FROM ${SCHEMA}.delivery_candidates
          WHERE external_id = $1 AND status <> 'acknowledged') AS candidates,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.delivery_batches
          WHERE external_id = $1 AND status <> 'acknowledged') AS batches`,
      [externalId]
    );
    return {
      candidates: result.rows[0].candidates,
      batches: result.rows[0].batches
    };
  }

  async countAmbiguousQuotaBatches(externalId) {
    const result = await this.pool.query(
      `SELECT COUNT(*)::int AS count FROM ${SCHEMA}.delivery_batches
       WHERE external_id = $1 AND status = 'retry' AND error->>'ambiguous' = 'true'`,
      [externalId]
    );
    return result.rows[0].count;
  }

  // A parent is selected under a row lock and rechecked on every bounded batch.
  // The M07 job and its evidence remain durable; only completed operational
  // tasks and expired, unshared crawl entries are removed.
  async cleanupCompletedParentBatch({ externalId: onlyExternalId = null, batchSize = 500, dryRun = false,
    now = new Date() } = {}) {
    if (!Number.isSafeInteger(batchSize) || batchSize < 1) throw new TypeError('batchSize must be a positive integer');
    if (!(now instanceof Date) || !Number.isFinite(now.getTime())) throw new TypeError('now must be a valid Date');
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const selected = await client.query(
        `SELECT p.external_id, COALESCE(c.phase, 'cache') AS phase
         FROM ${SCHEMA}.external_copilots p
         LEFT JOIN ${SCHEMA}.completion_cleanup c ON c.external_id = p.external_id
         WHERE p.completed_announced_at IS NOT NULL
           AND ($1::text IS NULL OR p.external_id = $1)
           AND COALESCE(c.phase, 'cache') <> 'done'
           AND NOT EXISTS (
             SELECT 1 FROM ${SCHEMA}.child_copilots ch
             LEFT JOIN copilot_scheduler.copilots m ON m.copilot_id = ch.m08_copilot_id
             WHERE ch.external_id = p.external_id
               AND (ch.m08_copilot_id IS NULL OR m.status IS DISTINCT FROM 'completed'
                 OR EXISTS (SELECT 1 FROM copilot_scheduler.scheduling_leases l
                            WHERE l.copilot_id = ch.m08_copilot_id
                              AND l.state IN ('active', 'releasing')))
           )
           AND NOT EXISTS (SELECT 1 FROM ${SCHEMA}.delivery_candidates d
                           WHERE d.external_id = p.external_id AND d.status <> 'acknowledged'
                             AND NOT (p.quota_exhausted_at IS NOT NULL AND d.status = 'held_partial'
                               AND (d.batch_id IS NULL OR EXISTS (SELECT 1 FROM ${SCHEMA}.delivery_batches qb
                                           WHERE qb.batch_id = d.batch_id AND qb.status = 'partial'
                                             AND qb.error->>'reason' IN
                                               ('quota_exhausted', 'quota_exhausted_before_delivery')))))
           AND NOT EXISTS (SELECT 1 FROM ${SCHEMA}.delivery_batches b
                           WHERE b.external_id = p.external_id AND b.status <> 'acknowledged'
                             AND NOT (p.quota_exhausted_at IS NOT NULL AND b.status = 'partial'
                               AND b.error->>'reason' IN
                                 ('quota_exhausted', 'quota_exhausted_before_delivery')))
           AND NOT EXISTS (
             SELECT 1 FROM copilot_scheduler.retry_state r
             JOIN ${SCHEMA}.child_copilots ch ON ch.m08_copilot_id = r.copilot_id
             WHERE ch.external_id = p.external_id AND r.status IN ('pending', 'retrying')
           )
           AND NOT EXISTS (
             SELECT 1 FROM copilot_scheduler.external_jobs e
             JOIN ${SCHEMA}.child_copilots ch ON ch.m08_copilot_id = e.copilot_id
             WHERE ch.external_id = p.external_id
               AND e.kind <> 'm07.extraction_job'
               AND e.status IN ('requested', 'running', 'ambiguous')
           )
           AND NOT EXISTS (
             SELECT 1 FROM copilot_scheduler.external_jobs e
             JOIN ${SCHEMA}.child_copilots ch ON ch.m08_copilot_id = e.copilot_id
             LEFT JOIN email_extractor.jobs j ON j.job_id::text = e.external_id
             WHERE ch.external_id = p.external_id AND e.kind = 'm07.extraction_job'
               AND (j.status IS NULL OR j.status NOT IN ('completed', 'paused', 'failed')
                 OR EXISTS (SELECT 1 FROM email_extractor.website_tasks w
                            WHERE w.job_id = j.job_id AND w.status = 'running')
                 OR EXISTS (SELECT 1 FROM email_extractor.page_tasks pt
                            WHERE pt.job_id = j.job_id AND pt.status = 'running')
                 OR EXISTS (SELECT 1 FROM copilot_scheduler.external_jobs other
                            WHERE other.kind = e.kind AND other.external_id = e.external_id
                              AND NOT EXISTS (SELECT 1 FROM ${SCHEMA}.child_copilots own
                                              WHERE own.external_id = p.external_id
                                                AND own.m08_copilot_id = other.copilot_id)))
           )
         ORDER BY p.completed_announced_at, p.external_id
         LIMIT 1 FOR UPDATE OF p SKIP LOCKED`,
        [onlyExternalId]
      );
      if (!selected.rowCount) {
        await client.query('COMMIT');
        return null;
      }
      const { external_id: externalId, phase } = selected.rows[0];
      if (!dryRun) {
        await client.query(
          `INSERT INTO ${SCHEMA}.completion_cleanup (external_id, phase, updated_at)
           VALUES ($1, 'cache', $2) ON CONFLICT (external_id) DO NOTHING`,
          [externalId, now]
        );
      }
      const jobs = `SELECT j.job_id FROM email_extractor.jobs j
                    JOIN copilot_scheduler.external_jobs e
                      ON e.kind = 'm07.extraction_job' AND e.external_id = j.job_id::text
                    JOIN ${SCHEMA}.child_copilots ch ON ch.m08_copilot_id = e.copilot_id
                    WHERE ch.external_id = $1`;
      let table;
      let id;
      let predicate;
      let nextPhase;
      let countColumn;
      if (phase === 'cache') {
        table = 'email_extractor.crawl_cache'; id = 'cache_key'; countColumn = 'cache_rows'; nextPhase = 'pages';
        predicate = `expires_at <= $3 AND EXISTS
          (SELECT 1 FROM email_extractor.page_tasks pt WHERE pt.normalized_url = target.normalized_url
             AND pt.job_id IN (${jobs}))
          AND NOT EXISTS
          (SELECT 1 FROM email_extractor.page_tasks other
           JOIN email_extractor.jobs oj ON oj.job_id = other.job_id
           WHERE other.normalized_url = target.normalized_url
             AND other.job_id NOT IN (${jobs}) AND oj.status <> 'completed')`;
      } else if (phase === 'pages') {
        table = 'email_extractor.page_tasks'; id = 'page_task_id'; countColumn = 'page_rows'; nextPhase = 'websites';
        predicate = `job_id IN (${jobs})`;
      } else if (phase === 'websites') {
        table = 'email_extractor.website_tasks'; id = 'task_id'; countColumn = 'website_rows'; nextPhase = 'checkpoints';
        predicate = `job_id IN (${jobs}) AND NOT EXISTS
          (SELECT 1 FROM email_extractor.page_tasks pt WHERE pt.website_task_id = target.task_id)`;
      } else {
        table = 'email_extractor.job_checkpoints'; id = 'checkpoint_key'; countColumn = 'checkpoint_rows'; nextPhase = 'done';
        predicate = `job_id IN (${jobs})`;
      }
      const key = phase === 'checkpoints' ? 'job_id, checkpoint_key' : id;
      const statement = dryRun
        ? `SELECT COUNT(*)::int AS count FROM (SELECT 1 FROM ${table} target WHERE ${predicate} LIMIT $2) s`
        : `WITH chosen AS (SELECT ${key} FROM ${table} target WHERE ${predicate}
                         ORDER BY ${key} LIMIT $2 FOR UPDATE SKIP LOCKED)
           DELETE FROM ${table} target USING chosen
           WHERE ${phase === 'checkpoints'
    ? 'target.job_id = chosen.job_id AND target.checkpoint_key = chosen.checkpoint_key'
    : `target.${id} = chosen.${id}`}`;
      const result = await client.query(statement,
        phase === 'cache' ? [externalId, batchSize, now] : [externalId, batchSize]);
      const removed = dryRun ? result.rows[0].count : result.rowCount;
      if (!dryRun) {
        await client.query(
          `UPDATE ${SCHEMA}.completion_cleanup
           SET ${countColumn} = ${countColumn} + $2,
               phase = CASE WHEN $2 = 0 THEN $3 ELSE phase END,
               updated_at = $4,
               finished_at = CASE WHEN $2 = 0 AND $3 = 'done' THEN $4 ELSE finished_at END
           WHERE external_id = $1`,
          [externalId, removed, nextPhase, now]
        );
      }
      await client.query('COMMIT');
      return { externalId, phase, rows: removed, dryRun, nextPhase: removed ? phase : nextPhase };
    } catch (error) {
      await client.query('ROLLBACK').catch(() => {});
      throw error;
    } finally {
      client.release();
    }
  }

  async listBatches(externalId) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.delivery_batches WHERE external_id = $1 ORDER BY created_at, batch_id`,
      [externalId]
    );
    return result.rows.map(batchToJson);
  }

  async listCandidates(externalId) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.delivery_candidates WHERE external_id = $1 ORDER BY created_at, candidate_id`,
      [externalId]
    );
    return result.rows.map(candidateToJson);
  }

  async insertAnomaly({ externalId = null, childId = null, code, message = null, details = {}, now }) {
    const result = await this.pool.query(
      `INSERT INTO ${SCHEMA}.anomalies (external_id, child_id, code, message, details, created_at)
       VALUES ($1, $2, $3, $4, $5::jsonb, $6) RETURNING anomaly_id`,
      [externalId, childId, code, message, JSON.stringify(details || {}), now]
    );
    return { anomalyId: Number(result.rows[0].anomaly_id), code };
  }

  async listAnomalies({ externalId = null, limit = 100, offset = 0 } = {}) {
    const params = [];
    let where = '';
    if (externalId) {
      params.push(externalId);
      where = 'WHERE external_id = $1';
    }
    const rows = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.anomalies ${where}
       ORDER BY anomaly_id DESC
       LIMIT $${params.length + 1} OFFSET $${params.length + 2}`,
      [...params, limit, offset]
    );
    return rows.rows.map((row) => ({
      anomalyId: Number(row.anomaly_id),
      externalId: row.external_id,
      childId: row.child_id,
      code: row.code,
      message: row.message,
      details: json(row.details, {}),
      createdAt: row.created_at
    }));
  }

  async setCheckpoint(key, cursor, now) {
    await this.pool.query(
      `INSERT INTO ${SCHEMA}.checkpoints (checkpoint_key, cursor, updated_at)
       VALUES ($1, $2::jsonb, $3)
       ON CONFLICT (checkpoint_key) DO UPDATE SET cursor = EXCLUDED.cursor, updated_at = EXCLUDED.updated_at`,
      [key, JSON.stringify(cursor || {}), now]
    );
  }

  async getCheckpoint(key) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.checkpoints WHERE checkpoint_key = $1`,
      [key]
    );
    if (!result.rows[0]) return null;
    return { checkpointKey: key, cursor: json(result.rows[0].cursor, {}), updatedAt: result.rows[0].updated_at };
  }

  async metrics() {
    const result = await this.pool.query(
      `SELECT
         (SELECT COUNT(*)::int FROM ${SCHEMA}.external_copilots) AS parents,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.child_copilots) AS children,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.delivery_candidates WHERE status = 'pending') AS pending_candidates,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.delivery_candidates WHERE status = 'acknowledged') AS acknowledged_candidates,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.delivery_batches WHERE status = 'partial') AS partial_batches,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.delivery_batches WHERE status IN ('pending', 'retry')) AS retryable_batches,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.external_copilots WHERE remote_stopped_at IS NOT NULL) AS remote_stops,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.external_copilots WHERE running_announced_at IS NOT NULL) AS running_announced,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.external_copilots WHERE completed_announced_at IS NOT NULL) AS completed_announced,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.subscriptions) AS subscriptions`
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

module.exports = { EmailCopilotRepository, runMigrations, SCHEMA };
