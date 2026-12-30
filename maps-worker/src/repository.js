'use strict';

const fs = require('node:fs/promises');
const path = require('node:path');
const { randomUUID } = require('node:crypto');

const SCHEMA = 'maps_worker';

class MapsWorkerRepository {
  constructor(pool) {
    this.pool = pool;
  }

  async planHasSchedulerLease(planId) {
    const ownership = await this.pool.query(`SELECT
      to_regclass('copilot_scheduler.scheduling_leases') IS NOT NULL AS leases,
      to_regclass('copilot_scheduler.copilot_pipeline_stages') IS NOT NULL AS stages,
      to_regclass('coverage_engine.zones') IS NOT NULL AS zones`);
    const { leases, stages, zones } = ownership.rows[0];
    if (!leases && !stages) {
      const plan = await this.pool.query(
        'SELECT EXISTS (SELECT 1 FROM search_planner.search_plans WHERE plan_id = $1) AS standalone',
        [planId]
      );
      return plan.rows[0].standalone;
    }
    if (!leases || !stages || !zones) {
      throw new Error('Scheduler ownership schema is incomplete');
    }
    const result = await this.pool.query(
      `SELECT EXISTS (
         SELECT 1 FROM copilot_scheduler.scheduling_leases l
         WHERE l.state IN ('active', 'releasing')
       ) AS reserved,
       EXISTS (
         SELECT 1 FROM copilot_scheduler.scheduling_leases l
         JOIN copilot_scheduler.copilot_pipeline_stages s ON s.copilot_id = l.copilot_id
         WHERE l.state = 'active' AND l.lease_expires_at > NOW()
           AND ((s.stage = 'search_plan'
               AND (s.external_id = $1 OR s.checkpoint->>'planId' = $1))
             OR (s.stage = 'coverage' AND EXISTS (
               SELECT 1 FROM coverage_engine.zones z
               WHERE (z.coverage_id::text = s.external_id
                   OR z.coverage_id::text = s.checkpoint->>'coverageId')
                 AND z.plan_id::text = $1)))
       ) AS authorized,
       EXISTS (
         SELECT 1 FROM copilot_scheduler.copilot_pipeline_stages s
         WHERE (s.stage = 'search_plan'
             AND (s.external_id = $1 OR s.checkpoint->>'planId' = $1))
           OR (s.stage = 'coverage' AND EXISTS (
             SELECT 1 FROM coverage_engine.zones z
             WHERE (z.coverage_id::text = s.external_id
                 OR z.coverage_id::text = s.checkpoint->>'coverageId')
               AND z.plan_id::text = $1))
       ) AS scheduled,
       EXISTS (SELECT 1 FROM search_planner.search_plans WHERE plan_id = $1::uuid) AS known_plan`,
      [planId]
    );
    const { reserved, authorized, scheduled, known_plan } = result.rows[0];
    return authorized || (known_plan && !reserved && !scheduled);
  }

  async saveAuthorizedWorkerState(state) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const ownership = await client.query(`SELECT
        to_regclass('copilot_scheduler.scheduling_leases') IS NOT NULL AS leases,
        to_regclass('copilot_scheduler.copilot_pipeline_stages') IS NOT NULL AS stages`);
      if (ownership.rows[0].leases) {
        await client.query(`SELECT lease_id FROM copilot_scheduler.scheduling_leases
          WHERE state IN ('active', 'releasing') FOR SHARE`);
      }
      const scoped = new MapsWorkerRepository(client);
      if (!await scoped.planHasSchedulerLease(state.planId)) {
        await client.query('ROLLBACK');
        return null;
      }
      const saved = await scoped.saveWorkerState(state);
      await client.query('COMMIT');
      return saved;
    } catch (error) {
      await client.query('ROLLBACK').catch(() => {});
      throw error;
    } finally {
      client.release();
    }
  }

  async ping() {
    await this.pool.query('SELECT 1');
  }

  async getWorkerState(defaultWorkerId) {
    await this.pool.query(
      `INSERT INTO ${SCHEMA}.worker_state (singleton, worker_id)
       VALUES (TRUE, $1) ON CONFLICT (singleton) DO NOTHING`,
      [defaultWorkerId]
    );
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.worker_state WHERE singleton = TRUE`
    );
    return workerStateToJson(result.rows[0]);
  }

  async saveWorkerState(state) {
    const result = await this.pool.query(
      `INSERT INTO ${SCHEMA}.worker_state
         (singleton, status, plan_id, worker_id, current_execution_id,
          retry_failed_on_start, last_error, updated_at)
       VALUES (TRUE, $1, $2, $3, $4, $5, $6, NOW())
       ON CONFLICT (singleton) DO UPDATE SET
         status = EXCLUDED.status,
         plan_id = EXCLUDED.plan_id,
         worker_id = EXCLUDED.worker_id,
         current_execution_id = EXCLUDED.current_execution_id,
         retry_failed_on_start = EXCLUDED.retry_failed_on_start,
         last_error = EXCLUDED.last_error,
         updated_at = NOW()
       RETURNING *`,
      [
        state.status,
        state.planId,
        state.workerId,
        state.currentExecutionId,
        state.retryFailedOnStart,
        state.lastError ? JSON.stringify(state.lastError) : null
      ]
    );
    return workerStateToJson(result.rows[0]);
  }

  async createOrResumeExecution(job, workerId, existingExecutionId) {
    const executionId = existingExecutionId || randomUUID();
    const result = await this.pool.query(
      `INSERT INTO ${SCHEMA}.executions
         (execution_id, plan_id, search_job_id, search_query, status,
          attempt_count, restart_count, worker_id, lease_seconds,
          lease_expires_at, claimed_job, termination_reason, provider_restriction,
          error, finished_at, started_at, last_started_at, updated_at)
       VALUES ($1, $2, $3, $4, 'running', $5, 0, $6, $7, $8, $9, NULL,
               NULL, NULL, NULL, NOW(), NOW(), NOW())
       ON CONFLICT (search_job_id) DO UPDATE SET
         status = 'running',
         attempt_count = EXCLUDED.attempt_count,
       restart_count = ${SCHEMA}.executions.restart_count +
         CASE WHEN $10::boolean THEN 1 ELSE 0 END,
         worker_id = EXCLUDED.worker_id,
         lease_seconds = EXCLUDED.lease_seconds,
         lease_expires_at = EXCLUDED.lease_expires_at,
         claimed_job = EXCLUDED.claimed_job,
         termination_reason = NULL,
         provider_restriction = NULL,
         error = NULL,
         finished_at = NULL,
         last_started_at = NOW(),
         updated_at = NOW()
       RETURNING *`,
      [
        executionId,
        job.planId,
        job.jobId,
        job.searchQuery,
        job.attemptCount,
        workerId,
        job.leaseSeconds,
        job.leaseExpiresAt,
        JSON.stringify(job),
        Boolean(existingExecutionId)
      ]
    );
    return executionToJson(result.rows[0]);
  }

  async getRecoverableExecution(planId) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.executions
       WHERE plan_id = $1 AND status IN ('running', 'paused', 'interrupted', 'waiting_lease')
       ORDER BY updated_at, created_at LIMIT 1`,
      [planId]
    );
    return result.rows[0] ? executionToJson(result.rows[0]) : null;
  }

  async updateExecution(executionId, patch) {
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.executions SET
         status = COALESCE($2, status),
         termination_reason = CASE WHEN $3::boolean THEN $4 ELSE termination_reason END,
         completeness_uncertain = COALESCE($5, completeness_uncertain),
         scroll_iterations = COALESCE($6, scroll_iterations),
         duplicate_listings = COALESCE($7, duplicate_listings),
         businesses_discovered = COALESCE($8, businesses_discovered),
         lease_expires_at = CASE WHEN $9::boolean THEN $10 ELSE lease_expires_at END,
         provider_restriction = CASE WHEN $11::boolean THEN $12 ELSE provider_restriction END,
         error = CASE WHEN $13::boolean THEN $14::jsonb ELSE error END,
         finished_at = CASE WHEN $15::boolean THEN $16::timestamptz ELSE finished_at END,
         actual_viewport = COALESCE($17, actual_viewport),
         updated_at = NOW()
       WHERE execution_id = $1 RETURNING *`,
      [
        executionId,
        patch.status ?? null,
        Object.hasOwn(patch, 'terminationReason'),
        patch.terminationReason ?? null,
        patch.completenessUncertain ?? null,
        patch.scrollIterations ?? null,
        patch.duplicateListings ?? null,
        patch.businessesDiscovered ?? null,
        Object.hasOwn(patch, 'leaseExpiresAt'),
        patch.leaseExpiresAt ?? null,
        Object.hasOwn(patch, 'providerRestriction'),
        patch.providerRestriction ?? null,
        Object.hasOwn(patch, 'error'),
        patch.error ? JSON.stringify(patch.error) : null,
        Object.hasOwn(patch, 'finishedAt'),
        patch.finishedAt ?? null,
        patch.actualViewport ?? null
      ]
    );
    return result.rows[0] ? executionToJson(result.rows[0]) : null;
  }

  async updateLease(executionId, leaseExpiresAt) {
    return this.updateExecution(executionId, { leaseExpiresAt });
  }

  async storeBusiness(executionId, business) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const inserted = await client.query(
        `INSERT INTO ${SCHEMA}.businesses
           (business_id, execution_id, search_job_id, listing_id, place_id,
            company_name, google_maps_url, website, phone_number, address,
            business_category, latitude, longitude, source_query, extracted_at,
            raw_details)
         VALUES
           ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14,
            $15, $16::jsonb)
         ON CONFLICT (execution_id, listing_id) DO NOTHING
         RETURNING business_id`,
        [
          randomUUID(),
          executionId,
          business.searchJobId,
          business.listingId,
          business.placeId,
          business.companyName,
          business.googleMapsUrl,
          business.website,
          business.phoneNumber,
          business.address,
          business.businessCategory,
          business.latitude,
          business.longitude,
          business.sourceQuery,
          business.extractedAt,
          JSON.stringify(business.rawDetails || {})
        ]
      );

      let enriched = null;
      if (!inserted.rowCount) {
        enriched = await client.query(
          `UPDATE ${SCHEMA}.businesses SET
             place_id = COALESCE(place_id, $3::text),
             google_maps_url = COALESCE(google_maps_url, $4::text),
             website = COALESCE(website, $5::text),
             phone_number = COALESCE(phone_number, $6::text),
             address = COALESCE(address, $7::text),
             business_category = COALESCE(business_category, $8::text),
             latitude = COALESCE(latitude, $9::double precision),
             longitude = COALESCE(longitude, $10::double precision),
             source_query = COALESCE(source_query, $11::text),
             extracted_at = GREATEST(extracted_at, $12::timestamptz),
             raw_details = COALESCE(raw_details, '{}'::jsonb) || $13::jsonb
           WHERE execution_id = $1 AND listing_id = $2
           RETURNING business_id`,
          [
            executionId,
            business.listingId,
            business.placeId,
            business.googleMapsUrl,
            business.website,
            business.phoneNumber,
            business.address,
            business.businessCategory,
            business.latitude,
            business.longitude,
            business.sourceQuery,
            business.extractedAt,
            JSON.stringify(business.rawDetails || {})
          ]
        );
        if (!enriched.rowCount) {
          throw new Error('Duplicate business row disappeared before it could be enriched.');
        }
      }

      const counts = await client.query(
        `UPDATE ${SCHEMA}.executions SET
           businesses_discovered = businesses_discovered + $2,
           duplicate_listings = duplicate_listings + $3,
           updated_at = NOW()
         WHERE execution_id = $1
         RETURNING businesses_discovered, duplicate_listings`,
        [executionId, inserted.rowCount, inserted.rowCount ? 0 : 1]
      );
      if (!counts.rowCount) throw new Error('Search execution was not found while storing a business.');
      await client.query('COMMIT');
      return {
        inserted: inserted.rowCount === 1,
        businessId: (inserted.rows[0] || enriched?.rows[0])?.business_id || null,
        businessesDiscovered: Number(counts.rows[0].businesses_discovered),
        duplicateListings: Number(counts.rows[0].duplicate_listings)
      };
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    } finally {
      client.release();
    }
  }

  async recordDuplicate(executionId) {
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.executions SET
         duplicate_listings = duplicate_listings + 1, updated_at = NOW()
       WHERE execution_id = $1 RETURNING duplicate_listings`,
      [executionId]
    );
    return Number(result.rows[0]?.duplicate_listings || 0);
  }

  async recordScroll(executionId) {
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.executions SET
         scroll_iterations = scroll_iterations + 1, updated_at = NOW()
       WHERE execution_id = $1 RETURNING scroll_iterations`,
      [executionId]
    );
    return Number(result.rows[0]?.scroll_iterations || 0);
  }

  async observeBusinessForDetail({ business, businessId, executionId, searchJobId, planId }) {
    const { detailIdentity } = require('./detail-extract');
    if (!businessId || !business?.googleMapsUrl) return { enqueued: false, reason: 'missing_target' };
    const identity = detailIdentity(business);
    const hasWebsite = Boolean(business.website);
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const existing = await client.query(
        `SELECT * FROM ${SCHEMA}.detail_tasks WHERE identity_key = $1 FOR UPDATE`,
        [identity.identityKey]
      );
      let task = existing.rows[0];
      let cacheHit = false;
      if (!task) {
        if (hasWebsite) {
          await client.query('COMMIT');
          return { enqueued: false, reason: 'website_present', identityKey: identity.identityKey };
        }
        const inserted = await client.query(
          `INSERT INTO ${SCHEMA}.detail_tasks
             (task_id, identity_key, place_id, place_id_reliable, company_name, google_maps_url,
              status, max_attempts)
           VALUES ($1, $2, $3, $4, $5, $6, 'pending', $7)
           ON CONFLICT (identity_key) DO NOTHING
           RETURNING *`,
          [
            randomUUID(), identity.identityKey, identity.placeId, identity.placeIdReliable,
            business.companyName, business.googleMapsUrl, business.maxAttempts || 3
          ]
        );
        task = inserted.rows[0];
      } else if (hasWebsite && ['pending', 'retry_pending', 'running'].includes(task.status)) {
        await client.query(
          `UPDATE ${SCHEMA}.detail_tasks SET
             status = 'website_found', website = COALESCE(website, $2),
             phone_number = COALESCE(phone_number, $3), address = COALESCE(address, $4),
             business_category = COALESCE(business_category, $5),
             finished_at = NOW(), lease_owner = NULL, lease_expires_at = NULL, updated_at = NOW()
           WHERE task_id = $1`,
          [task.task_id, business.website, business.phoneNumber, business.address, business.businessCategory]
        );
        task.status = 'website_found';
        task.website = task.website || business.website;
        task.phone_number = task.phone_number || business.phoneNumber;
        task.address = task.address || business.address;
        task.business_category = task.business_category || business.businessCategory;
        cacheHit = true;
      } else if (['website_found', 'website_absent'].includes(task.status)) {
        cacheHit = true;
      }
      if (!task) {
        await client.query('COMMIT');
        return { enqueued: false, reason: 'conflict', identityKey: identity.identityKey };
      }
      await client.query(
        `INSERT INTO ${SCHEMA}.detail_task_members
           (task_id, business_id, execution_id, search_job_id, plan_id, cache_hit)
         VALUES ($1, $2, $3, $4, $5, $6)
         ON CONFLICT (task_id, business_id) DO UPDATE SET cache_hit = EXCLUDED.cache_hit`,
        [task.task_id, businessId, executionId, searchJobId, planId, cacheHit]
      );
      if (cacheHit) await this.applyDetailToBusiness(client, businessId, task, { cacheHit: true });
      await client.query('COMMIT');
      return {
        enqueued: task.status === 'pending' || task.status === 'retry_pending' || task.status === 'running',
        cacheHit,
        taskId: task.task_id,
        status: task.status,
        identityKey: identity.identityKey
      };
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    } finally {
      client.release();
    }
  }

  async applyDetailToBusiness(client, businessId, task, { cacheHit = false } = {}) {
    await client.query(
      `UPDATE ${SCHEMA}.businesses SET
         website = COALESCE(NULLIF(website, ''), $2),
         phone_number = COALESCE(NULLIF(phone_number, ''), $3),
         address = COALESCE(NULLIF(address, ''), $4),
         business_category = COALESCE(NULLIF(business_category, ''), $5),
         raw_details = COALESCE(raw_details, '{}'::jsonb) || $6::jsonb
       WHERE business_id = $1`,
      [
        businessId,
        task.website || null,
        task.phone_number || null,
        task.address || null,
        task.business_category || null,
        JSON.stringify({ detailEnrichment: { taskId: task.task_id, status: task.status, cacheHit } })
      ]
    );
  }

  async detailWorkPredicate() {
    const ownership = await this.pool.query(`SELECT
      to_regclass('copilot_scheduler.copilots') IS NOT NULL AS copilots,
      to_regclass('copilot_scheduler.copilot_pipeline_stages') IS NOT NULL AS stages`);
    if (!ownership.rows[0]?.copilots && !ownership.rows[0]?.stages) return 'TRUE';
    if (!ownership.rows[0]?.copilots || !ownership.rows[0]?.stages) throw new Error('Scheduler ownership schema is incomplete');
    // Detail enrichment outlives the discovery lease. Its authorization follows
    // the owning Copilot, including M05 zone plans, rather than the Maps slot.
    return `NOT EXISTS (
      SELECT 1 FROM maps_worker.detail_task_members m
      JOIN copilot_scheduler.copilot_pipeline_stages s ON
        (s.stage = 'search_plan' AND s.external_id = m.plan_id::text)
        OR (s.stage = 'coverage' AND EXISTS (
          SELECT 1 FROM coverage_engine.zones z
          WHERE z.coverage_id::text = s.external_id AND z.plan_id = m.plan_id))
      JOIN copilot_scheduler.copilots c ON c.copilot_id = s.copilot_id
      WHERE m.task_id = t.task_id AND (c.user_paused OR c.cancel_requested
        OR c.status IN ('blocked', 'failed', 'cancelled'))
    )`;
  }

  async isDetailTaskRunnable(taskId) {
    const predicate = await this.detailWorkPredicate();
    const result = await this.pool.query(`SELECT task_id FROM maps_worker.detail_tasks t
      WHERE t.task_id = $1 AND ${predicate}`, [taskId]);
    return result.rows.length > 0;
  }

  async detailTasksForPlans(planIds) {
    const result = await this.pool.query(`SELECT DISTINCT task_id FROM maps_worker.detail_task_members
      WHERE plan_id = ANY($1::uuid[])`, [planIds]);
    return result.rows.map(row => row.task_id);
  }

  async claimDetailTasks(workerId, limit, leaseSeconds) {
    const predicate = await this.detailWorkPredicate();
    const result = await this.pool.query(
      `WITH candidates AS (
         SELECT task_id FROM ${SCHEMA}.detail_tasks t
         WHERE status IN ('pending', 'retry_pending') AND next_attempt_at <= NOW()
           AND ${predicate}
         ORDER BY next_attempt_at ASC, created_at ASC, task_id ASC
         FOR UPDATE SKIP LOCKED
         LIMIT $3
       )
       UPDATE ${SCHEMA}.detail_tasks t SET
         status = 'running',
         lease_owner = $1,
         lease_expires_at = NOW() + ($2::int * INTERVAL '1 second'),
         lease_generation = t.lease_generation + 1,
         started_at = COALESCE(t.started_at, NOW()),
         updated_at = NOW()
       FROM candidates c
       WHERE t.task_id = c.task_id
       RETURNING t.*`,
      [workerId, leaseSeconds, limit]
    );
    return result.rows;
  }

  async completeDetailTask(taskId, patch) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const updated = await client.query(
        `UPDATE ${SCHEMA}.detail_tasks SET
           status = $2,
           attempts = $3,
           failure_reason = $4,
           next_attempt_at = COALESCE($5::timestamptz, next_attempt_at),
           website = COALESCE(website, $6),
           phone_number = COALESCE(phone_number, $7),
           address = COALESCE(address, $8),
           business_category = COALESCE(business_category, $9),
           latency_ms = COALESCE($10, latency_ms),
           navigation_failures = navigation_failures + $11,
           result = result || $12::jsonb,
           lease_owner = NULL,
           lease_expires_at = NULL,
           finished_at = CASE WHEN $2 IN ('website_found', 'website_absent', 'blocked', 'failed') THEN NOW() ELSE finished_at END,
           updated_at = NOW()
         WHERE task_id = $1 AND status = 'running' AND lease_owner = $13 AND lease_generation = $14
         RETURNING *`,
        [
          taskId, patch.status, patch.attempts, patch.failureReason, patch.nextAttemptAt,
          patch.website, patch.phoneNumber, patch.address, patch.businessCategory,
          patch.latencyMs, patch.navigationFailure ? 1 : 0, JSON.stringify(patch.result || {}),
          patch.workerId, patch.leaseGeneration
        ]
      );
      const task = updated.rows[0];
      if (task && ['website_found', 'website_absent'].includes(task.status)) {
        const members = await client.query(
          `SELECT business_id FROM ${SCHEMA}.detail_task_members WHERE task_id = $1`,
          [taskId]
        );
        for (const member of members.rows) {
          await this.applyDetailToBusiness(client, member.business_id, task, { cacheHit: false });
        }
      }
      await client.query('COMMIT');
      return task || null;
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    } finally {
      client.release();
    }
  }

  async releaseDetailTask(taskId, { workerId, leaseGeneration }) {
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.detail_tasks SET
         status = 'pending', lease_owner = NULL, lease_expires_at = NULL, updated_at = NOW()
       WHERE task_id = $1 AND status = 'running' AND lease_owner = $2 AND lease_generation = $3`,
      [taskId, workerId, leaseGeneration]
    );
    return result.rowCount > 0;
  }

  async releaseDetailLeases(workerId) {
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.detail_tasks SET
         status = CASE WHEN attempts > 0 THEN 'retry_pending' ELSE 'pending' END,
         lease_owner = NULL, lease_expires_at = NULL,
         lease_generation = lease_generation + 1, updated_at = NOW()
       WHERE status = 'running' AND lease_owner = $1`,
      [workerId]
    );
    return result.rowCount;
  }

  async recoverDetailLeases({ workerId, force = false } = {}) {
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.detail_tasks SET
         status = CASE WHEN attempts > 0 THEN 'retry_pending' ELSE 'pending' END,
         lease_owner = NULL, lease_expires_at = NULL,
         lease_generation = lease_generation + 1, next_attempt_at = NOW(), updated_at = NOW()
       WHERE status = 'running' AND (
         lease_expires_at IS NULL OR lease_expires_at < NOW()
         OR ($2::boolean AND lease_owner = $1)
       )`,
      [workerId, force]
    );
    return result.rowCount;
  }

  async listBusinessesMissingWebsite({ planId = null, executionId = null, searchJobId = null }) {
    const result = await this.pool.query(
      `SELECT b.*, e.plan_id
       FROM ${SCHEMA}.businesses b
       JOIN ${SCHEMA}.executions e ON e.execution_id = b.execution_id
       WHERE (b.website IS NULL OR b.website = '')
         AND ($1::uuid IS NULL OR e.plan_id = $1)
         AND ($2::uuid IS NULL OR b.execution_id = $2)
         AND ($3::uuid IS NULL OR b.search_job_id = $3)
       ORDER BY b.created_at, b.business_id`,
      [planId, executionId, searchJobId]
    );
    return result.rows.map((row) => ({ ...businessToJson(row), planId: row.plan_id }));
  }

  async getDetailMetrics({ planId = null, searchJobId = null, executionId = null } = {}) {
    const result = await this.pool.query(
      `SELECT
         COUNT(*) FILTER (WHERE t.status = 'pending')::int AS pending,
         COUNT(*) FILTER (WHERE t.status = 'running')::int AS running,
         COUNT(*) FILTER (WHERE t.status IN ('website_found', 'website_absent'))::int AS completed,
         COUNT(*) FILTER (WHERE t.status = 'retry_pending')::int AS retrying,
         COUNT(*) FILTER (WHERE t.status = 'blocked')::int AS blocked,
         COUNT(*) FILTER (WHERE t.status = 'failed')::int AS failed,
         COUNT(*) FILTER (WHERE t.status = 'website_found')::int AS websites_recovered,
         COUNT(*) FILTER (WHERE t.phone_number IS NOT NULL)::int AS phones_recovered,
         COUNT(*) FILTER (WHERE t.address IS NOT NULL)::int AS addresses_recovered,
         COUNT(*) FILTER (WHERE m.cache_hit)::int AS cache_hits,
         COALESCE(SUM(t.navigation_failures), 0)::int AS navigation_failures,
         AVG(t.latency_ms) FILTER (WHERE t.latency_ms IS NOT NULL) AS avg_latency_ms
       FROM ${SCHEMA}.detail_tasks t
       LEFT JOIN ${SCHEMA}.detail_task_members m ON m.task_id = t.task_id
       WHERE ($1::uuid IS NULL OR m.plan_id = $1)
         AND ($2::uuid IS NULL OR m.search_job_id = $2)
         AND ($3::uuid IS NULL OR m.execution_id = $3)`,
      [planId, searchJobId, executionId]
    );
    const row = result.rows[0] || {};
    return {
      pending: row.pending || 0,
      running: row.running || 0,
      completed: row.completed || 0,
      retrying: row.retrying || 0,
      blocked: row.blocked || 0,
      failed: row.failed || 0,
      websitesRecovered: row.websites_recovered || 0,
      phonesRecovered: row.phones_recovered || 0,
      addressesRecovered: row.addresses_recovered || 0,
      cacheHits: row.cache_hits || 0,
      navigationFailures: Number(row.navigation_failures || 0),
      averageLatencyMs: row.avg_latency_ms === null || row.avg_latency_ms === undefined ? null : Number(row.avg_latency_ms)
    };
  }

  async getExecution(executionId) {
    const result = await this.pool.query(
      `SELECT e.*,
              (SELECT COUNT(*) FROM ${SCHEMA}.businesses b
               WHERE b.execution_id = e.execution_id)::bigint AS business_count
       FROM ${SCHEMA}.executions e WHERE e.execution_id = $1`,
      [executionId]
    );
    return result.rows[0] ? executionToJson(result.rows[0]) : null;
  }

  async listBusinesses(executionId, limit, offset) {
    const [businesses, count] = await Promise.all([
      this.pool.query(
        `SELECT * FROM ${SCHEMA}.businesses
         WHERE execution_id = $1
         ORDER BY company_name COLLATE "C", listing_id
         LIMIT $2 OFFSET $3`,
        [executionId, limit, offset]
      ),
      this.pool.query(
        `SELECT COUNT(*)::bigint AS total FROM ${SCHEMA}.businesses
         WHERE execution_id = $1`,
        [executionId]
      )
    ]);
    return {
      executionId,
      total: Number(count.rows[0].total),
      limit,
      offset,
      nextOffset: offset + businesses.rowCount < Number(count.rows[0].total)
        ? offset + businesses.rowCount
        : null,
      businesses: businesses.rows.map(businessToJson)
    };
  }
}

function workerStateToJson(row) {
  if (!row) return null;
  return {
    status: row.status,
    planId: row.plan_id,
    workerId: row.worker_id,
    currentExecutionId: row.current_execution_id,
    retryFailedOnStart: row.retry_failed_on_start,
    lastError: row.last_error,
    updatedAt: row.updated_at
  };
}

function executionToJson(row) {
  return {
    executionId: row.execution_id,
    planId: row.plan_id,
    searchJobId: row.search_job_id,
    searchQuery: row.search_query,
    status: row.status,
    terminationReason: row.termination_reason,
    completenessUncertain: row.completeness_uncertain,
    scrollIterations: Number(row.scroll_iterations),
    duplicateListings: Number(row.duplicate_listings),
    businessesDiscovered: Number(row.business_count ?? row.businesses_discovered),
    attemptCount: row.attempt_count,
    restartCount: row.restart_count,
    workerId: row.worker_id,
    leaseSeconds: row.lease_seconds,
    leaseExpiresAt: row.lease_expires_at,
    claimedJob: row.claimed_job,
    providerRestriction: row.provider_restriction,
    error: row.error,
    startedAt: row.started_at,
    lastStartedAt: row.last_started_at,
    finishedAt: row.finished_at,
    actualViewport: row.actual_viewport || null,
    createdAt: row.created_at,
    updatedAt: row.updated_at
  };
}

function businessToJson(row) {
  return {
    businessId: row.business_id,
    executionId: row.execution_id,
    searchJobId: row.search_job_id,
    listingId: row.listing_id,
    placeId: row.place_id,
    companyName: row.company_name,
    googleMapsUrl: row.google_maps_url,
    website: row.website,
    phoneNumber: row.phone_number,
    address: row.address,
    businessCategory: row.business_category,
    latitude: row.latitude === null ? null : Number(row.latitude),
    longitude: row.longitude === null ? null : Number(row.longitude),
    sourceQuery: row.source_query,
    extractedAt: row.extracted_at,
    rawDetails: row.raw_details
  };
}

async function runMigrations(pool) {
  const directory = path.join(__dirname, '..', 'db', 'migrations');
  const files = (await fs.readdir(directory))
    .filter((file) => file.endsWith('.sql'))
    .sort();
  await pool.query(`CREATE SCHEMA IF NOT EXISTS ${SCHEMA}`);
  await pool.query(
    `CREATE TABLE IF NOT EXISTS ${SCHEMA}.schema_migrations (
       version TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
     )`
  );
  for (const file of files) {
    const version = path.basename(file);
    const found = await pool.query(
      `SELECT 1 FROM ${SCHEMA}.schema_migrations WHERE version = $1`,
      [version]
    );
    if (found.rowCount) continue;
    const sql = await fs.readFile(path.join(directory, file), 'utf8');
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      await client.query(sql);
      await client.query(
        `INSERT INTO ${SCHEMA}.schema_migrations (version) VALUES ($1)`,
        [version]
      );
      await client.query('COMMIT');
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    } finally {
      client.release();
    }
  }
}

module.exports = {
  MapsWorkerRepository,
  runMigrations,
  executionToJson,
  businessToJson
};
