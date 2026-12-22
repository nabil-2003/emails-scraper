'use strict';

const fs = require('node:fs/promises');
const path = require('node:path');
const { randomUUID } = require('node:crypto');

const SCHEMA = 'maps_worker';

class MapsWorkerRepository {
  constructor(pool) {
    this.pool = pool;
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
         RETURNING 1`,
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

      if (!inserted.rowCount) {
        const enriched = await client.query(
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
           RETURNING 1`,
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
