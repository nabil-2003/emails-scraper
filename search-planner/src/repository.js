'use strict';

const fs = require('node:fs/promises');
const path = require('node:path');
const SCHEMA = 'search_planner';

class PlannerRepository {
  constructor(pool) {
    this.pool = pool;
  }

  async ping() {
    await this.pool.query('SELECT 1');
  }

  async createPlan(plan) {
    const result = await this.pool.query(
      `INSERT INTO ${SCHEMA}.search_plans
        (plan_id, request_hash, country_code, country_input, keywords,
         city_input, city_key, status, phase)
       VALUES ($1, $2, $3, $4, $5, $6, $7, 'queued', 'queued')
       ON CONFLICT (request_hash) DO NOTHING
       RETURNING plan_id`,
      [
        plan.planId,
        plan.requestHash,
        plan.countryCode,
        plan.countryInput,
        JSON.stringify(plan.keywords),
        plan.cityInput,
        plan.cityKey
      ]
    );
    const row = await this.getPlan(plan.planId);
    return { plan: row, created: result.rowCount === 1 };
  }

  async getPlan(planId, client = this.pool) {
    const result = await client.query(
      `SELECT p.*,
         (SELECT COUNT(*) FROM ${SCHEMA}.plan_locations l
          WHERE l.plan_id = p.plan_id)::bigint AS location_rows,
         (SELECT COUNT(*) FROM ${SCHEMA}.search_jobs j
          WHERE j.plan_id = p.plan_id)::bigint AS job_rows,
         (SELECT COUNT(*) FROM ${SCHEMA}.search_jobs j
          WHERE j.plan_id = p.plan_id AND j.status = 'pending')::bigint AS pending_jobs,
         (SELECT COUNT(*) FROM ${SCHEMA}.search_jobs j
          WHERE j.plan_id = p.plan_id AND j.status = 'running')::bigint AS running_jobs,
         (SELECT COUNT(*) FROM ${SCHEMA}.search_jobs j
          WHERE j.plan_id = p.plan_id AND j.status = 'succeeded')::bigint AS succeeded_jobs,
         (SELECT COUNT(*) FROM ${SCHEMA}.search_jobs j
          WHERE j.plan_id = p.plan_id AND j.status = 'failed')::bigint AS failed_jobs
       FROM ${SCHEMA}.search_plans p WHERE p.plan_id = $1`,
      [planId]
    );
    return result.rows[0] || null;
  }

  async listResumablePlans() {
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.search_plans
       SET status = CASE WHEN pause_requested THEN 'paused' ELSE 'queued' END,
           updated_at = NOW()
       WHERE status = 'processing'
       RETURNING plan_id`
    );
    const queued = await this.pool.query(
      `SELECT plan_id FROM ${SCHEMA}.search_plans
       WHERE status = 'queued' ORDER BY created_at`
    );
    return { recovered: result.rowCount, planIds: queued.rows.map((row) => row.plan_id) };
  }

  async claimPlan(planId) {
    const client = await this.pool.connect();
    try {
      const lock = await client.query(
        'SELECT pg_try_advisory_lock(hashtextextended($1, 0)) AS acquired',
        [`search-planner:${planId}`]
      );
      if (!lock.rows[0].acquired) {
        client.release();
        return null;
      }
      const claimed = await client.query(
        `UPDATE ${SCHEMA}.search_plans
         SET status = 'processing', pause_requested = FALSE, updated_at = NOW()
         WHERE plan_id = $1 AND status IN ('queued', 'processing')
         RETURNING plan_id`,
        [planId]
      );
      if (!claimed.rowCount) {
        await client.query(
          'SELECT pg_advisory_unlock(hashtextextended($1, 0))',
          [`search-planner:${planId}`]
        );
        client.release();
        return null;
      }
      let released = false;
      return {
        client,
        release: async () => {
          if (released) return;
          released = true;
          try {
            await client.query(
              'SELECT pg_advisory_unlock(hashtextextended($1, 0))',
              [`search-planner:${planId}`]
            );
          } finally {
            client.release();
          }
        }
      };
    } catch (error) {
      client.release();
      throw error;
    }
  }

  async getCheckpoint(planId, key, client = this.pool) {
    const result = await client.query(
      `SELECT * FROM ${SCHEMA}.planning_checkpoints
       WHERE plan_id = $1 AND checkpoint_key = $2`,
      [planId, key]
    );
    return result.rows[0] || null;
  }

  async persistCountryPlacesPage({
    planId,
    places,
    nextOffset,
    complete,
    total,
    geographicJobId,
    reconciliation,
    countryName
  }, client) {
    await client.query('BEGIN');
    try {
      const payload = places.map((place) => ({
        location_kind: 'country_place',
        geoname_id: place.geonameId,
        name: place.name,
        region_name: place.adminName1,
        region_code: place.adminCode1,
        country_code: place.countryCode,
        country_name: place.countryName,
        latitude: place.latitude,
        longitude: place.longitude,
        bounding_box: null,
        population: place.population,
        feature_code: place.featureCode,
        provider_record: place
      }));
      const inserted = payload.length
        ? await client.query(
          `INSERT INTO ${SCHEMA}.plan_locations
            (plan_id, location_kind, geoname_id, name, region_name, region_code,
             country_code, country_name, latitude, longitude, bounding_box, population,
             feature_code, provider_record)
           SELECT $1, x.location_kind, x.geoname_id, x.name, x.region_name,
                  x.region_code, x.country_code, x.country_name, x.latitude, x.longitude,
                  x.bounding_box, x.population, x.feature_code, x.provider_record
           FROM jsonb_to_recordset($2::jsonb) AS x(
             location_kind text, geoname_id bigint, name text, region_name text,
             region_code text, country_code char(2), country_name text, latitude double precision,
             longitude double precision, bounding_box jsonb, population bigint,
             feature_code text, provider_record jsonb)
           ON CONFLICT (plan_id, location_kind, geoname_id) DO NOTHING`,
          [planId, JSON.stringify(payload)]
        )
        : { rowCount: 0 };
      const duplicates = places.length - inserted.rowCount;
      const checkpointState = {
        total,
        geographicJobId,
        reconciliation
      };
      await client.query(
        `INSERT INTO ${SCHEMA}.planning_checkpoints
          (plan_id, checkpoint_key, cursor_value, state, status, updated_at)
         VALUES ($1, 'country_places', $2, $3, $4, NOW())
         ON CONFLICT (plan_id, checkpoint_key) DO UPDATE SET
           cursor_value = EXCLUDED.cursor_value,
           state = EXCLUDED.state,
           status = EXCLUDED.status,
           updated_at = NOW()`,
        [
          planId,
          nextOffset,
          JSON.stringify(checkpointState),
          complete ? 'complete' : 'running'
        ]
      );
      await client.query(
        `UPDATE ${SCHEMA}.search_plans SET
           geographic_job_id = $2,
           country_name = COALESCE($7, country_name),
           geographic_reconciliation = $3,
           geographic_location_total = $4,
           imported_location_count = imported_location_count + $5,
           duplicate_location_count = duplicate_location_count + $6,
           phase = 'country_places',
           updated_at = NOW()
         WHERE plan_id = $1`,
        [
          planId,
          geographicJobId,
          JSON.stringify(reconciliation || {}),
          total,
          inserted.rowCount,
          duplicates,
          countryName
        ]
      );
      await client.query('COMMIT');
      return { inserted: inserted.rowCount, duplicates };
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    }
  }

  async persistAnomalyPage({ planId, anomalies, nextOffset, complete }, client) {
    await client.query('BEGIN');
    try {
      const payload = anomalies.map((item, index) => ({
        source_offset: nextOffset - anomalies.length + index,
        anomaly_type: item.anomaly_type || item.anomalyType || 'unknown',
        partition_key: item.partition_key || item.partitionKey || null,
        geoname_id: item.geoname_id || item.geonameId || null,
        details: item.details || {},
        provider_created_at: item.created_at || item.createdAt || null
      }));
      if (payload.length) {
        await client.query(
          `INSERT INTO ${SCHEMA}.plan_anomalies
            (plan_id, source_offset, anomaly_type, partition_key, geoname_id,
             details, provider_created_at)
           SELECT $1, x.source_offset, x.anomaly_type, x.partition_key,
                  x.geoname_id, x.details, x.provider_created_at
           FROM jsonb_to_recordset($2::jsonb) AS x(
             source_offset bigint, anomaly_type text, partition_key text,
             geoname_id bigint, details jsonb, provider_created_at timestamptz)
           ON CONFLICT (plan_id, source_offset) DO NOTHING`,
          [planId, JSON.stringify(payload)]
        );
      }
      await client.query(
        `INSERT INTO ${SCHEMA}.planning_checkpoints
          (plan_id, checkpoint_key, cursor_value, state, status, updated_at)
         VALUES ($1, 'geographic_anomalies', $2, '{}'::jsonb, $3, NOW())
         ON CONFLICT (plan_id, checkpoint_key) DO UPDATE SET
           cursor_value = EXCLUDED.cursor_value,
           status = EXCLUDED.status,
           updated_at = NOW()`,
        [planId, nextOffset, complete ? 'complete' : 'running']
      );
      await client.query(
        `UPDATE ${SCHEMA}.search_plans SET
           anomaly_count = (SELECT COUNT(*) FROM ${SCHEMA}.plan_anomalies WHERE plan_id = $1),
           phase = 'geographic_anomalies',
           updated_at = NOW()
         WHERE plan_id = $1`,
        [planId]
      );
      await client.query('COMMIT');
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    }
  }

  async saveCityResolution({ planId, result }, client) {
    await client.query('BEGIN');
    try {
      const resolved = result.status === 'resolved' && result.resolvedCity;
      let insertedCount = 0;
      if (resolved) {
        const city = result.resolvedCity;
        const locations = [{
          location_kind: 'city',
          geoname_id: city.geonameId,
          name: city.name,
          region_name: city.region || city.adminName1,
          region_code: city.adminCode1,
          country_code: city.countryCode,
          country_name: city.countryName,
          latitude: city.latitude,
          longitude: city.longitude,
          bounding_box: city.boundary || null,
          population: city.population,
          feature_code: city.featureCode,
          provider_record: city
        }, ...result.neighborhoods.map((place) => ({
          location_kind: 'neighborhood',
          geoname_id: place.geonameId,
          name: place.name,
          region_name: place.region || place.adminName1,
          region_code: place.adminCode1,
          country_code: place.countryCode,
          country_name: place.countryName,
          latitude: place.latitude,
          longitude: place.longitude,
          bounding_box: null,
          population: place.population,
          feature_code: place.featureCode,
          provider_record: place
        }))];
        const inserted = await client.query(
          `INSERT INTO ${SCHEMA}.plan_locations
            (plan_id, location_kind, geoname_id, name, region_name, region_code,
             country_code, country_name, latitude, longitude, bounding_box, population,
             feature_code, provider_record)
           SELECT $1, x.location_kind, x.geoname_id, x.name, x.region_name,
                  x.region_code, x.country_code, x.country_name, x.latitude, x.longitude,
                  x.bounding_box, x.population, x.feature_code, x.provider_record
           FROM jsonb_to_recordset($2::jsonb) AS x(
             location_kind text, geoname_id bigint, name text, region_name text,
             region_code text, country_code char(2), country_name text, latitude double precision,
             longitude double precision, bounding_box jsonb, population bigint,
             feature_code text, provider_record jsonb)
           ON CONFLICT (plan_id, location_kind, geoname_id) DO NOTHING`,
          [planId, JSON.stringify(locations)]
        );
        insertedCount = inserted.rowCount;
        await client.query(
          `INSERT INTO ${SCHEMA}.planning_checkpoints
            (plan_id, checkpoint_key, cursor_value, state, status, updated_at)
           VALUES ($1, 'city_resolution', 1, $2, 'complete', NOW())
           ON CONFLICT (plan_id, checkpoint_key) DO UPDATE SET
             cursor_value = 1, state = EXCLUDED.state, status = 'complete',
             updated_at = NOW()`,
          [planId, JSON.stringify({ neighborhoods: result.neighborhoods.length })]
        );
      }
      const status = resolved ? 'processing' : 'needs_resolution';
      await client.query(
        `UPDATE ${SCHEMA}.search_plans SET
           geographic_city_result = $2,
           country_name = COALESCE($7, country_name),
           geographic_location_total = $3,
           imported_location_count = $4,
           status = $5,
           phase = $6,
           updated_at = NOW(),
           finished_at = CASE WHEN $5 = 'needs_resolution' THEN NOW() ELSE NULL END
         WHERE plan_id = $1`,
        [
          planId,
          JSON.stringify(result),
          resolved ? 1 + result.neighborhoods.length : result.candidateCount || 0,
          insertedCount,
          status,
          resolved ? 'generate_jobs' : 'city_resolution',
          resolved ? result.resolvedCity.countryName : null
        ]
      );
      await client.query('COMMIT');
      return { resolved: Boolean(resolved), inserted: insertedCount };
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    }
  }

  async getGenerationPage(planId, kind, offset, limit, client) {
    const result = await client.query(
      `SELECT * FROM ${SCHEMA}.plan_locations
       WHERE plan_id = $1 AND location_kind = $2
       ORDER BY population DESC NULLS LAST, name COLLATE "C",
                COALESCE(region_name, '') COLLATE "C",
                COALESCE(region_code, '') COLLATE "C", geoname_id
       LIMIT $3 OFFSET $4`,
      [planId, kind, limit, offset]
    );
    return result.rows;
  }

  async countGenerationLocations(planId, kind, client) {
    const result = await client.query(
      `SELECT COUNT(*)::bigint AS count FROM ${SCHEMA}.plan_locations
       WHERE plan_id = $1 AND location_kind = $2`,
      [planId, kind]
    );
    return Number(result.rows[0].count);
  }

  async persistGeneratedJobs({ planId, jobs, nextCursor, complete }, client) {
    await client.query('BEGIN');
    try {
      let insertedCount = 0;
      if (jobs.length) {
        const inserted = await client.query(
          `INSERT INTO ${SCHEMA}.search_jobs
            (job_id, plan_id, dedupe_key, keyword_order, keyword, search_query,
             country_code, city_name, region_name, region_code, geoname_id, latitude,
             longitude, bounding_box, population, priority, parent_job_id, search_scope)
           SELECT x.job_id, $1, x.dedupe_key, x.keyword_order, x.keyword,
                  x.search_query, x.country_code, x.city_name, x.region_name,
                  x.region_code, x.geoname_id, x.latitude, x.longitude, x.bounding_box,
                  x.population, x.priority, x.parent_job_id, x.search_scope
           FROM jsonb_to_recordset($2::jsonb) AS x(
             job_id uuid, dedupe_key text, keyword_order integer, keyword text,
             search_query text, country_code char(2), city_name text,
             region_name text, region_code text, geoname_id bigint, latitude double precision,
             longitude double precision, bounding_box jsonb, population bigint,
             priority bigint, parent_job_id uuid, search_scope text)
           ON CONFLICT (plan_id, dedupe_key) DO NOTHING`,
          [planId, JSON.stringify(jobs)]
        );
        insertedCount = inserted.rowCount;
      }
      await client.query(
        `INSERT INTO ${SCHEMA}.planning_checkpoints
          (plan_id, checkpoint_key, cursor_value, state, status, updated_at)
         VALUES ($1, 'job_generation', $2, '{}'::jsonb, $3, NOW())
         ON CONFLICT (plan_id, checkpoint_key) DO UPDATE SET
           cursor_value = EXCLUDED.cursor_value, status = EXCLUDED.status,
           updated_at = NOW()`,
        [planId, nextCursor, complete ? 'complete' : 'running']
      );
      await client.query(
        `UPDATE ${SCHEMA}.search_plans SET
           generation_cursor = $2,
           generated_job_count = generated_job_count + $3,
           duplicate_job_count = duplicate_job_count + $4,
           phase = 'generate_jobs',
           updated_at = NOW()
         WHERE plan_id = $1`,
        [planId, nextCursor, insertedCount, jobs.length - insertedCount]
      );
      await client.query('COMMIT');
      return { inserted: insertedCount, duplicates: jobs.length - insertedCount };
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    }
  }

  async controlState(planId, client = this.pool) {
    const result = await client.query(
      `SELECT status, pause_requested FROM ${SCHEMA}.search_plans WHERE plan_id = $1`,
      [planId]
    );
    return result.rows[0] || null;
  }

  async pausePlan(planId) {
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.search_plans SET
         status = CASE WHEN status = 'queued' THEN 'paused' ELSE status END,
         pause_requested = CASE WHEN status = 'processing' THEN TRUE ELSE pause_requested END,
         updated_at = NOW()
       WHERE plan_id = $1 AND status IN ('queued', 'processing', 'paused')
       RETURNING status, pause_requested`,
      [planId]
    );
    return result.rows[0] || null;
  }

  async acknowledgePause(planId, client) {
    await client.query(
      `UPDATE ${SCHEMA}.search_plans
       SET status = 'paused', pause_requested = FALSE, updated_at = NOW()
       WHERE plan_id = $1 AND pause_requested = TRUE`,
      [planId]
    );
  }

  async resumePlan(planId) {
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.search_plans SET
         status = 'queued', pause_requested = FALSE, last_error = NULL,
         finished_at = NULL, updated_at = NOW()
       WHERE plan_id = $1 AND status IN ('paused', 'failed')
       RETURNING plan_id`,
      [planId]
    );
    return result.rowCount === 1;
  }

  async finishPlan(planId, client) {
    await client.query(
      `UPDATE ${SCHEMA}.search_plans
       SET status = 'complete', phase = 'complete', pause_requested = FALSE,
           last_error = NULL, finished_at = NOW(), updated_at = NOW()
       WHERE plan_id = $1`,
      [planId]
    );
  }

  async failPlan(planId, error, client = this.pool) {
    await client.query(
      `UPDATE ${SCHEMA}.search_plans
       SET status = 'failed', last_error = $2, finished_at = NOW(), updated_at = NOW()
       WHERE plan_id = $1 AND status = 'processing'`,
      [planId, JSON.stringify({
        message: error.message || String(error),
        code: error.code || 'PLANNING_ERROR',
        statusCode: error.statusCode || null
      })]
    );
  }

  async getPlanJobs(planId, limit, offset) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.search_jobs WHERE plan_id = $1
       ORDER BY priority DESC NULLS LAST, city_name COLLATE "C",
                COALESCE(region_name, '') COLLATE "C",
                COALESCE(region_code, '') COLLATE "C", geoname_id,
                keyword_order, created_at, job_id
       LIMIT $2 OFFSET $3`,
      [planId, limit, offset]
    );
    return result.rows.map(jobToJson);
  }

  async getPlanAnomalies(planId, limit, offset) {
    const result = await this.pool.query(
      `SELECT source_offset, anomaly_type, partition_key, geoname_id,
              details, provider_created_at, imported_at
       FROM ${SCHEMA}.plan_anomalies
       WHERE plan_id = $1 ORDER BY source_offset LIMIT $2 OFFSET $3`,
      [planId, limit, offset]
    );
    return result.rows;
  }

  async getExpansionLocations(planId, geonameIds) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.plan_locations
       WHERE plan_id = $1 AND location_kind = 'neighborhood'
         AND ($2::bigint[] IS NULL OR geoname_id = ANY($2::bigint[]))
       ORDER BY population DESC NULLS LAST, name COLLATE "C", geoname_id`,
      [planId, geonameIds]
    );
    return result.rows;
  }

  async getCityParentJobs(planId) {
    const result = await this.pool.query(
      `SELECT job_id, keyword_order FROM ${SCHEMA}.search_jobs
       WHERE plan_id = $1 AND search_scope = 'whole_city'`,
      [planId]
    );
    return result.rows;
  }

  async getCityLocation(planId) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.plan_locations
       WHERE plan_id = $1 AND location_kind = 'city'`,
      [planId]
    );
    return result.rows[0] || null;
  }

  async insertExpansionJobs(planId, jobs) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      let insertedCount = 0;
      if (jobs.length) {
        const inserted = await client.query(
          `INSERT INTO ${SCHEMA}.search_jobs
            (job_id, plan_id, dedupe_key, keyword_order, keyword, search_query,
             country_code, city_name, region_name, region_code, geoname_id, latitude,
             longitude, bounding_box, population, priority, parent_job_id, search_scope)
           SELECT x.job_id, $1, x.dedupe_key, x.keyword_order, x.keyword,
                  x.search_query, x.country_code, x.city_name, x.region_name,
                  x.region_code, x.geoname_id, x.latitude, x.longitude, x.bounding_box,
                  x.population, x.priority, x.parent_job_id, x.search_scope
           FROM jsonb_to_recordset($2::jsonb) AS x(
             job_id uuid, dedupe_key text, keyword_order integer, keyword text,
             search_query text, country_code char(2), city_name text,
             region_name text, region_code text, geoname_id bigint, latitude double precision,
             longitude double precision, bounding_box jsonb, population bigint,
             priority bigint, parent_job_id uuid, search_scope text)
           ON CONFLICT (plan_id, dedupe_key) DO NOTHING`,
          [planId, JSON.stringify(jobs)]
        );
        insertedCount = inserted.rowCount;
      }
      const duplicates = jobs.length - insertedCount;
      await client.query(
        `UPDATE ${SCHEMA}.search_plans
         SET generated_job_count = generated_job_count + $2,
             duplicate_job_count = duplicate_job_count + $3,
             updated_at = NOW()
         WHERE plan_id = $1`,
        [planId, insertedCount, duplicates]
      );
      await client.query('COMMIT');
      return { inserted: insertedCount, duplicates };
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    } finally {
      client.release();
    }
  }

  async claimJobs({ planId, workerId, limit, leaseSeconds, retryFailed }) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const plan = await client.query(
        `SELECT status, pause_requested FROM ${SCHEMA}.search_plans
         WHERE plan_id = $1 FOR UPDATE`,
        [planId]
      );
      if (!plan.rowCount) {
        await client.query('ROLLBACK');
        return null;
      }
      if (!['processing', 'complete'].includes(plan.rows[0].status) ||
          plan.rows[0].pause_requested) {
        await client.query('COMMIT');
        return [];
      }
      await client.query(
        `UPDATE ${SCHEMA}.search_jobs
         SET status = 'pending', lease_owner = NULL, lease_expires_at = NULL,
             updated_at = NOW()
         WHERE plan_id = $1 AND status = 'running'
           AND lease_expires_at <= NOW()`,
        [planId]
      );
      if (retryFailed) {
        await client.query(
          `UPDATE ${SCHEMA}.search_jobs SET status = 'pending', updated_at = NOW()
           WHERE plan_id = $1 AND status = 'failed'`,
          [planId]
        );
      }
      const claimed = await client.query(
        `WITH selected AS (
           SELECT job_id FROM ${SCHEMA}.search_jobs
           WHERE plan_id = $1 AND status = 'pending'
           ORDER BY priority DESC NULLS LAST, city_name COLLATE "C",
                    COALESCE(region_name, '') COLLATE "C", geoname_id,
                    keyword_order, created_at, job_id
           LIMIT $2 FOR UPDATE SKIP LOCKED
         )
         UPDATE ${SCHEMA}.search_jobs j SET
           status = 'running', attempt_count = attempt_count + 1,
           lease_owner = $3,
           lease_expires_at = NOW() + ($4 * INTERVAL '1 second'),
           updated_at = NOW()
         FROM selected s WHERE j.job_id = s.job_id
         RETURNING j.*`,
        [planId, limit, workerId, leaseSeconds]
      );
      await client.query('COMMIT');
      return claimed.rows.map(jobToJson);
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    } finally {
      client.release();
    }
  }

  async saveJobResult({ jobId, workerId, status, result }) {
    const updated = await this.pool.query(
      `UPDATE ${SCHEMA}.search_jobs SET
         status = $3, result = $4, lease_owner = NULL, lease_expires_at = NULL,
         updated_at = NOW()
       WHERE job_id = $1 AND status = 'running' AND lease_owner = $2
         AND lease_expires_at > NOW()
       RETURNING job_id, status, attempt_count, updated_at`,
      [jobId, workerId, status, result === undefined ? null : JSON.stringify(result)]
    );
    return updated.rows[0] || null;
  }

  async renewJobLease({ jobId, workerId, leaseSeconds }) {
    const updated = await this.pool.query(
      `UPDATE ${SCHEMA}.search_jobs SET
         lease_expires_at = NOW() + ($3 * INTERVAL '1 second'),
         updated_at = NOW()
       WHERE job_id = $1 AND status = 'running' AND lease_owner = $2
         AND lease_expires_at > NOW()
       RETURNING job_id, lease_expires_at`,
      [jobId, workerId, leaseSeconds]
    );
    return updated.rows[0] || null;
  }

  async createCoverageJob(planId, input) {
    const plan = await this.getPlan(planId);
    if (!plan || !plan.city_input || plan.status !== 'complete') return null;
    const keywordOrder = plan.keywords.indexOf(input.keyword);
    if (keywordOrder < 0) return null;
    const city = plan.geographic_city_result?.resolvedCity;
    if (!city) return null;
    const result = await this.pool.query(
      `INSERT INTO ${SCHEMA}.search_jobs
       (job_id, plan_id, dedupe_key, keyword_order, keyword, search_query,
        country_code, city_name, region_name, region_code, geoname_id,
        latitude, longitude, priority, search_scope, requested_viewport)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,
               'geographic_subdivision',$15)
       ON CONFLICT (plan_id,dedupe_key) DO NOTHING RETURNING *`,
      [input.jobId, planId, input.fingerprint, keywordOrder, input.keyword,
        input.searchQuery, plan.country_code, city.name, city.region,
        city.adminCode1, city.geonameId, input.center.latitude,
        input.center.longitude, input.priority || 0,
        JSON.stringify({ center: input.center, zoom: input.zoom })]
    );
    if (result.rowCount) return { job: jobToJson(result.rows[0]), created: true };
    const existing = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.search_jobs WHERE plan_id=$1 AND dedupe_key=$2`,
      [planId, input.fingerprint]
    );
    return { job: jobToJson(existing.rows[0]), created: false };
  }
}

function jobToJson(row) {
  return {
    jobId: row.job_id,
    planId: row.plan_id,
    keyword: row.keyword,
    searchQuery: row.search_query,
    countryCode: row.country_code.trim(),
    cityName: row.city_name,
    regionName: row.region_name,
    regionCode: row.region_code,
    geonameId: row.geoname_id === null ? null : Number(row.geoname_id),
    coordinates: row.latitude === null || row.latitude === undefined
      ? null
      : { latitude: Number(row.latitude), longitude: Number(row.longitude) },
    boundingBox: row.bounding_box,
    requestedViewport: row.requested_viewport || null,
    population: row.population === null ? null : Number(row.population),
    priority: row.priority === null ? null : Number(row.priority),
    parentJobId: row.parent_job_id,
    searchScope: row.search_scope,
    status: row.status,
    attemptCount: row.attempt_count,
    leaseOwner: row.lease_owner,
    leaseExpiresAt: row.lease_expires_at,
    result: row.result,
    createdAt: row.created_at,
    updatedAt: row.updated_at
  };
}

async function runMigrations(pool) {
  const directory = path.join(__dirname, '..', 'db', 'migrations');
  const files = (await fs.readdir(directory))
    .filter((file) => file.endsWith('.sql'))
    .sort();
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
        await client.query(
          `INSERT INTO ${SCHEMA}.schema_migrations (version) VALUES ($1)`,
          [version]
        );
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

module.exports = { PlannerRepository, runMigrations, jobToJson };
