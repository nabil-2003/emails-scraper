'use strict';

const fs = require('node:fs/promises');
const path = require('node:path');

class Repository {
  constructor(pool) {
    this.pool = pool;
  }

  async ping() {
    await this.pool.query('SELECT 1');
  }

  async getProviderCooldown(providerKey, now = new Date()) {
    const result = await this.pool.query(
      'SELECT retry_at, provider_code, reason FROM geonames_provider_cooldowns WHERE provider_key = $1 AND retry_at > $2',
      [providerKey, now]
    );
    return result.rows[0] || null;
  }

  async setProviderCooldown(providerKey, providerCode, reason, now = new Date()) {
    const result = await this.pool.query(
      `WITH cooldown AS (
         INSERT INTO geonames_provider_cooldowns (provider_key, retry_at, provider_code, reason, updated_at)
         VALUES ($1, $2::timestamptz + interval '1 hour', $3, $4, $2)
         ON CONFLICT (provider_key) DO UPDATE SET
           retry_at = GREATEST(geonames_provider_cooldowns.retry_at, EXCLUDED.retry_at),
           provider_code = EXCLUDED.provider_code, reason = EXCLUDED.reason, updated_at = $2
         RETURNING retry_at
       ), waiting AS (
         UPDATE discovery_jobs SET status = 'waiting_provider', phase = 'provider_cooldown',
           retry_at = (SELECT retry_at FROM cooldown), provider_code = $3,
           heartbeat_at = $2
         WHERE status IN ('queued', 'running', 'waiting_provider')
           AND (provider_key = $1 OR provider_key IS NULL) RETURNING id
       ) SELECT retry_at FROM cooldown`,
      [providerKey, now, providerCode, reason]
    );
    return result.rows[0].retry_at;
  }

  async waitForProvider(jobId, retryAt, error) {
    await this.pool.query(
      `UPDATE discovery_jobs SET status = 'waiting_provider', phase = 'provider_cooldown',
       retry_at = $2, error = $3, provider_code = COALESCE($4, provider_code),
       heartbeat_at = NOW()
       WHERE id = $1 AND status IN ('queued', 'running', 'waiting_provider')`,
      [jobId, retryAt, error.message || String(error), error.providerCode]
    );
  }

  async claimCitySearch(lockKey) {
    const client = await this.pool.connect();
    try {
      await client.query(
        'SELECT pg_advisory_lock(hashtextextended($1, 0))',
        [`city:${lockKey}`]
      );
      let released = false;
      return {
        client,
        release: async () => {
          if (released) return;
          released = true;
          try {
            await client.query(
              'SELECT pg_advisory_unlock(hashtextextended($1, 0))',
              [`city:${lockKey}`]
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

  async getCitySearch(countryKey, cityKey, client = this.pool) {
    const result = await client.query(
      `SELECT country_code, city_query, status, candidate_count,
              provider_request_count, result, fetched_at
       FROM city_search_cache WHERE country_key = $1 AND city_key = $2`,
      [countryKey, cityKey]
    );
    return result.rows[0] || null;
  }

  async saveCitySearch({
    countryKey,
    cityKey,
    countryCode,
    cityQuery,
    result,
    cityRecord,
    neighborhoodRecords,
    providerRequestCount
  }, client = this.pool) {
    await client.query('BEGIN');
    try {
      const city = cityRecord;
      const resolvedCountryCode = city?.countryCode || countryCode;
      const countryName = city?.countryName ||
        result.candidates.find((candidate) => candidate.countryCode === resolvedCountryCode)?.countryName ||
        resolvedCountryCode;
      if (resolvedCountryCode) {
        await client.query(
          `INSERT INTO countries (country_code, country_name)
           VALUES ($1, $2)
           ON CONFLICT (country_code) DO UPDATE
             SET country_name = COALESCE(countries.country_name, EXCLUDED.country_name),
                 updated_at = NOW()`,
          [resolvedCountryCode, countryName]
        );
      }

      if (city) {
        await client.query(
          `INSERT INTO city_records
            (geoname_id, country_code, name, toponym_name, country_name, latitude,
             longitude, population, feature_class, feature_code, admin_code1,
             admin_code2, admin_code3, admin_code4, admin_name1, boundary,
             boundary_available, provider_record)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14,
                   $15, $16, $17, $18)
           ON CONFLICT (geoname_id) DO UPDATE SET
             country_code = EXCLUDED.country_code,
             name = EXCLUDED.name,
             toponym_name = EXCLUDED.toponym_name,
             country_name = EXCLUDED.country_name,
             latitude = EXCLUDED.latitude,
             longitude = EXCLUDED.longitude,
             population = EXCLUDED.population,
             feature_class = EXCLUDED.feature_class,
             feature_code = EXCLUDED.feature_code,
             admin_code1 = EXCLUDED.admin_code1,
             admin_code2 = EXCLUDED.admin_code2,
             admin_code3 = EXCLUDED.admin_code3,
             admin_code4 = EXCLUDED.admin_code4,
             admin_name1 = EXCLUDED.admin_name1,
             boundary = EXCLUDED.boundary,
             boundary_available = EXCLUDED.boundary_available,
             provider_record = EXCLUDED.provider_record,
             updated_at = NOW()`,
          [
            city.geonameId,
            city.countryCode,
            city.name,
            city.toponymName,
            city.countryName,
            city.latitude,
            city.longitude,
            city.population,
            city.featureClass,
            city.featureCode,
            city.adminCode1,
            city.adminCode2,
            city.adminCode3,
            city.adminCode4,
            city.adminName1,
            city.boundary ? JSON.stringify(city.boundary) : null,
            Boolean(city.boundary),
            JSON.stringify(city.providerRecord)
          ]
        );
        await client.query(
          'DELETE FROM city_neighborhoods WHERE city_geoname_id = $1',
          [city.geonameId]
        );
        for (const neighborhood of neighborhoodRecords) {
          await client.query(
            `INSERT INTO city_neighborhoods
              (city_geoname_id, geoname_id, name, toponym_name, country_code,
               latitude, longitude, population, feature_class, feature_code,
               admin_code1, admin_code2, admin_name1, provider_record)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
             ON CONFLICT (city_geoname_id, geoname_id) DO UPDATE SET
               name = EXCLUDED.name,
               toponym_name = EXCLUDED.toponym_name,
               country_code = EXCLUDED.country_code,
               latitude = EXCLUDED.latitude,
               longitude = EXCLUDED.longitude,
               population = EXCLUDED.population,
               feature_class = EXCLUDED.feature_class,
               feature_code = EXCLUDED.feature_code,
               admin_code1 = EXCLUDED.admin_code1,
               admin_code2 = EXCLUDED.admin_code2,
               admin_name1 = EXCLUDED.admin_name1,
               provider_record = EXCLUDED.provider_record`,
            [
              city.geonameId,
              neighborhood.geonameId,
              neighborhood.name,
              neighborhood.toponymName,
              neighborhood.countryCode,
              neighborhood.latitude,
              neighborhood.longitude,
              neighborhood.population,
              neighborhood.featureClass,
              neighborhood.featureCode,
              neighborhood.adminCode1,
              neighborhood.adminCode2,
              neighborhood.adminName1,
              JSON.stringify(neighborhood.providerRecord)
            ]
          );
        }
      }

      await client.query(
        `INSERT INTO city_search_cache
          (country_key, city_key, country_code, city_query, status,
           candidate_count, provider_request_count, result, fetched_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NOW())
         ON CONFLICT (country_key, city_key) DO UPDATE SET
           country_code = EXCLUDED.country_code,
           city_query = EXCLUDED.city_query,
           status = EXCLUDED.status,
           candidate_count = EXCLUDED.candidate_count,
           provider_request_count = EXCLUDED.provider_request_count,
           result = EXCLUDED.result,
           fetched_at = NOW()`,
        [
          countryKey,
          cityKey,
          countryCode,
          cityQuery,
          result.status,
          result.candidateCount,
          providerRequestCount,
          JSON.stringify(result)
        ]
      );
      await client.query('COMMIT');
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    }
  }

  async createOrGetJob({ id, countryCode, countryName, refresh, providerKey = null }) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      await client.query(
        `INSERT INTO countries (country_code, country_name)
         VALUES ($1, $2)
         ON CONFLICT (country_code) DO UPDATE SET updated_at = NOW()`,
        [countryCode, countryName]
      );
      const published = await client.query(
        `SELECT j.id, j.status FROM countries c
         JOIN discovery_jobs j ON j.id = c.published_job_id
         WHERE c.country_code = $1`,
        [countryCode]
      );
      const cacheAccepted = ['complete', 'complete_with_anomalies'].includes(
        published.rows[0]?.status
      );
      if (!refresh && cacheAccepted) {
        await client.query('COMMIT');
        return {
          job: published.rows[0],
          reused: true,
          cached: true
        };
      }

      const active = await client.query(
        `SELECT * FROM discovery_jobs
         WHERE country_code = $1 AND status IN ('queued', 'running', 'waiting_provider')
         FOR UPDATE`,
        [countryCode]
      );
      if (active.rowCount) {
        await client.query('COMMIT');
        return { job: active.rows[0], reused: true, cached: false };
      }

      const inserted = await client.query(
        `INSERT INTO discovery_jobs
          (id, country_code, status, phase, refresh, cache_status, provider_key)
         VALUES ($1, $2, 'queued', 'queued', $3, $4, $5)
         ON CONFLICT (country_code) WHERE status IN ('queued', 'running', 'waiting_provider') DO NOTHING
         RETURNING *`,
        [id, countryCode, refresh, cacheAccepted ? 'stale-while-refreshing' : 'miss', providerKey]
      );
      if (inserted.rowCount) {
        await client.query('COMMIT');
        return { job: inserted.rows[0], reused: false, cached: false };
      }
      const concurrent = await client.query(
        `SELECT * FROM discovery_jobs
         WHERE country_code = $1 AND status IN ('queued', 'running', 'waiting_provider')`,
        [countryCode]
      );
      if (!concurrent.rowCount) throw new Error(`Could not create discovery job for ${countryCode}`);
      await client.query('COMMIT');
      return { job: concurrent.rows[0], reused: true, cached: false };
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    } finally {
      client.release();
    }
  }

  async getJob(jobId) {
    const result = await this.pool.query(
      `SELECT j.*, c.published_job_id,
              (SELECT COUNT(*) FROM discovery_partitions p WHERE p.discovery_job_id = j.id
                AND p.status = 'complete')::bigint AS completed_partitions,
              (SELECT COUNT(*) FROM discovery_partitions p WHERE p.discovery_job_id = j.id
                AND p.status IN ('pending', 'running'))::bigint AS pending_partitions,
              (SELECT COUNT(*) FROM discovery_partitions p WHERE p.discovery_job_id = j.id
                AND p.status = 'failed')::bigint AS failed_partitions,
              (SELECT COUNT(*) FROM discovery_partitions p WHERE p.discovery_job_id = j.id
                AND p.status = 'unresolved')::bigint AS unresolved_partitions,
              (SELECT COUNT(DISTINCT a.geoname_id) FROM discovery_anomalies a
                WHERE a.discovery_job_id = j.id AND a.anomaly_type = 'foreign_country')
                ::bigint AS foreign_records_count,
              (SELECT COUNT(*) FROM discovery_anomalies a WHERE a.discovery_job_id = j.id
                AND a.anomaly_type = 'invalid_record')::bigint AS invalid_records_count,
              (SELECT COUNT(*) FROM discovery_anomalies a
                WHERE a.discovery_job_id = j.id)::bigint AS anomaly_count
       FROM discovery_jobs j
       LEFT JOIN countries c USING (country_code)
       WHERE j.id = $1`,
      [jobId]
    );
    return result.rows[0] || null;
  }

  async listResumableJobs(providerKey, now = new Date()) {
    const result = await this.pool.query(
      `SELECT * FROM discovery_jobs WHERE
         (status IN ('queued', 'running') OR (status = 'waiting_provider' AND retry_at <= $2))
         AND (provider_key = $1 OR provider_key IS NULL)
         AND NOT EXISTS (SELECT 1 FROM geonames_provider_cooldowns
           WHERE provider_key = $1 AND retry_at > $2)
       ORDER BY created_at`, [providerKey, now]
    );
    return result.rows;
  }

  async claimJob(jobId, countryCode, providerKey, now = new Date()) {
    const client = await this.pool.connect();
    let lockAcquired = false;
    try {
      const lock = await client.query(
        'SELECT pg_try_advisory_lock(hashtextextended($1, 0)) AS acquired',
        [countryCode]
      );
      if (!lock.rows[0].acquired) {
        client.release();
        return null;
      }
      lockAcquired = true;
      const result = await client.query(
        `UPDATE discovery_jobs SET status = 'running', phase = 'starting', retry_at = NULL,
           provider_code = NULL,
           provider_key = COALESCE(provider_key, $2),
           started_at = COALESCE(started_at, $3), heartbeat_at = $3
         WHERE id = $1 AND (status IN ('queued', 'running') OR
           (status = 'waiting_provider' AND retry_at <= $3))
           AND (provider_key = $2 OR provider_key IS NULL)
           AND NOT EXISTS (SELECT 1 FROM geonames_provider_cooldowns
             WHERE provider_key = $2 AND retry_at > $3)`,
        [jobId, providerKey, now]
      );
      if (!result.rowCount) {
        await client.query('SELECT pg_advisory_unlock(hashtextextended($1, 0))', [countryCode]);
        client.release();
        return null;
      }
      let released = false;
      return {
        release: async () => {
          if (released) return;
          released = true;
          try {
            await client.query(
              'SELECT pg_advisory_unlock(hashtextextended($1, 0))',
              [countryCode]
            );
          } finally {
            client.release();
          }
        }
      };
    } catch (error) {
      try {
        if (lockAcquired) {
          await client.query('SELECT pg_advisory_unlock(hashtextextended($1, 0))', [countryCode]);
        }
      } finally {
        client.release();
      }
      throw error;
    }
  }

  async setPhase(jobId, phase) {
    await this.pool.query(
      'UPDATE discovery_jobs SET phase = $2, heartbeat_at = NOW() WHERE id = $1',
      [jobId, phase]
    );
  }

  async incrementApiRequest(jobId) {
    await this.pool.query(
      `UPDATE discovery_jobs SET api_request_count = api_request_count + 1,
       heartbeat_at = NOW() WHERE id = $1`,
      [jobId]
    );
  }

  async saveCountryInfo(countryCode, info) {
    await this.pool.query(
      `UPDATE countries SET country_name = $2, north = $3, south = $4, east = $5,
       west = $6, updated_at = NOW() WHERE country_code = $1`,
      [
        countryCode,
        info.countryName,
        numberOrNull(info.north),
        numberOrNull(info.south),
        numberOrNull(info.east),
        numberOrNull(info.west)
      ]
    );
  }

  async getCountryInfo(countryCode) {
    const result = await this.pool.query(
      'SELECT country_name AS "countryName", north, south, east, west FROM countries WHERE country_code = $1',
      [countryCode]
    );
    return result.rows[0]?.north == null ? null : result.rows[0];
  }

  async setProviderTotal(jobId, total) {
    await this.pool.query(
      'UPDATE discovery_jobs SET provider_reported_total = $2 WHERE id = $1',
      [jobId, total]
    );
  }

  async ensurePartition({ jobId, key, parentKey, type, query }) {
    const result = await this.pool.query(
      `INSERT INTO discovery_partitions
        (discovery_job_id, partition_key, parent_key, partition_type, query, status)
       VALUES ($1, $2, $3, $4, $5, 'pending')
       ON CONFLICT (discovery_job_id, partition_key) DO UPDATE
         SET query = EXCLUDED.query,
             parent_key = EXCLUDED.parent_key,
             partition_type = EXCLUDED.partition_type,
             updated_at = NOW()
       RETURNING *`,
      [jobId, key, parentKey, type, JSON.stringify(query)]
    );
    return result.rows[0];
  }

  async getPartition(jobId, key) {
    const result = await this.pool.query(
      `SELECT * FROM discovery_partitions
       WHERE discovery_job_id = $1 AND partition_key = $2`,
      [jobId, key]
    );
    return result.rows[0] || null;
  }

  async setPartitionCount(jobId, key, count) {
    await this.pool.query(
      `UPDATE discovery_partitions SET reported_count = $3, status = 'running',
       updated_at = NOW() WHERE discovery_job_id = $1 AND partition_key = $2`,
      [jobId, key, count]
    );
  }

  async setPartitionStatus(jobId, key, status, error = null) {
    await this.pool.query(
      `UPDATE discovery_partitions SET status = $3, error = $4, updated_at = NOW()
       WHERE discovery_job_id = $1 AND partition_key = $2`,
      [jobId, key, status, error]
    );
  }

  async getAdministrativePage(jobId, key) {
    const result = await this.pool.query(
      'SELECT * FROM administrative_region_pages WHERE discovery_job_id = $1 AND partition_key = $2',
      [jobId, key]
    );
    return result.rows[0] || null;
  }

  async getAdministrativeRegions(jobId, level, parentFilters) {
    const result = await this.pool.query(
      `SELECT geoname_id AS "geonameId", name, country_name AS "countryName",
              parent_codes AS "parentCodes"
       FROM administrative_regions
       WHERE discovery_job_id = $1 AND admin_level = $2 AND parent_codes @> $3::jsonb
       ORDER BY geoname_id`,
      [jobId, level, JSON.stringify(parentFilters)]
    );
    return result.rows.map((row) => ({
      geonameId: Number(row.geonameId), name: row.name,
      countryName: row.countryName, fcl: 'A', fcode: `ADM${level}`,
      ...row.parentCodes
    }));
  }

  async saveAdministrativeRegions(jobId, countryCode, regions, checkpoint = null) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      for (const region of regions) {
        const level = Number(region.fcode?.slice(3));
        if (!Number.isSafeInteger(Number(region.geonameId)) ||
            Number(region.geonameId) <= 0 ||
            !Number.isInteger(level) || level < 1 || level > 4 ||
            typeof region.name !== 'string' || !region.name.trim()) {
          throw new Error('GeoNames returned an invalid administrative region record');
        }
        await client.query(
          `INSERT INTO administrative_regions
            (country_code, discovery_job_id, geoname_id, admin_level, admin_code,
             parent_codes, name, country_name)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
           ON CONFLICT (discovery_job_id, geoname_id) DO NOTHING`,
          [
            countryCode,
            jobId,
            Number(region.geonameId),
            Number(region.fcode.slice(3)),
            region[`adminCode${region.fcode.slice(3)}`] || null,
            JSON.stringify(Object.fromEntries(
              [1, 2, 3, 4]
                .filter((level) => region[`adminCode${level}`])
                .map((level) => [`adminCode${level}`, region[`adminCode${level}`]])
            )),
            region.name,
            region.countryName || null
          ]
        );
      }
      if (checkpoint) {
        await client.query(
          `INSERT INTO administrative_region_pages
            (discovery_job_id, partition_key, reported_count, next_start_row, status)
           VALUES ($1, $2, $3, $4, $5)
           ON CONFLICT (discovery_job_id, partition_key) DO UPDATE SET
             reported_count = EXCLUDED.reported_count,
             next_start_row = GREATEST(administrative_region_pages.next_start_row, EXCLUDED.next_start_row),
             status = EXCLUDED.status, updated_at = NOW()`,
          [jobId, checkpoint.key, checkpoint.total, checkpoint.nextStartRow,
            checkpoint.complete ? 'complete' : 'running']
        );
      }
      await client.query('COMMIT');
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    } finally {
      client.release();
    }
  }

  async savePartitionPage({ jobId, countryCode, key, startRow, rawPlaces, records, counters }) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      let inserted = 0;
      for (const record of records) {
        const result = await client.query(
          `INSERT INTO populated_places
            (discovery_job_id, country_code, geoname_id, name, toponym_name, country_name,
             latitude, longitude, population, feature_class, feature_code, admin_code1,
             admin_code2, admin_code3, admin_code4, admin_name1, provider_record)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)
           ON CONFLICT (discovery_job_id, geoname_id) DO NOTHING`,
          [
            jobId,
            countryCode,
            record.geonameId,
            record.name,
            record.toponymName,
            record.countryName,
            record.latitude,
            record.longitude,
            record.population,
            record.featureClass,
            record.featureCode,
            record.adminCode1,
            record.adminCode2,
            record.adminCode3,
            record.adminCode4,
            record.adminName1,
            JSON.stringify(record.providerRecord)
          ]
        );
        inserted += result.rowCount;
      }

      const nextRow = startRow + rawPlaces.length;
      await client.query(
        `UPDATE discovery_partitions
         SET status = 'running', next_start_row = $3,
             raw_records = raw_records + $4,
             valid_records = valid_records + $5,
             foreign_records = foreign_records + $6,
             invalid_records = invalid_records + $7,
             duplicate_records = duplicate_records + $8,
             updated_at = NOW()
         WHERE discovery_job_id = $1 AND partition_key = $2`,
        [
          jobId,
          key,
          nextRow,
          rawPlaces.length,
          counters.valid,
          counters.foreign,
          counters.invalid,
          counters.duplicate + records.length - inserted
        ]
      );
      if (counters.anomalies.length) {
        for (const anomaly of counters.anomalies) {
          await client.query(
            `INSERT INTO discovery_anomalies
              (discovery_job_id, partition_key, anomaly_type, geoname_id, details)
             VALUES ($1, $2, $3, $4, $5)`,
            [
              jobId,
              key,
              anomaly.type,
              anomaly.geonameId || null,
              JSON.stringify(anomaly.details || {})
            ]
          );
        }
      }

      const totals = await client.query(
        `SELECT
           (SELECT COUNT(*) FROM populated_places WHERE discovery_job_id = $1)::bigint AS unique_valid,
           (SELECT COALESCE(SUM(raw_records), 0) FROM discovery_partitions
             WHERE discovery_job_id = $1)::bigint AS raw,
           (SELECT COUNT(DISTINCT geoname_id) FROM discovery_anomalies
             WHERE discovery_job_id = $1 AND anomaly_type = 'foreign_country')::bigint AS foreign_count,
           (SELECT COUNT(*) FROM discovery_anomalies
             WHERE discovery_job_id = $1 AND anomaly_type = 'invalid_record')::bigint AS invalid_count,
           (SELECT COALESCE(SUM(duplicate_records), 0) FROM discovery_partitions
             WHERE discovery_job_id = $1)::bigint AS duplicate_count`,
        [jobId]
      );
      const total = totals.rows[0];
      await client.query(
        `UPDATE discovery_jobs SET retrieved_raw_records = $2, valid_locations = $3,
         foreign_records = $4, invalid_records = $5, duplicate_records = $6,
         heartbeat_at = NOW() WHERE id = $1`,
        [jobId, total.raw, total.unique_valid, total.foreign_count, total.invalid_count, total.duplicate_count]
      );
      await client.query('COMMIT');
      return { nextRow, inserted };
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    } finally {
      client.release();
    }
  }

  async recordAnomaly(jobId, type, details, partitionKey = null) {
    await this.pool.query(
      `INSERT INTO discovery_anomalies
       (discovery_job_id, partition_key, anomaly_type, details)
       VALUES ($1, $2, $3, $4)`,
      [jobId, partitionKey, type, JSON.stringify(details)]
    );
  }

  async partitionSummary(jobId) {
    const result = await this.pool.query(
      `SELECT
         COUNT(*) FILTER (WHERE status = 'complete')::bigint AS completed,
         COUNT(*) FILTER (WHERE status IN ('pending', 'running'))::bigint AS pending,
         COUNT(*) FILTER (WHERE status = 'failed')::bigint AS failed,
         COUNT(*) FILTER (WHERE status = 'unresolved')::bigint AS unresolved,
         COUNT(*) FILTER (WHERE status = 'expanded')::bigint AS expanded,
         COUNT(*) FILTER (
           WHERE partition_type = 'administrative' AND status = 'complete'
         )::bigint AS administrative_completed,
         COUNT(*) FILTER (
           WHERE partition_type = 'spatial' AND status = 'complete'
         )::bigint AS spatial_completed,
         COUNT(*) FILTER (
           WHERE partition_type = 'spatial' AND status = 'expanded'
         )::bigint AS spatial_expanded,
         COALESCE(SUM(reported_count), 0)::bigint AS partition_reported_total,
         COALESCE(SUM(raw_records), 0)::bigint AS retrieved_raw_records,
         COALESCE(SUM(valid_records), 0)::bigint AS partition_valid_records,
         (SELECT COUNT(DISTINCT a.geoname_id) FROM discovery_anomalies a
           WHERE a.discovery_job_id = $1 AND a.anomaly_type = 'foreign_country')
           ::bigint AS foreign_records,
         (SELECT COUNT(*) FROM discovery_anomalies a
           WHERE a.discovery_job_id = $1 AND a.anomaly_type = 'invalid_record')
           ::bigint AS invalid_records,
         COALESCE(SUM(duplicate_records), 0)::bigint AS duplicate_records
       FROM discovery_partitions WHERE discovery_job_id = $1`,
      [jobId]
    );
    return result.rows[0];
  }

  async resolveAdministrativeFallbacks(jobId) {
    await this.pool.query(
      `UPDATE discovery_partitions SET status = 'expanded',
       error = 'Recovered by country-wide spatial reconciliation', updated_at = NOW()
       WHERE discovery_job_id = $1 AND partition_type = 'administrative'
         AND status = 'unresolved'`,
      [jobId]
    );
  }

  async finishJob({ jobId, countryCode, status, reconciliation }) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      await client.query(
        `UPDATE discovery_jobs SET status = $2,
         cache_status = CASE
           WHEN $2 IN ('complete', 'complete_with_anomalies') THEN 'published'
           ELSE cache_status
         END,
         phase = 'finished',
         reconciliation = $3, finished_at = NOW(), heartbeat_at = NOW()
         WHERE id = $1`,
        [jobId, status, JSON.stringify(reconciliation)]
      );
      if (['complete', 'complete_with_anomalies'].includes(status)) {
        await client.query(
          `UPDATE countries SET published_job_id = $2, updated_at = NOW()
           WHERE country_code = $1`,
          [countryCode, jobId]
        );
      }
      await client.query('COMMIT');
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    } finally {
      client.release();
    }
  }

  async failJob(jobId, error) {
    await this.pool.query(
      `UPDATE discovery_jobs SET status =
         CASE WHEN valid_locations > 0 THEN 'partial' ELSE 'failed' END,
         phase = 'failed', error = $2, finished_at = NOW(), heartbeat_at = NOW()
       WHERE id = $1`,
      [jobId, error.message || String(error)]
    );
  }

  async markInterruptedJobs() {
    const candidates = await this.pool.query(
      `SELECT id, country_code FROM discovery_jobs WHERE status = 'running'`
    );
    let recovered = 0;
    for (const job of candidates.rows) {
      const client = await this.pool.connect();
      let acquired = false;
      try {
        const lock = await client.query(
          'SELECT pg_try_advisory_lock(hashtextextended($1, 0)) AS acquired',
          [job.country_code]
        );
        acquired = lock.rows[0].acquired;
        if (!acquired) continue;
        const changed = await client.query(
          `UPDATE discovery_jobs SET status = 'queued', phase = 'resuming',
           heartbeat_at = NOW() WHERE id = $1 AND status = 'running'`,
          [job.id]
        );
        if (changed.rowCount) {
          await client.query(
            `UPDATE discovery_partitions SET status = 'pending', updated_at = NOW()
             WHERE status = 'running' AND discovery_job_id = $1`,
            [job.id]
          );
          recovered += 1;
        }
      } finally {
        if (acquired) {
          await client.query(
            'SELECT pg_advisory_unlock(hashtextextended($1, 0))',
            [job.country_code]
          );
        }
        client.release();
      }
    }
    return recovered;
  }

  async getPublishedCountry(countryCode) {
    const result = await this.pool.query(
      `SELECT c.country_code, c.country_name, c.published_job_id, j.status,
              j.valid_locations, j.provider_reported_total, j.reconciliation
       FROM countries c JOIN discovery_jobs j ON j.id = c.published_job_id
       WHERE c.country_code = $1`,
      [countryCode]
    );
    return result.rows[0] || null;
  }

  async getPlaces(jobId, countryCode, limit, offset) {
    const result = await this.pool.query(
      `SELECT geoname_id, country_code, name, toponym_name, country_name, latitude,
              longitude, population, feature_class, feature_code, admin_code1,
              admin_code2, admin_code3, admin_code4, admin_name1
       FROM populated_places
       WHERE discovery_job_id = $1 AND country_code = $2
       ORDER BY geoname_id
       LIMIT $3 OFFSET $4`,
      [jobId, countryCode, limit, offset]
    );
    return result.rows.map((row) => ({
      geonameId: Number(row.geoname_id),
      name: row.name,
      toponymName: row.toponym_name,
      countryCode: row.country_code.trim(),
      countryName: row.country_name,
      latitude: row.latitude,
      longitude: row.longitude,
      population: row.population === null ? null : Number(row.population),
      featureClass: row.feature_class,
      featureCode: row.feature_code,
      adminCode1: row.admin_code1,
      adminCode2: row.admin_code2,
      adminCode3: row.admin_code3,
      adminCode4: row.admin_code4,
      adminName1: row.admin_name1
    }));
  }

  async getAnomalies(jobId, limit = 1000, offset = 0) {
    const result = await this.pool.query(
      `SELECT partition_key, anomaly_type, geoname_id, details, created_at
       FROM discovery_anomalies WHERE discovery_job_id = $1
       ORDER BY id LIMIT $2 OFFSET $3`,
      [jobId, limit, offset]
    );
    return result.rows;
  }
}

function numberOrNull(value) {
  if (value === undefined || value === null || value === '') return null;
  const number = Number(value);
  return Number.isFinite(number) ? number : null;
}

async function runMigrations(pool) {
  const directory = path.join(__dirname, '..', 'db', 'migrations');
  const files = (await fs.readdir(directory))
    .filter((file) => file.endsWith('.sql'))
    .sort();
  const client = await pool.connect();
  try {
    await client.query(
      `CREATE TABLE IF NOT EXISTS schema_migrations (
         version TEXT PRIMARY KEY,
         applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
       )`
    );
    for (const file of files) {
      const version = file.replace(/\.sql$/, '');
      const applied = await client.query(
        'SELECT 1 FROM schema_migrations WHERE version = $1',
        [version]
      );
      if (applied.rowCount) continue;
      const sql = await fs.readFile(path.join(directory, file), 'utf8');
      await client.query('BEGIN');
      try {
        await client.query(sql);
        await client.query('INSERT INTO schema_migrations (version) VALUES ($1)', [version]);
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

module.exports = { Repository, runMigrations };
