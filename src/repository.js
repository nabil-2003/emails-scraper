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

  async createOrGetCityJob({ id, countryKey, cityKey, countryCode, cityQuery }) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const cached = await client.query(
        `SELECT country_code, city_query, status, candidate_count,
                provider_request_count, result, fetched_at
         FROM city_search_cache WHERE country_key = $1 AND city_key = $2`,
        [countryKey, cityKey]
      );
      if (cached.rowCount) {
        await client.query('COMMIT');
        return { cached: cached.rows[0] };
      }
      const active = await client.query(
        `SELECT * FROM city_discovery_jobs
         WHERE country_key = $1 AND city_key = $2
           AND status IN ('queued', 'running', 'waiting_quota')
         FOR UPDATE`,
        [countryKey, cityKey]
      );
      if (active.rowCount) {
        await client.query('COMMIT');
        return { job: active.rows[0], reused: true };
      }
      const inserted = await client.query(
        `INSERT INTO city_discovery_jobs
          (id, country_key, city_key, country_code, city_query, status)
         VALUES ($1, $2, $3, $4, $5, 'queued')
         ON CONFLICT (country_key, city_key)
           WHERE status IN ('queued', 'running', 'waiting_quota') DO NOTHING
         RETURNING *`,
        [id, countryKey, cityKey, countryCode, cityQuery]
      );
      if (inserted.rowCount) {
        await client.query('COMMIT');
        return { job: inserted.rows[0], reused: false };
      }
      const concurrent = await client.query(
        `SELECT * FROM city_discovery_jobs
         WHERE country_key = $1 AND city_key = $2
           AND status IN ('queued', 'running', 'waiting_quota')`,
        [countryKey, cityKey]
      );
      if (!concurrent.rowCount) throw new Error('Could not create city discovery job');
      await client.query('COMMIT');
      return { job: concurrent.rows[0], reused: true };
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    } finally {
      client.release();
    }
  }

  async claimCityJob(jobId, lockKey) {
    const claim = await this.claimCitySearch(lockKey);
    if (!claim) return null;
    try {
      const updated = await claim.client.query(
        `UPDATE city_discovery_jobs
         SET status = 'running', updated_at = clock_timestamp(),
             quota_account_key = NULL, quota_reason = NULL, quota_period = NULL,
             quota_provider_code = NULL, quota_retry_at = NULL,
             quota_wait_started_at = NULL
         WHERE id = $1
           AND (
             status IN ('queued', 'running')
             OR (status = 'waiting_quota' AND quota_retry_at <= clock_timestamp())
           )
         RETURNING *`,
        [jobId]
      );
      if (!updated.rowCount) {
        await claim.release();
        return null;
      }
      return { ...claim, job: updated.rows[0] };
    } catch (error) {
      await claim.release();
      throw error;
    }
  }

  async listResumableCityJobs() {
    const { rows } = await this.pool.query(
      `SELECT * FROM city_discovery_jobs
       WHERE status = 'queued'
          OR (status = 'waiting_quota' AND quota_retry_at <= clock_timestamp())
       ORDER BY created_at`
    );
    return rows;
  }

  async waitCityJobForQuota(jobId, wait) {
    const result = await this.pool.query(
      `UPDATE city_discovery_jobs
       SET status = 'waiting_quota',
           quota_account_key = $2, quota_reason = $3, quota_period = $4,
           quota_provider_code = $5, quota_retry_at = $6,
           quota_wait_started_at = clock_timestamp(),
           updated_at = clock_timestamp(), finished_at = NULL, error = NULL
       WHERE id = $1 AND status = 'running'`,
      [
        jobId,
        wait.accountKey,
        wait.reason,
        wait.period,
        wait.providerCode,
        wait.retryAt
      ]
    );
    if (!result.rowCount) throw new Error(`Cannot place inactive city job ${jobId} into quota wait`);
  }

  async failCityJob(jobId, error) {
    await this.pool.query(
      `UPDATE city_discovery_jobs SET status = 'failed', phase = 'failed',
       error = $2, finished_at = clock_timestamp(), updated_at = clock_timestamp()
       WHERE id = $1`,
      [jobId, error.message || String(error)]
    );
  }

  async getCityJob(jobId) {
    const { rows } = await this.pool.query(
      'SELECT * FROM city_discovery_jobs WHERE id = $1',
      [jobId]
    );
    return rows[0] || null;
  }

  async incrementCityApiRequest(jobId) {
    await this.pool.query(
      `UPDATE city_discovery_jobs
       SET provider_request_count = provider_request_count + 1,
           updated_at = clock_timestamp()
       WHERE id = $1`,
      [jobId]
    );
  }

  async getCityPages(jobId, phase) {
    const { rows } = await this.pool.query(
      `SELECT start_row, reported_total, records FROM city_discovery_pages
       WHERE city_job_id = $1 AND phase = $2 ORDER BY start_row`,
      [jobId, phase]
    );
    return rows;
  }

  async saveCityPage(jobId, phase, startRow, total, records, nextStartRow, complete) {
    const client = await this.pool.connect();
    const totalColumn = phase === 'candidates' ? 'candidate_total' : 'child_total';
    const cursorColumn = phase === 'candidates' ? 'candidate_next_start' : 'child_next_start';
    const completeColumn = phase === 'candidates' ? 'candidate_complete' : 'child_complete';
    try {
      await client.query('BEGIN');
      await client.query(
        `INSERT INTO city_discovery_pages
          (city_job_id, phase, start_row, reported_total, records)
         VALUES ($1, $2, $3, $4, $5)
         ON CONFLICT (city_job_id, phase, start_row) DO NOTHING`,
        [jobId, phase, startRow, total, JSON.stringify(records)]
      );
      await client.query(
        `UPDATE city_discovery_jobs SET ${totalColumn} = $2,
           ${cursorColumn} = $3, ${completeColumn} = $4,
           updated_at = clock_timestamp()
         WHERE id = $1`,
        [jobId, total, nextStartRow, complete]
      );
      await client.query('COMMIT');
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    } finally {
      client.release();
    }
  }

  async setCityPhase(jobId, phase, resolvedCity = null) {
    await this.pool.query(
      `UPDATE city_discovery_jobs SET phase = $2,
       resolved_city = COALESCE($3::jsonb, resolved_city),
       updated_at = clock_timestamp() WHERE id = $1`,
      [jobId, phase, resolvedCity ? JSON.stringify(resolvedCity) : null]
    );
  }

  async getNextQuotaWaitDelayMs() {
    const { rows } = await this.pool.query(
      `SELECT EXTRACT(EPOCH FROM (MIN(retry_at) - clock_timestamp())) * 1000 AS delay_ms
       FROM (
         SELECT quota_retry_at AS retry_at FROM discovery_jobs
         WHERE status = 'waiting_quota'
         UNION ALL
         SELECT quota_retry_at AS retry_at FROM city_discovery_jobs
         WHERE status = 'waiting_quota'
       ) AS quota_waits`
    );
    return rows[0].delay_ms === null ? null : Math.max(0, Number(rows[0].delay_ms));
  }

  async markInterruptedCityJobs() {
    const { rows } = await this.pool.query(
      `SELECT id, country_key, city_key FROM city_discovery_jobs WHERE status = 'running'`
    );
    let recovered = 0;
    for (const job of rows) {
      const lockKey = `${job.country_key}:${job.city_key}`;
      const client = await this.pool.connect();
      let acquired = false;
      try {
        const lock = await client.query(
          'SELECT pg_try_advisory_lock(hashtextextended($1, 0)) AS acquired',
          [`city:${lockKey}`]
        );
        acquired = lock.rows[0].acquired;
        if (!acquired) continue;
        const updated = await client.query(
          `UPDATE city_discovery_jobs SET status = 'queued',
           updated_at = clock_timestamp() WHERE id = $1 AND status = 'running'`,
          [job.id]
        );
        recovered += updated.rowCount;
      } finally {
        if (acquired) {
          await client.query(
            'SELECT pg_advisory_unlock(hashtextextended($1, 0))',
            [`city:${lockKey}`]
          );
        }
        client.release();
      }
    }
    return recovered;
  }

  async saveCitySearch({
    countryKey,
    cityKey,
    countryCode,
    cityQuery,
    result,
    cityRecord,
    neighborhoodRecords,
    providerRequestCount,
    cityJobId = null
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
      if (cityJobId) {
        await client.query(
          `UPDATE city_discovery_jobs
           SET status = 'complete', phase = 'complete', result = $2,
               finished_at = clock_timestamp(), updated_at = clock_timestamp()
           WHERE id = $1`,
          [cityJobId, JSON.stringify(result)]
        );
      }
      await client.query('COMMIT');
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    }
  }

  async createOrGetJob({ id, countryCode, countryName, refresh }) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      await client.query(
        `INSERT INTO countries (country_code, country_name)
         VALUES ($1, $2)
         ON CONFLICT (country_code) DO UPDATE SET updated_at = NOW()`,
        [countryCode, countryName]
      );
      const active = await client.query(
        `SELECT * FROM discovery_jobs
         WHERE country_code = $1 AND status IN ('queued', 'running', 'waiting_quota')
         FOR UPDATE`,
        [countryCode]
      );
      if (active.rowCount) {
        await client.query('COMMIT');
        return { job: active.rows[0], reused: true, cached: false };
      }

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

      const inserted = await client.query(
        `INSERT INTO discovery_jobs
          (id, country_code, status, phase, refresh, cache_status)
         VALUES ($1, $2, 'queued', 'queued', $3, $4)
         ON CONFLICT (country_code)
           WHERE status IN ('queued', 'running', 'waiting_quota') DO NOTHING
         RETURNING *`,
        [id, countryCode, refresh, cacheAccepted ? 'stale-while-refreshing' : 'miss']
      );
      if (inserted.rowCount) {
        await client.query('COMMIT');
        return { job: inserted.rows[0], reused: false, cached: false };
      }
      const concurrent = await client.query(
        `SELECT * FROM discovery_jobs
         WHERE country_code = $1 AND status IN ('queued', 'running', 'waiting_quota')`,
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

  async listResumableJobs() {
    const result = await this.pool.query(
      `SELECT * FROM discovery_jobs
       WHERE status IN ('queued', 'running')
          OR (status = 'waiting_quota' AND quota_retry_at <= clock_timestamp())
       ORDER BY created_at`
    );
    return result.rows;
  }

  async claimJob(jobId, countryCode) {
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
        `UPDATE discovery_jobs SET status = 'running',
           started_at = COALESCE(started_at, clock_timestamp()),
           heartbeat_at = clock_timestamp(),
           quota_account_key = NULL, quota_reason = NULL, quota_period = NULL,
           quota_provider_code = NULL, quota_retry_at = NULL,
           quota_wait_started_at = NULL
         WHERE id = $1
           AND (
             status IN ('queued', 'running')
             OR (status = 'waiting_quota' AND quota_retry_at <= clock_timestamp())
           )`,
        [jobId]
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

  async waitJobForQuota(jobId, wait) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const updated = await client.query(
        `UPDATE discovery_jobs
         SET status = 'waiting_quota',
             quota_account_key = $2,
             quota_reason = $3,
             quota_period = $4,
             quota_provider_code = $5,
             quota_retry_at = $6,
             quota_wait_started_at = clock_timestamp(),
             finished_at = NULL,
             error = NULL,
             heartbeat_at = clock_timestamp()
         WHERE id = $1 AND status = 'running'`,
        [
          jobId,
          wait.accountKey,
          wait.reason,
          wait.period,
          wait.providerCode,
          wait.retryAt
        ]
      );
      if (!updated.rowCount) throw new Error(`Cannot place inactive discovery job ${jobId} into quota wait`);
      await client.query(
        `UPDATE discovery_partitions
         SET status = 'pending', updated_at = clock_timestamp()
         WHERE discovery_job_id = $1 AND status = 'running'`,
        [jobId]
      );
      await client.query('COMMIT');
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    } finally {
      client.release();
    }
  }

  async incrementApiRequest(jobId) {
    await this.pool.query(
      `UPDATE discovery_jobs SET api_request_count = api_request_count + 1,
       heartbeat_at = NOW() WHERE id = $1`,
      [jobId]
    );
  }

  async saveCountryInfo(jobId, countryCode, info) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      await client.query(
        `UPDATE countries SET country_name = $2, north = $3, south = $4, east = $5,
         west = $6, updated_at = clock_timestamp() WHERE country_code = $1`,
        [
          countryCode,
          info.countryName,
          numberOrNull(info.north),
          numberOrNull(info.south),
          numberOrNull(info.east),
          numberOrNull(info.west)
        ]
      );
      await client.query(
        `UPDATE discovery_jobs SET phase = 'country_count', heartbeat_at = clock_timestamp()
         WHERE id = $1`,
        [jobId]
      );
      await client.query('COMMIT');
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    } finally {
      client.release();
    }
  }

  async setProviderTotal(jobId, total) {
    await this.pool.query(
      `UPDATE discovery_jobs SET provider_reported_total = $2,
       phase = 'administrative_discovery', heartbeat_at = clock_timestamp()
       WHERE id = $1`,
      [jobId, total]
    );
  }

  async getCountryInfo(countryCode) {
    const { rows } = await this.pool.query(
      `SELECT country_name AS "countryName", north, south, east, west
       FROM countries WHERE country_code = $1`,
      [countryCode]
    );
    return rows[0] || null;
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

  async getAdministrativeCursor(jobId, cursorKey) {
    const { rows } = await this.pool.query(
      `SELECT * FROM discovery_admin_cursors
       WHERE discovery_job_id = $1 AND cursor_key = $2`,
      [jobId, cursorKey]
    );
    return rows[0] || null;
  }

  async getAdministrativeRegions(jobId, cursorKey) {
    const { rows } = await this.pool.query(
      `SELECT country_code, geoname_id, admin_level, admin_code, parent_codes,
              name, country_name, page_start_row, page_item_index
       FROM administrative_regions
       WHERE discovery_job_id = $1 AND pagination_key = $2
       ORDER BY page_start_row, page_item_index`,
      [jobId, cursorKey]
    );
    return rows.map((row) => ({
      geonameId: Number(row.geoname_id),
      countryCode: row.country_code.trim(),
      countryName: row.country_name,
      name: row.name,
      fcl: 'A',
      fcode: `ADM${row.admin_level}`,
      ...(row.parent_codes || {}),
      [`adminCode${row.admin_level}`]: row.admin_code
    }));
  }

  async saveAdministrativePage({
    jobId,
    countryCode,
    cursorKey,
    query,
    startRow,
    total,
    regions,
    anomalies,
    nextStartRow,
    complete
  }) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      for (let index = 0; index < regions.length; index += 1) {
        const region = regions[index];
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
             parent_codes, name, country_name, pagination_key, page_start_row,
             page_item_index)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
           ON CONFLICT (discovery_job_id, geoname_id) DO NOTHING`,
          [
            countryCode,
            jobId,
            Number(region.geonameId),
            level,
            region[`adminCode${level}`] || null,
            JSON.stringify(Object.fromEntries(
              [1, 2, 3, 4]
                .filter((codeLevel) => region[`adminCode${codeLevel}`])
                .map((codeLevel) => [`adminCode${codeLevel}`, region[`adminCode${codeLevel}`]])
            )),
            region.name,
            region.countryName || null,
            cursorKey,
            startRow,
            index
          ]
        );
      }
      for (const anomaly of anomalies) {
        await client.query(
          `INSERT INTO discovery_anomalies
            (discovery_job_id, anomaly_type, details)
           VALUES ($1, $2, $3)`,
          [jobId, anomaly.type, JSON.stringify(anomaly.details)]
        );
      }
      await client.query(
        `INSERT INTO discovery_admin_cursors
          (discovery_job_id, cursor_key, query, reported_count, next_start_row,
           complete, updated_at)
         VALUES ($1, $2, $3, $4, $5, $6, clock_timestamp())
         ON CONFLICT (discovery_job_id, cursor_key) DO UPDATE SET
           reported_count = EXCLUDED.reported_count,
           next_start_row = EXCLUDED.next_start_row,
           complete = EXCLUDED.complete,
           updated_at = EXCLUDED.updated_at`,
        [jobId, cursorKey, JSON.stringify(query), total, nextStartRow, complete]
      );
      await client.query(
        'UPDATE discovery_jobs SET heartbeat_at = clock_timestamp() WHERE id = $1',
        [jobId]
      );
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
          `UPDATE discovery_jobs SET status = 'queued',
           heartbeat_at = clock_timestamp() WHERE id = $1 AND status = 'running'`,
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
