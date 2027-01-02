'use strict';

const { randomUUID } = require('node:crypto');
const { normalizeCountry } = require('./country');
const { createDiscoveryEngine } = require('./discovery-engine');
const { createCityDiscovery } = require('./city-discovery');
const { accountKeyFor } = require('./geonames-quota');

function createDiscoveryService({ repository, geonames, config, logger }) {
  const engine = createDiscoveryEngine({ repository, geonames, config, logger });
  const cityDiscovery = createCityDiscovery({ repository, geonames, config });
  const running = new Map();
  const runningCities = new Map();
  const scheduled = new Set();
  const scheduledCities = new Set();
  let stopping = false;
  let quotaWakeTimer = null;
  let quotaWakeGeneration = 0;

  function schedule(job) {
    if (stopping || scheduled.has(job.id) || running.has(job.id)) return;
    scheduled.add(job.id);
    setImmediate(() => {
      scheduled.delete(job.id);
      if (!stopping) {
        const promise = processJob(job).finally(() => running.delete(job.id));
        running.set(job.id, promise);
      }
    });
  }

  async function processJob(job) {
    let claim;
    try {
      claim = await repository.claimJob(job.id, job.country_code);
      if (!claim) return;
      await engine.run(job);
    } catch (error) {
      if (isQuotaWait(error)) {
        try {
          await repository.waitJobForQuota(
            job.id,
            quotaWaitFor(error, config.geonamesUsername)
          );
          logger.info({
            jobId: job.id,
            countryCode: job.country_code,
            reason: error.code,
            period: error.quotaPeriod || error.limitingWindow,
            providerCode: error.providerCode || undefined,
            retryAt: error.retryAt
          }, 'Geographic discovery paused for GeoNames quota');
        } catch (persistenceError) {
          logger.error({ jobId: job.id, err: persistenceError },
            'Could not persist GeoNames quota wait');
        }
        return;
      }
      try {
        await repository.failJob(job.id, error);
      } catch (persistenceError) {
        logger.error({ jobId: job.id, err: persistenceError },
          'Could not persist discovery failure state');
      }
      logger.error({
        jobId: job.id,
        countryCode: job.country_code,
        code: error.code || 'DISCOVERY_ERROR',
        providerCode: error.providerCode || undefined,
        err: error
      }, 'Geographic discovery failed');
    } finally {
      if (claim) await claim.release();
      void armQuotaWakeup();
    }
  }

  function scheduleCity(job) {
    if (stopping || scheduledCities.has(job.id) || runningCities.has(job.id)) return;
    scheduledCities.add(job.id);
    setImmediate(() => {
      scheduledCities.delete(job.id);
      if (stopping) return;
      const promise = cityDiscovery.resumeJob(job.id)
        .catch((error) => {
          logger.error({
            cityJobId: job.id,
            code: error.code || 'CITY_DISCOVERY_ERROR',
            providerCode: error.providerCode || undefined,
            err: error
          }, 'City discovery failed');
        })
        .finally(() => {
          runningCities.delete(job.id);
          void armQuotaWakeup();
        });
      runningCities.set(job.id, promise);
    });
  }

  async function armQuotaWakeup() {
    if (stopping) return;
    const generation = ++quotaWakeGeneration;
    try {
      const delay = await repository.getNextQuotaWaitDelayMs();
      if (stopping || generation !== quotaWakeGeneration) return;
      if (quotaWakeTimer) clearTimeout(quotaWakeTimer);
      quotaWakeTimer = null;
      if (delay === null) return;
      const timeout = delay <= 0 ? 5000 : Math.min(delay, 2_147_483_647);
      quotaWakeTimer = setTimeout(() => {
        quotaWakeTimer = null;
        void resumePendingJobs();
      }, timeout);
      quotaWakeTimer.unref?.();
    } catch (error) {
      logger.error({ err: error }, 'Could not schedule GeoNames quota recovery');
    }
  }

  async function discover({ country, refresh = false }) {
    const countryCode = normalizeCountry(country);
    const result = await repository.createOrGetJob({
      id: randomUUID(),
      countryCode,
      countryName: country.trim(),
      refresh
    });
    if (!result.cached && ['queued', 'running'].includes(result.job.status)) {
      schedule(result.job);
    }
    if (!result.cached) void armQuotaWakeup();
    return {
      jobId: result.job.id,
      countryCode,
      status: result.job.status,
      cached: result.cached,
      cacheStatus: result.cached ? 'hit' : result.job.cache_status,
      refresh: Boolean(result.job.refresh),
      reused: result.reused,
      ...(result.job.status === 'waiting_quota' ? {
        quotaWait: {
          reason: result.job.quota_reason,
          period: result.job.quota_period,
          providerCode: result.job.quota_provider_code,
          retryAt: result.job.quota_retry_at
        }
      } : {})
    };
  }

  async function resumePendingJobs() {
    const jobs = await repository.listResumableJobs();
    const cityJobs = await cityDiscovery.listResumableJobs();
    for (const job of jobs) schedule(job);
    for (const job of cityJobs) scheduleCity(job);
    void armQuotaWakeup();
    return jobs.length + cityJobs.length;
  }

  async function getStatus(jobId) {
    const job = await repository.getJob(jobId);
    if (!job) return null;
    const partitions = await repository.partitionSummary(jobId);
    const elapsedEnd = job.finished_at || new Date();
    const elapsedMs = Math.max(0,
      new Date(elapsedEnd).getTime() - new Date(job.started_at || job.created_at).getTime());
    const reconciliation = job.reconciliation && Object.keys(job.reconciliation).length
      ? job.reconciliation
      : {
        providerReportedTotal: job.provider_reported_total === null
          ? null
          : Number(job.provider_reported_total),
        retrievedRawRecords: Number(job.retrieved_raw_records),
        uniqueValidRecords: Number(job.valid_locations),
        uniqueForeignCountryRecords: Number(job.foreign_records),
        invalidRecords: Number(job.invalid_records),
        duplicateRecords: Number(job.duplicate_records),
        completedPartitions: Number(partitions.completed),
        pendingPartitions: Number(partitions.pending),
        failedPartitions: Number(partitions.failed),
        unresolvedPartitions: 0,
        unexplainedCountDifference: null,
        coveragePercent: null,
        countsAloneEstablishCompleteness: false
      };
    return {
      jobId: job.id,
      countryCode: job.country_code.trim(),
      status: job.status,
      phase: job.phase,
      cacheStatus: job.cache_status,
      refresh: job.refresh,
      providerReportedTotal: job.provider_reported_total === null
        ? null
        : Number(job.provider_reported_total),
      retrievedRawRecords: Number(job.retrieved_raw_records),
      retrievedValidLocations: Number(job.valid_locations),
      duplicateCount: Number(job.duplicate_records),
      foreignRecordCount: Number(job.foreign_records),
      invalidRecordCount: Number(job.invalid_records),
      anomalyCount: Number(job.anomaly_count),
      completedPartitions: Number(partitions.completed),
      pendingPartitions: Number(partitions.pending),
      failedPartitions: Number(partitions.failed),
      expandedPartitions: Number(partitions.expanded),
      administrativePartitionsCompleted: Number(partitions.administrative_completed),
      spatialPartitionsCompleted: Number(partitions.spatial_completed),
      spatialPartitionsExpanded: Number(partitions.spatial_expanded),
      unresolvedPartitions: Number(partitions.unresolved),
      apiRequestCount: Number(job.api_request_count),
      elapsedMs,
      reconciliation,
      error: job.error,
      startedAt: job.started_at,
      finishedAt: job.finished_at,
      ...(job.status === 'waiting_quota' ? {
        quotaWait: {
          reason: job.quota_reason,
          period: job.quota_period,
          providerCode: job.quota_provider_code,
          retryAt: job.quota_retry_at
        }
      } : {})
    };
  }

  async function getPlaces(jobId, limit, offset) {
    const job = await repository.getJob(jobId);
    if (!job) return null;
    const places = await repository.getPlaces(jobId, job.country_code, limit, offset);
    const total = Number(job.valid_locations);
    return {
      jobId,
      countryCode: job.country_code.trim(),
      status: job.status,
      limit,
      offset,
      total,
      nextOffset: offset + places.length < total ? offset + places.length : null,
      places
    };
  }

  async function getPublishedPlaces(countryCode, limit, offset) {
    const published = await repository.getPublishedCountry(countryCode);
    if (!published) return null;
    const places = await repository.getPlaces(
      published.published_job_id,
      countryCode,
      limit,
      offset
    );
    const total = Number(published.valid_locations);
    return {
      countryCode: published.country_code.trim(),
      countryName: published.country_name,
      jobId: published.published_job_id,
      status: published.status,
      limit,
      offset,
      total,
      nextOffset: offset + places.length < total ? offset + places.length : null,
      places,
      reconciliation: published.reconciliation
    };
  }

  async function shutdown() {
    stopping = true;
    quotaWakeGeneration += 1;
    if (quotaWakeTimer) clearTimeout(quotaWakeTimer);
    await Promise.all([...running.values(), ...runningCities.values()]);
  }

  async function discoverCity(input) {
    const result = await cityDiscovery.discover(input);
    void armQuotaWakeup();
    return result;
  }

  return {
    discover,
    discoverCity,
    getCityStatus: cityDiscovery.getStatus,
    getStatus,
    getPlaces,
    getPublishedPlaces,
    getQuotaStatus: () => geonames.getQuotaStatus(),
    getAnomalies: (jobId, limit, offset) => repository.getAnomalies(jobId, limit, offset),
    resumePendingJobs,
    shutdown
  };
}

function isQuotaWait(error) {
  return error?.code === 'PROVIDER_QUOTA_WAIT' ||
    error?.code === 'PROVIDER_QUOTA_EXCEEDED';
}

function quotaWaitFor(error, username) {
  return {
    accountKey: accountKeyFor(username),
    reason: error.reason || error.code,
    period: error.quotaPeriod || error.limitingWindow || 'hourly',
    providerCode: error.providerCode || null,
    retryAt: error.retryAt
  };
}

module.exports = { createDiscoveryService };
