'use strict';

const { randomUUID } = require('node:crypto');
const { normalizeCountry } = require('./country');
const { createDiscoveryEngine } = require('./discovery-engine');
const { createCityDiscovery } = require('./city-discovery');

function createDiscoveryService({ repository, geonames, config, logger,
  clock = { now: () => new Date() } }) {
  const engine = createDiscoveryEngine({ repository, geonames, config, logger });
  const cityDiscovery = createCityDiscovery({ repository, geonames, config });
  const running = new Map();
  const scheduled = new Set();
  let stopping = false;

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
      claim = await repository.claimJob(
        job.id, job.country_code, config.geonamesUsername, clock.now());
      if (!claim) return;
      await engine.run(job);
    } catch (error) {
      try {
        if (error.code === 'PROVIDER_QUOTA_EXCEEDED') {
          const cooldown = await repository.getProviderCooldown(
            config.geonamesUsername, clock.now());
          const retryAt = error.retryAt || cooldown?.retry_at ||
            await repository.setProviderCooldown(
              config.geonamesUsername, error.providerCode, error.message, clock.now());
          await repository.waitForProvider(job.id, retryAt, error);
        } else {
          await repository.failJob(job.id, error);
        }
      } catch (persistenceError) {
        logger.error({ jobId: job.id, err: persistenceError },
          'Could not persist discovery failure state');
      }
      (logger[error.code === 'PROVIDER_QUOTA_EXCEEDED' ? 'warn' : 'error'] || logger.error)?.({
        jobId: job.id,
        countryCode: job.country_code,
        code: error.code || 'DISCOVERY_ERROR',
        providerCode: error.providerCode || undefined,
        retryAt: error.retryAt || undefined,
        err: error
      }, error.code === 'PROVIDER_QUOTA_EXCEEDED'
        ? 'Geographic discovery waiting for GeoNames quota recovery'
        : 'Geographic discovery failed');
    } finally {
      if (claim) await claim.release();
    }
  }

  async function discover({ country, refresh = false }) {
    const countryCode = normalizeCountry(country);
    const result = await repository.createOrGetJob({
      id: randomUUID(),
      countryCode,
      countryName: country.trim(),
      refresh,
      providerKey: config.geonamesUsername
    });
    if (!result.cached && ['queued', 'running'].includes(result.job.status)) {
      const cooldown = await repository.getProviderCooldown(config.geonamesUsername, clock.now());
      if (cooldown) {
        await repository.waitForProvider(result.job.id, cooldown.retry_at,
          new Error('GeoNames quota cooldown is active'));
        result.job.status = 'waiting_provider';
        result.job.retry_at = cooldown.retry_at;
      }
    }
    if (!result.cached && (['queued', 'running'].includes(result.job.status) ||
        (result.job.status === 'waiting_provider' && result.job.retry_at &&
         new Date(result.job.retry_at).getTime() <= clock.now().getTime()))) {
      schedule(result.job);
    }
    return {
      jobId: result.job.id,
      countryCode,
      status: result.job.status,
      cached: result.cached,
      cacheStatus: result.cached ? 'hit' : result.job.cache_status,
      refresh: Boolean(result.job.refresh),
      reused: result.reused,
      retryAt: result.job.retry_at || null
    };
  }

  async function resumePendingJobs() {
    const jobs = await repository.listResumableJobs(config.geonamesUsername, clock.now());
    for (const job of jobs) schedule(job);
    return jobs.length;
  }

  async function getStatus(jobId) {
    const job = await repository.getJob(jobId);
    if (!job) return null;
    if (job.status === 'waiting_provider' && job.retry_at &&
        new Date(job.retry_at).getTime() <= clock.now().getTime()) {
      schedule(job);
    }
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
      retryAt: job.retry_at,
      providerCode: job.provider_code,
      publishedJobId: job.published_job_id,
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
      finishedAt: job.finished_at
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
    await Promise.all([...running.values()]);
  }

  return {
    discover,
    discoverCity: cityDiscovery.discover,
    getStatus,
    getPlaces,
    getPublishedPlaces,
    getAnomalies: (jobId, limit, offset) => repository.getAnomalies(jobId, limit, offset),
    resumePendingJobs,
    shutdown
  };
}

module.exports = { createDiscoveryService };
