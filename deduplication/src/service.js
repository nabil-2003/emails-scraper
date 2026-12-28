'use strict';

const { randomUUID } = require('node:crypto');
const { normalizeObservation, normalizeCity, normalizeCountryCode } = require('./normalize');
const { DEFAULT_THRESHOLDS } = require('./matching');

function emptyMetrics() {
  return {
    processed: 0,
    skipped: 0,
    errors: 0,
    batches: 0,
    outcomes: {
      created: 0,
      exact_place_id_match: 0,
      cross_identifier_merge: 0,
      ambiguous_match: 0,
      observation_enriched: 0
    },
    merges: 0,
    ambiguousCandidates: 0,
    distinctDecisions: 0,
    websiteLinksCreated: 0,
    anomaliesByCode: {}
  };
}

function mergeMetrics(current, delta) {
  const base = { ...emptyMetrics(), ...(current || {}) };
  base.outcomes = { ...emptyMetrics().outcomes, ...(base.outcomes || {}) };
  base.anomaliesByCode = { ...(base.anomaliesByCode || {}) };
  for (const [key, value] of Object.entries(delta)) {
    if (key === 'outcomes') {
      for (const [outcome, count] of Object.entries(value)) {
        base.outcomes[outcome] = (base.outcomes[outcome] || 0) + count;
      }
    } else if (key === 'anomaliesByCode') {
      for (const [code, count] of Object.entries(value)) {
        base.anomaliesByCode[code] = (base.anomaliesByCode[code] || 0) + count;
      }
    } else if (typeof value === 'number') {
      base[key] = (base[key] || 0) + value;
    }
  }
  return base;
}

function boundaryFromRow(sourceRow) {
  const boundary = sourceRow.boundary;
  if (!boundary || typeof boundary !== 'object') return null;
  const north = Number(boundary.north);
  const south = Number(boundary.south);
  const east = Number(boundary.east);
  const west = Number(boundary.west);
  if (![north, south, east, west].every(Number.isFinite)) return null;
  return { north, south, east, west };
}

function sourceKeywordsForRow(sourceRow) {
  const list = [];
  const add = (value) => {
    if (typeof value === 'string' && value.trim() && !list.includes(value.trim())) list.push(value.trim());
  };
  add(sourceRow.source_keyword);
  if (Array.isArray(sourceRow.plan_keywords)) {
    for (const keyword of sourceRow.plan_keywords) add(keyword);
  }
  return list;
}

function normalizeSourceRow(sourceRow) {
  return normalizeObservation({
    countryCode: sourceRow.plan_country_code || sourceRow.job_country_code || sourceRow.coverage_country || null,
    city: sourceRow.coverage_city || sourceRow.plan_city_input || sourceRow.job_city_name || null,
    placeId: sourceRow.place_id,
    listingId: sourceRow.listing_id,
    companyName: sourceRow.company_name,
    phoneNumber: sourceRow.phone_number,
    website: sourceRow.website,
    address: sourceRow.address,
    latitude: sourceRow.latitude,
    longitude: sourceRow.longitude,
    businessCategory: sourceRow.business_category,
    searchQuery: sourceRow.source_query,
    sourceKeyword: sourceRow.source_keyword,
    sourceKeywords: sourceKeywordsForRow(sourceRow),
    extractedAt: sourceRow.extracted_at,
    rawDetails: sourceRow.raw_details,
    rawPayload: {
      sourceSystem: 'm04',
      sourceBusinessId: sourceRow.business_id,
      executionId: sourceRow.execution_id,
      searchJobId: sourceRow.search_job_id || null,
      planId: sourceRow.plan_id || null,
      coverageId: sourceRow.coverage_id || null,
      listingId: sourceRow.listing_id || null,
      placeId: sourceRow.place_id || null,
      companyName: sourceRow.company_name || null,
      googleMapsUrl: sourceRow.google_maps_url || null,
      website: sourceRow.website || null,
      phoneNumber: sourceRow.phone_number || null,
      address: sourceRow.address || null,
      businessCategory: sourceRow.business_category || null,
      latitude: sourceRow.latitude,
      longitude: sourceRow.longitude,
      sourceQuery: sourceRow.source_query || null,
      extractedAt: sourceRow.extracted_at || null
    },
    cityBoundary: boundaryFromRow(sourceRow)
  });
}

function createDeduplicationService({ repository, config = {}, logger = console }) {
  const thresholds = { ...DEFAULT_THRESHOLDS, ...(config.thresholds || {}) };
  const defaultBatchSize = config.defaultBatchSize || 500;
  const activeJobs = new Map();

  async function processJob(jobId) {
    let job = await repository.getJob(jobId);
    if (!job) return;
    if (!['queued', 'running'].includes(job.status)) return;
    const marked = await repository.markJobRunning(jobId);
    if (!marked) return;
    job = marked;
    const startedAt = job.started_at || new Date().toISOString();

    let metrics = mergeMetrics(job.metrics, {});
    let checkpoint = job.checkpoint || {};
    let stopped = false;
    try {
      while (!stopped) {
        const current = await repository.getJob(jobId);
        if (!current || !['queued', 'running'].includes(current.status)) break;
        const rows = await repository.claimSourceBatch(current);
        if (rows.length === 0) break;
        let processedInBatch = 0;
        for (const sourceRow of rows) {
          const statusCheck = await repository.getJob(jobId);
          if (!statusCheck || !['queued', 'running'].includes(statusCheck.status)) {
            stopped = true;
            break;
          }
          const delta = {
            processed: 1,
            outcomes: {},
            anomaliesByCode: {},
            merges: 0,
            ambiguousCandidates: 0,
            distinctDecisions: 0,
            websiteLinksCreated: 0,
            skipped: 0,
            errors: 0
          };
          try {
            const normalized = normalizeSourceRow(sourceRow);
            const result = await repository.ingestSourceRow(sourceRow, normalized, jobId, thresholds);
            if (result.skipped) {
              delta.skipped = 1;
            } else {
              delta.outcomes[result.outcome] = 1;
              if (result.outcome === 'cross_identifier_merge') delta.merges = 1;
              if (result.ambiguousCandidates) delta.ambiguousCandidates = result.ambiguousCandidates;
              if (result.distinctDecisions) delta.distinctDecisions = result.distinctDecisions;
              if (result.websiteLinkCreated) delta.websiteLinksCreated = 1;
              for (const anomaly of result.anomalies || []) {
                delta.anomaliesByCode[anomaly.code] = (delta.anomaliesByCode[anomaly.code] || 0) + 1;
              }
            }
          } catch (error) {
            delta.errors = 1;
            logger.error?.({ err: error, jobId, sourceBusinessId: sourceRow.business_id }, 'Deduplication row failed');
            await repository.recordJobAnomaly(jobId, 'INGESTION_ERROR', {
              sourceBusinessId: sourceRow.business_id,
              executionId: sourceRow.execution_id,
              message: error.message
            }).catch((recordError) => {
              logger.error?.({ err: recordError, jobId }, 'Could not record ingestion anomaly');
            });
          }
          processedInBatch += 1;
          metrics = mergeMetrics(metrics, delta);
          checkpoint = {
            // Use the full-precision PostgreSQL timestamp; JS Date would truncate microseconds
            // and could make the last processed row satisfy the "greater than" cursor again.
            createdAt: sourceRow.cursor_created_at || new Date(sourceRow.created_at).toISOString(),
            businessId: sourceRow.business_id
          };
        }
        metrics.batches = (metrics.batches || 0) + 1;
        await repository.updateJobProgress(jobId, checkpoint, metrics);
        if (stopped) break;
        if (rows.length < current.batch_size && processedInBatch === rows.length) {
          // Confirm completion with one more claim; loop naturally terminates on empty batch.
        }
      }
      const finalJob = await repository.getJob(jobId);
      if (finalJob && ['queued', 'running'].includes(finalJob.status)) {
        const registrySummary = await repository.getRegistrySummary();
        metrics = mergeMetrics(metrics, {});
        metrics.durationMs = Math.max(0, Date.now() - new Date(startedAt).getTime());
        metrics.registrySummary = registrySummary;
        const completed = await repository.markJobCompleted(jobId, checkpoint, metrics);
        if (!completed) {
          const latest = await repository.getJob(jobId);
          if (latest && latest.status === 'paused') {
            await repository.updateJobProgress(jobId, checkpoint, metrics);
          }
        }
      } else if (finalJob && finalJob.status === 'paused') {
        metrics.durationMs = Math.max(0, Date.now() - new Date(startedAt).getTime());
        await repository.updateJobProgress(jobId, checkpoint, metrics);
      }
    } catch (error) {
      logger.error?.({ err: error, jobId }, 'Deduplication job failed');
      await repository.updateJobStatus(jobId, 'failed', {
        error: { message: error.message, code: error.code || 'JOB_FAILED' },
        setFinished: true
      }).catch(() => {});
    }
  }

  function kick(jobId) {
    if (activeJobs.has(jobId)) return activeJobs.get(jobId);
    const promise = processJob(jobId)
      .catch((error) => logger.error?.({ err: error, jobId }, 'Unhandled deduplication job error'))
      .finally(() => {
        activeJobs.delete(jobId);
        // A resume can race with the tail of a paused job; re-check and restart if needed.
        setImmediate(async () => {
          try {
            const latest = await repository.getJob(jobId);
            if (latest && ['queued', 'running'].includes(latest.status) && !activeJobs.has(jobId)) {
              kick(jobId);
            }
          } catch (error) {
            logger.error?.({ err: error, jobId }, 'Could not re-check deduplication job state');
          }
        });
      });
    activeJobs.set(jobId, promise);
    return promise;
  }

  async function waitForIdle() {
    await Promise.allSettled([...activeJobs.values()]);
  }

  return {
    thresholds,
    async createJob(input = {}) {
      const jobId = randomUUID();
      const mode = input.mode || 'incremental';
      const batchSize = input.batchSize || defaultBatchSize;
      const filters = input.filters || {};
      const result = await repository.createJob({
        jobId,
        idempotencyKey: input.idempotencyKey || null,
        mode,
        filters,
        batchSize
      });
      const job = result.job;
      if (result.created || ['queued', 'running'].includes(job.status)) kick(job.job_id);
      return { job, created: result.created };
    },
    async getJob(jobId) {
      return repository.getJob(jobId);
    },
    async pauseJob(jobId) {
      const row = await repository.pauseJob(jobId);
      return row;
    },
    async resumeJob(jobId) {
      const row = await repository.resumeJob(jobId);
      if (row) kick(row.job_id);
      return row;
    },
    async revertDecision(decisionId, jobId = null) {
      return repository.revertDecision(decisionId, jobId);
    },
    async recover() {
      const jobIds = await repository.recoverJobs();
      for (const jobId of jobIds) kick(jobId);
      return { recovered: jobIds.length, jobIds };
    },
    kick,
    waitForIdle,
    normalizeCity,
    normalizeCountryCode
  };
}

module.exports = {
  createDeduplicationService,
  normalizeSourceRow,
  emptyMetrics,
  mergeMetrics
};
