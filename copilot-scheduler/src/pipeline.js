'use strict';

const { DependencyError } = require('./errors');
const { ROUTING_KEYS, STAGES } = require('./constants');

const DONE_STAGE_STATUSES = new Set(['completed', 'completed_with_anomalies']);
const STAGE_ROUTING = Object.freeze({
  geographic: ROUTING_KEYS.geographic,
  search_plan: ROUTING_KEYS.searchPlan,
  coverage: ROUTING_KEYS.coverage,
  deduplication: ROUTING_KEYS.deduplication,
  extraction: ROUTING_KEYS.extraction
});
const PAGE_SIZE = 1000;

function isStageDone(stage) {
  return Boolean(stage && DONE_STAGE_STATUSES.has(stage.status));
}

function stageMap(stages) {
  const map = {};
  for (const stage of stages) map[stage.stage] = stage;
  return map;
}

function withoutGeographicQuotaWait(checkpoint = {}) {
  const remaining = { ...checkpoint };
  delete remaining.quotaWait;
  return remaining;
}

const OWNERSHIP_ERROR_CODES = new Set([
  'WORKER_OWNED_BY_OTHER_PLAN',
  'WORKER_BUSY',
  'WORKER_ALREADY_ACTIVE',
  'PLAN_MISMATCH',
  'SCHEDULER_LEASE_REQUIRED'
]);

const TRANSIENT_NETWORK_CODES = new Set([
  'DEPENDENCY_UNAVAILABLE',
  'ECONNRESET',
  'ECONNREFUSED',
  'ETIMEDOUT',
  'EAI_AGAIN',
  'ENOTFOUND',
  'EPIPE',
  'UND_ERR_SOCKET',
  'UND_ERR_CONNECT_TIMEOUT',
  '40001',
  '40P01',
  '55P03'
]);

const AMBIGUOUS_CODES = new Set([
  'DEPENDENCY_TIMEOUT',
  'UND_ERR_HEADERS_TIMEOUT',
  'UND_ERR_BODY_TIMEOUT'
]);

function serializeError(error) {
  if (!error) return { code: 'UNKNOWN_ERROR', message: 'Unknown error', category: 'transient' };
  const classified = classifyErrorRaw(error);
  return {
    code: error.dependsOnCode || error.code || error.name || 'DEPENDENCY_ERROR',
    category: classified.category,
    message: error.message || String(error),
    service: error.service || null,
    statusCode: error.httpStatusCode || error.statusCode || null,
    retryable: Boolean(classified.retryable)
  };
}

function classifyErrorRaw(error) {
  const code = error?.dependsOnCode || error?.code || error?.cause?.code || '';
  if ((typeof code === 'string' && /^(22|23|42)[0-9A-Z]{3}$/.test(code)) ||
      ['ERR_INVALID_ARG_TYPE', 'ERR_OUT_OF_RANGE', 'ERR_ASSERTION'].includes(code) ||
      error instanceof TypeError || error instanceof ReferenceError ||
      error instanceof SyntaxError || error instanceof RangeError) {
    return { category: 'permanent', retryable: false, code: code || error.name || 'PROGRAMMING_ERROR' };
  }
  if (OWNERSHIP_ERROR_CODES.has(code)) {
    return { category: 'ownership', retryable: true, code };
  }
  if (error instanceof DependencyError) {
    const status = Number(error.httpStatusCode || error.statusCode || 502);
    if (AMBIGUOUS_CODES.has(code) || status === 408 || status === 504) {
      return { category: 'ambiguous', retryable: Boolean(error.retryable !== false), code: code || `DEPENDENCY_HTTP_${status}` };
    }
    if (TRANSIENT_NETWORK_CODES.has(code) || status === 425 || status === 429 || status >= 500) {
      return { category: 'transient', retryable: Boolean(error.retryable !== false), code: code || `DEPENDENCY_HTTP_${status}` };
    }
    if (status === 409 && error.retryable) {
      return { category: 'transient', retryable: true, code: code || 'DEPENDENCY_HTTP_409' };
    }
    return { category: 'permanent', retryable: false, code: code || `DEPENDENCY_HTTP_${status}` };
  }
  if (AMBIGUOUS_CODES.has(code)) {
    return { category: 'ambiguous', retryable: true, code };
  }
  if (TRANSIENT_NETWORK_CODES.has(code)) {
    return { category: 'transient', retryable: true, code };
  }
  return { category: 'transient', retryable: true, code: code || 'INTERNAL_ERROR' };
}

function classifyError(error) {
  const raw = classifyErrorRaw(error);
  return {
    category: raw.category,
    retryable: raw.retryable,
    code: raw.code,
    message: error?.message || String(error),
    details: serializeError(error)
  };
}

function toDate(value, fallback = new Date()) {
  if (!value) return fallback;
  const date = value instanceof Date ? value : new Date(value);
  return Number.isFinite(date.getTime()) ? date : fallback;
}

function createPipeline({
  repository, clients, config, clock, checkpoints, logger = null
}) {
  let incrementalMemberSync = true;
  function nowDate(value) {
    return value instanceof Date ? value : toDate(value || clock.now(), clock.now());
  }

  function operationKey(copilotId, stage) {
    return `copilot:${copilotId}:stage:${stage}`;
  }

  async function updateStageProgress(copilotId, stage, patch, now, {
    eventType = null, message = null, details = {},
    outboxType = null, routingKey = null, outboxPayload = {}
  } = {}) {
    const updated = await repository.updateStage(copilotId, stage, patch, { now });
    if (eventType) {
      await repository.recordEvent(copilotId, eventType, {
        stage, message, details, now
      });
    }
    if (outboxType) {
      await repository.recordOutboxEvent({
        eventType: outboxType,
        routingKey: routingKey || STAGE_ROUTING[stage],
        aggregateId: copilotId,
        copilotId,
        stage,
        payload: {
          copilotId,
          stage,
          status: updated?.status || patch.status || null,
          ...outboxPayload
        },
        now
      });
    }
    return updated;
  }

  async function markStageDone(copilotId, stage, {
    stageStatus = 'completed', metrics, checkpoint, now, eventType, message,
    outboxType, outboxPayload = {}, anomaly = null
  } = {}) {
    const patch = {
      status: stageStatus,
      completed: true,
      lastError: null,
      metrics: metrics === undefined ? undefined : metrics,
      checkpoint: checkpoint === undefined ? undefined : checkpoint
    };
    if (anomaly) {
      await repository.addAnomaly(copilotId, {
        stage, code: anomaly.code, message: anomaly.message,
        details: anomaly.details || {}, now
      });
    }
    const updated = await updateStageProgress(copilotId, stage, patch, now, {
      eventType: eventType || `copilot.${stage}_completed`,
      message: message || `Stage ${stage} completed (${stageStatus})`,
      details: { stageStatus, ...(anomaly ? { anomalyCode: anomaly.code } : {}) },
      outboxType: outboxType || `${stage}.completed`,
      outboxPayload
    });
    await repository.markStageExternalJobsTerminal(copilotId, stage, 'cancelled', { now });
    await repository.clearRetry(operationKey(copilotId, stage), { now });
    return updated;
  }

  async function markStageBlocked(copilotId, stage, {
    code, message, details = {}, now, checkpoint
  }) {
    const updated = await repository.updateStage(copilotId, stage, {
      status: 'blocked',
      lastError: { code, message },
      checkpoint: checkpoint === undefined ? undefined : checkpoint
    }, { now });
    await repository.setBlockingCondition(copilotId, { code, message, details: { stage, ...details } }, { now });
    await repository.recordEvent(copilotId, 'copilot.stage_blocked', {
      stage, message, details: { code, ...details }, now
    });
    await repository.recordOutboxEvent({
      eventType: `${stage}.blocked`,
      routingKey: STAGE_ROUTING[stage],
      aggregateId: copilotId,
      copilotId,
      stage,
      payload: { copilotId, stage, code },
      now
    });
    return { status: 'blocked', stage, code, message, details };
  }

  async function scheduleStageRetry(copilotId, stage, error, now, {
    exhaustedOutcome = 'failed', checkpointPatch = null
  } = {}) {
    // Use the actual failure-handling time (not a stale pre-advance snapshot)
    // so slow downstream calls cannot produce already-expired retry deadlines.
    const failureNow = nowDate(clock.now() || now);
    now = failureNow.getTime() >= nowDate(now).getTime() ? failureNow : nowDate(now);
    const classified = classifyError(error);
    const serialized = classified.details;
    const existingStage = await repository.getStage(copilotId, stage);
    const checkpoint = {
      ...((existingStage && existingStage.checkpoint) || {}),
      ...(checkpointPatch || {})
    };
    if (!classified.retryable) {
      logger?.warn?.({
        copilotId, stage, service: serialized.service,
        errorCategory: classified.category, code: classified.code,
        statusCode: serialized.statusCode, decision: 'terminal_permanent_failure'
      }, 'Stage encountered permanent non-retryable error');
      await repository.updateStage(copilotId, stage, {
        status: 'failed',
        lastError: serialized,
        checkpoint,
        incrementAttempt: true
      }, { now });
      await repository.recordEvent(copilotId, 'copilot.permanent_failure', {
        stage, message: classified.message,
        details: { code: classified.code, category: classified.category, statusCode: serialized.statusCode }, now
      });
      return {
        status: 'failed', stage, error: serialized,
        message: `Stage ${stage} failed permanently (${classified.code}): ${classified.message}`
      };
    }
    const retry = await repository.scheduleRetry({
      operationKey: operationKey(copilotId, stage),
      copilotId,
      stage,
      maxAttempts: config.maxRetries,
      baseMs: config.retryBaseMs,
      maxDelayMs: config.retryMaxDelayMs,
      error: serialized,
      now
    });
    if (stage === 'extraction' && repository.getDependencyBackoff) {
      const shared = await repository.getDependencyBackoff('email-extractor');
      if (shared && toDate(shared.next_probe_at) > toDate(retry.nextAttemptAt)) {
        retry.nextAttemptAt = toDate(shared.next_probe_at);
      }
    }
    if (retry.status === 'exhausted') {
      if (exhaustedOutcome === 'completed_with_anomalies') {
        await repository.updateStage(copilotId, stage, {
          status: 'failed',
          lastError: serialized,
          checkpoint,
          incrementAttempt: true
        }, { now });
        await repository.recordEvent(copilotId, 'copilot.retry_exhausted', {
          stage, message: classified.message,
          details: { code: classified.code, category: classified.category, attemptCount: retry.attemptCount }, now
        });
        const updated = await markStageDone(copilotId, stage, {
          stageStatus: 'completed_with_anomalies',
          checkpoint: { ...checkpoint, exhaustedRetries: retry.attemptCount },
          now,
          message: `Stage ${stage} exhausted retries and completed with anomalies`,
          anomaly: {
            code: 'RETRY_EXHAUSTED',
            message: `Stage ${stage} exhausted ${retry.attemptCount} attempts: ${classified.message}`,
            details: { error: serialized }
          }
        });
        return { status: 'continue', stage: updated, retryExhausted: true };
      }
      // Transient/ambiguous dependency communication failures (timeouts, 502/503/504,
      // 429, connection resets, DB contention) must not permanently terminate an
      // otherwise valid Copilot solely due to retry exhaustion.
      const isDependencyOutage = error instanceof DependencyError && (
        AMBIGUOUS_CODES.has(classified.code) ||
        TRANSIENT_NETWORK_CODES.has(classified.code) ||
        (classified.code.startsWith('DEPENDENCY_') &&
          [408, 425, 429, 502, 503, 504].includes(Number(serialized.statusCode)))
      );
      if (isDependencyOutage) {
        const nextAttemptAt = retry.nextAttemptAt ||
          new Date(new Date(now).getTime() + config.retryMaxDelayMs);
        logger?.warn?.({
          copilotId, stage, service: serialized.service,
          errorCategory: classified.category, code: classified.code,
          attemptCount: retry.attemptCount, nextAttemptAt,
          decision: 'deferred_dependency_recovery'
        }, 'Dependency retries exhausted; deferring recovery instead of failing Copilot');
        await repository.updateStage(copilotId, stage, {
          status: 'waiting_for_dependencies',
          lastError: serialized,
          checkpoint: { ...checkpoint, recoveryDeferred: true, deferredAttempts: retry.attemptCount },
          incrementAttempt: true
        }, { now });
        await repository.recordEvent(copilotId, 'copilot.dependency_recovery_deferred', {
          stage,
          message: classified.message,
          details: {
            code: classified.code,
            category: classified.category,
            attemptCount: retry.attemptCount,
            nextAttemptAt
          },
          now
        });
        return {
          status: 'retry',
          stage,
          retry: { ...retry, status: 'retrying', nextAttemptAt },
          error: serialized,
          recoveryDeferred: true,
          message: classified.message
        };
      }
      await repository.updateStage(copilotId, stage, {
        status: 'failed',
        lastError: serialized,
        checkpoint,
        incrementAttempt: true
      }, { now });
      await repository.recordEvent(copilotId, 'copilot.retry_exhausted', {
        stage, message: classified.message,
        details: { code: classified.code, category: classified.category, attemptCount: retry.attemptCount }, now
      });
      return {
        status: 'failed', stage, error: serialized,
        message: `Stage ${stage} failed after ${retry.attemptCount} attempts: ${classified.message}`
      };
    }
    logger?.warn?.({
      copilotId, stage, service: serialized.service,
      errorCategory: classified.category, code: classified.code,
      attemptCount: retry.attemptCount, nextAttemptAt: retry.nextAttemptAt,
      decision: 'retry_scheduled'
    }, 'Stage retry scheduled after recoverable failure');
    await repository.updateStage(copilotId, stage, {
      status: 'waiting_for_dependencies',
      lastError: serialized,
      checkpoint,
      incrementAttempt: true
    }, { now });
    await repository.recordEvent(copilotId, 'copilot.retry_scheduled', {
      stage,
      message: classified.message,
      details: {
        code: classified.code,
        category: classified.category,
        attemptCount: retry.attemptCount,
        nextAttemptAt: retry.nextAttemptAt
      },
      now
    });
    await repository.recordOutboxEvent({
      eventType: `${stage}.retry_scheduled`,
      routingKey: ROUTING_KEYS.reconcile,
      aggregateId: copilotId,
      copilotId,
      stage,
      payload: {
        copilotId, stage, attemptCount: retry.attemptCount,
        nextAttemptAt: retry.nextAttemptAt, category: classified.category
      },
      now
    });
    return {
      status: 'retry', stage, retry, error: serialized, message: classified.message
    };
  }

  async function assertWorkAllowed(copilotId) {
    const current = await repository.getCopilot(copilotId);
    if (!current || current.userPaused || current.cancelRequested || ['pausing', 'cancelled'].includes(current.status)) {
      const error = new Error('Copilot work is paused');
      error.code = 'COPILOT_PAUSED';
      throw error;
    }
  }

  async function guardedResume(copilotId, resume, pause) {
    await assertWorkAllowed(copilotId);
    const result = await resume();
    const current = await repository.getCopilot(copilotId);
    if (current?.userPaused || current?.cancelRequested) {
      await pause();
      await assertWorkAllowed(copilotId);
    }
    return result;
  }

  async function runStage(copilotId, stage, now, fn) {
    try {
      await assertWorkAllowed(copilotId);
      if (stage === 'extraction' && repository.getDependencyBackoff) {
        const backoff = await repository.getDependencyBackoff('email-extractor');
        if (backoff) {
          const retryAt = toDate(backoff.next_probe_at);
          const claimed = retryAt <= now && await repository.claimDependencyProbe('email-extractor', now,
            config.requestTimeoutMs || 30000);
          if (!claimed) {
            const current = await repository.getDependencyBackoff('email-extractor');
            const nextAttemptAt = new Date(Math.max(retryAt.getTime(),
              current?.probe_until ? toDate(current.probe_until).getTime() : 0));
            return { status: 'retry', stage, retry: { nextAttemptAt },
              error: { code: 'SHARED_DEPENDENCY_BACKOFF', service: 'email-extractor' } };
          }
          try {
            await clients.extractor.health();
            await repository.clearDependencyBackoff('email-extractor');
            logger?.info?.({ service: 'email-extractor' }, 'Shared dependency recovered');
          } catch (probeError) {
            const nextAttemptAt = new Date(nowDate(clock.now()).getTime() + config.retryMaxDelayMs);
            await repository.deferDependency('email-extractor', nextAttemptAt,
              serializeError(probeError), clock.now());
            return { status: 'retry', stage, retry: { nextAttemptAt },
              error: serializeError(probeError) };
          }
        }
      }
      return await fn();
    } catch (error) {
      if (error.code === 'COPILOT_PAUSED') return { status: 'paused' };
      const classified = classifyError(error);
      if (stage === 'extraction' && error instanceof DependencyError &&
          error.service === 'email-extractor' && classified.retryable &&
          [408, 429, 502, 503, 504].includes(Number(error.httpStatusCode))) {
        const nextAttemptAt = new Date(nowDate(clock.now()).getTime() + config.retryMaxDelayMs);
        await repository.deferDependency('email-extractor', nextAttemptAt,
          serializeError(error), clock.now());
      }
      logger?.warn?.({ copilotId, stage, err: error, classified }, 'Pipeline stage failed');
      if (classified.retryable) {
        return scheduleStageRetry(copilotId, stage, error, now);
      }
      await repository.updateStage(copilotId, stage, {
        status: 'failed',
        lastError: classified.details
      }, { now });
      await repository.addAnomaly(copilotId, {
        stage, code: classified.code, message: classified.message,
        details: classified.details, now
      });
      await repository.recordEvent(copilotId, 'copilot.stage_failed', {
        stage, message: classified.message, details: classified.details, now
      });
      return {
        status: 'failed', stage, error: classified.details,
        message: classified.message
      };
    }
  }

  async function getOrCreateExternalJob({
    copilotId, stage, kind, requestKey, requestPayload, correlationId, now
  }) {
    let job = await repository.getExternalJobByRequestKey(copilotId, requestKey);
    if (!job) {
      const inserted = await repository.insertExternalJob({
        copilotId,
        stage,
        kind,
        requestKey,
        status: 'requested',
        requestPayload,
        correlationId,
        now
      });
      job = inserted.job;
    }
    return job;
  }

  async function submitExternalJob({
    copilotId, stage, kind, requestKey, requestPayload, correlationId, now,
    invoke, interpret
  }) {
    const job = await getOrCreateExternalJob({
      copilotId, stage, kind, requestKey, requestPayload, correlationId, now
    });
    if (job.externalId && !['requested', 'ambiguous'].includes(job.status)) {
      return job;
    }
    await assertWorkAllowed(copilotId);
    let body;
    try {
      body = await invoke(job.requestPayload || requestPayload);
    } catch (error) {
      await repository.updateExternalJob(job.externalJobId, {
        status: 'ambiguous',
        lastError: serializeError(error),
        attemptCount: job.attemptCount + 1
      }, { now });
      throw error;
    }
    const mapped = interpret(body, job.requestPayload || requestPayload);
    const saved = await repository.updateExternalJob(job.externalJobId, {
      externalId: mapped.externalId,
      status: mapped.status || 'running',
      result: mapped.result || {},
      lastError: null,
      attemptCount: job.attemptCount + 1
    }, { now });
    const current = await repository.getCopilot(copilotId);
    if (current?.userPaused || current?.cancelRequested) {
      if (['extraction', 'deduplication'].includes(stage)) await pauseActiveJobForStage(copilotId, stage, now);
      else if (kind === 'm05.coverage' && saved.externalId) await clients.coverage.pause(saved.externalId);
      else if (kind === 'm04.execution') await pauseExternalWork(current, now);
      else if (stage === 'search_plan' && saved.externalId) await clients.planner.pausePlan(saved.externalId);
      await assertWorkAllowed(copilotId);
    }
    return saved;
  }

  async function pollExternalJob(job, now, poll, summarize, mapStatus) {
    let body;
    try {
      body = await poll(job.externalId);
    } catch (error) {
      throw error;
    }
    const mappedStatus = mapStatus(body);
    return repository.updateExternalJob(job.externalJobId, {
      status: mappedStatus,
      result: summarize(body),
      lastError: mappedStatus === 'failed' ? (body.error || body.lastError || { message: 'External job failed' }) : null
    }, { now });
  }

  function mapSimpleJobStatus(body) {
    const value = body && body.status;
    if (value === 'completed') return 'completed';
    if (value === 'failed') return 'failed';
    if (value === 'paused') return 'paused';
    if (value === 'cancelled') return 'cancelled';
    if (value === 'blocked') return 'blocked';
    if (value === 'queued') return 'running';
    return 'running';
  }

  function summarizeSimpleJob(body) {
    return {
      status: body.status || null,
      metrics: body.metrics && typeof body.metrics === 'object' ? {
        processed: body.metrics.processed,
        websitesTotal: body.metrics.websitesTotal,
        websitesProcessed: body.metrics.websitesProcessed,
        pagesCrawled: body.metrics.pagesCrawled,
        uniqueEmails: body.metrics.uniqueEmails,
        anomalies: body.liveMetrics?.anomalies ?? body.metrics.anomalies,
        activeWebsiteWorkers: body.liveMetrics?.activeWebsiteWorkers ?? body.metrics.activeWebsiteWorkers,
        availableWebsiteSlots: body.liveMetrics?.availableWebsiteSlots ?? body.metrics.availableWebsiteSlots,
        websiteWorkerCapacity: body.liveMetrics?.websiteWorkerCapacity ?? body.metrics.websiteWorkerCapacity,
        deferredWebsiteTasks: body.liveMetrics?.deferredWebsiteTasks ?? body.metrics.deferredWebsiteTasks,
        settledBusinessIds: body.liveMetrics?.settledBusinessIds || body.metrics.settledBusinessIds || []
      } : undefined,
      error: body.error ? { message: body.error.message || body.error } : null,
      finishedAt: body.finishedAt || body.finished_at || null
    };
  }

  // -------------------------------------------------------------------------
  // Stage: geographic (M01)
  // -------------------------------------------------------------------------

  async function advanceGeographic(copilot, stage, now) {
    if (isStageDone(stage)) return { status: 'done', stage };
    const cp = stage.checkpoint || {};
    if (copilot.city) {
      let body;
      if (cp.geographicJobId && clients.geographic.getCityStatus) {
        body = await clients.geographic.getCityStatus(cp.geographicJobId);
      } else {
        try {
          body = await clients.geographic.discoverCity({
            city: copilot.city,
            country: copilot.country
          });
        } catch (error) {
          if (error?.details?.status !== 'waiting_quota') throw error;
          body = error.details;
        }
      }
      const geographicJobId = body.jobId || cp.geographicJobId || null;
      if (body.status === 'waiting_quota') {
        return persistGeographicQuotaWait(copilot, stage, now, body, geographicJobId);
      }
      if (body.status === 'failed') {
        return scheduleStageRetry(copilot.copilotId, 'geographic', new DependencyError(
          'City discovery failed', {
            code: 'GEOGRAPHIC_DISCOVERY_FAILED', statusCode: 502, retryable: true
          }
        ), now, {
          checkpointPatch: { geographicJobId: null, quotaWait: null }
        });
      }
      if (body.status === 'resolved') {
        const city = body.resolvedCity || {};
        if (!cp.cityResolved) {
          await repository.recordOutboxEvent({
            eventType: 'geographic.discovered',
            routingKey: ROUTING_KEYS.geographic,
            aggregateId: copilot.copilotId,
            copilotId: copilot.copilotId,
            stage: 'geographic',
            payload: { copilotId: copilot.copilotId, geonameId: city.geonameId || null },
            now
          });
        }
        const updated = await markStageDone(copilot.copilotId, 'geographic', {
          now,
          metrics: {
            mode: 'city_lookup',
            status: body.status,
            city: city.name || copilot.city,
            geonameId: city.geonameId || null,
            population: city.population ?? null,
            boundaryAvailable: Boolean(city.boundary),
            neighborhoods: Array.isArray(body.neighborhoods) ? body.neighborhoods.length : 0
          },
          checkpoint: {
            ...withoutGeographicQuotaWait(cp),
            cityResolved: true,
            city: city.name || copilot.city,
            geonameId: city.geonameId || null,
            ...(geographicJobId ? { geographicJobId } : {})
          },
          eventType: 'copilot.geographic_completed',
          message: `City ${city.name || copilot.city} resolved by Geographic Discovery`,
          outboxType: 'geographic.completed',
          outboxPayload: { geonameId: city.geonameId || null }
        });
        await repository.updateStage(copilot.copilotId, 'search_plan', { started: true }, { now });
        return { status: 'done', stage: updated };
      }
      if (['ambiguous', 'not_found', 'incomplete'].includes(body.status)) {
        const code = `CITY_${String(body.status).toUpperCase()}`;
        const message = body.status === 'ambiguous'
          ? `City ${copilot.city} is ambiguous in Geographic Discovery; provide a more specific city or country.`
          : `City ${copilot.city} could not be resolved (${body.status}).`;
        return markStageBlocked(copilot.copilotId, 'geographic', {
          code,
          message,
          details: {
            candidateCount: body.candidateCount ?? null,
            warnings: body.warnings || []
          },
          now,
          checkpoint: {
            ...withoutGeographicQuotaWait(cp),
            cityResolutionStatus: body.status,
            ...(geographicJobId ? { geographicJobId } : {})
          }
        });
      }
      throw new DependencyError(`Unexpected city discovery status: ${body.status}`, {
        code: `CITY_DISCOVERY_${String(body.status || 'UNKNOWN').toUpperCase()}`,
        statusCode: 502,
        retryable: true
      });
    }

    const requestKey = `geographic:create:${stage.attemptCount + 1}`;
    const requestPayload = {
      country: copilot.country,
      refresh: Boolean(copilot.completionConditions?.refresh)
    };
    const job = await submitExternalJob({
      copilotId: copilot.copilotId,
      stage: 'geographic',
      kind: 'm01.geographic_job',
      requestKey,
      requestPayload,
      correlationId: null,
      now,
      invoke: (payload) => clients.geographic.discover(payload),
      interpret: (body) => ({
        externalId: body.jobId,
        status: ['complete', 'complete_with_anomalies'].includes(body.status)
          ? 'completed'
          : (['failed', 'partial'].includes(body.status) ? 'failed' : 'running'),
        result: {
          status: body.status,
          cached: Boolean(body.cached),
          quotaWait: body.quotaWait || null
        }
      })
    });
    if (!stage.startedAt) {
      stage = await repository.updateStage(copilot.copilotId, 'geographic', {
        started: true,
        status: 'running',
        externalId: job.externalId,
        checkpoint: { ...cp, geographicJobId: job.externalId }
      }, { now });
    } else if (stage.externalId !== job.externalId) {
      stage = await repository.updateStage(copilot.copilotId, 'geographic', {
        externalId: job.externalId,
        checkpoint: { ...cp, geographicJobId: job.externalId }
      }, { now });
    } else if (cp.geographicJobId !== job.externalId) {
      stage = await repository.updateStage(copilot.copilotId, 'geographic', {
        checkpoint: { ...cp, geographicJobId: job.externalId }
      }, { now });
    }
    const body = await clients.geographic.getJobStatus(job.externalId);
    const external = await pollExternalJob(
      job,
      now,
      () => Promise.resolve(body),
      (value) => ({
        status: value.status,
        completedPartitions: value.completedPartitions ?? null,
        pendingPartitions: value.pendingPartitions ?? null,
        failedPartitions: value.failedPartitions ?? null,
        anomalyCount: value.anomalyCount ?? null,
        validLocations: value.retrievedValidLocations ?? null,
        error: value.error || null
      }),
      (value) => ['complete', 'complete_with_anomalies'].includes(value.status)
        ? 'completed'
        : (['partial', 'failed'].includes(value.status) ? 'failed' : 'running')
    );
    if (body.status === 'waiting_quota') {
      return persistGeographicQuotaWait(copilot, stage, now, body, job.externalId);
    }
    const metrics = {
      mode: 'country_discovery',
      status: body.status,
      completedPartitions: body.completedPartitions ?? null,
      pendingPartitions: body.pendingPartitions ?? null,
      failedPartitions: body.failedPartitions ?? null,
      anomalyCount: body.anomalyCount ?? 0,
      validLocations: body.retrievedValidLocations ?? null
    };
    if (['complete', 'complete_with_anomalies'].includes(body.status)) {
      const withAnomalies = body.status === 'complete_with_anomalies' ||
        Number(body.anomalyCount || 0) > 0;
      const updated = await markStageDone(copilot.copilotId, 'geographic', {
        now,
        stageStatus: withAnomalies ? 'completed_with_anomalies' : 'completed',
        metrics,
        checkpoint: {
          ...withoutGeographicQuotaWait(cp),
          geographicJobId: job.externalId,
          discoveryStatus: body.status
        },
        eventType: 'copilot.geographic_completed',
        message: `Geographic discovery finished with status ${body.status}`,
        outboxType: 'geographic.completed',
        outboxPayload: { status: body.status, geographicJobId: job.externalId },
        anomaly: withAnomalies ? {
          code: 'GEOGRAPHIC_DISCOVERY_ANOMALIES',
          message: `Geographic discovery finished with status ${body.status}`,
          details: { status: body.status, anomalyCount: body.anomalyCount || 0 }
        } : null
      });
      await repository.updateStage(copilot.copilotId, 'search_plan', { started: true }, { now });
      return { status: 'done', stage: updated };
    }
    if (body.status === 'failed' || body.status === 'partial') {
      await repository.updateExternalJob(job.externalJobId, {
        status: 'failed',
        lastError: body.error || { message: 'Geographic discovery failed' }
      }, { now });
      return scheduleStageRetry(copilot.copilotId, 'geographic', new DependencyError(
        body.status === 'partial'
          ? 'Geographic discovery returned an unpublished partial dataset'
          : 'Geographic discovery failed', {
          code: body.status === 'partial'
            ? 'GEOGRAPHIC_DISCOVERY_INCOMPLETE'
            : 'GEOGRAPHIC_DISCOVERY_FAILED',
          statusCode: 502, retryable: true
        }
      ), now, {
        checkpointPatch: {
          geographicJobId: null,
          quotaWait: null,
          discoveryStatus: body.status
        }
      });
    }
    if (!['queued', 'running'].includes(body.status)) {
      return scheduleStageRetry(copilot.copilotId, 'geographic', new DependencyError(
        `Geographic Discovery returned unsupported status ${body.status}`, {
          code: 'GEOGRAPHIC_DISCOVERY_INCOMPLETE', statusCode: 502, retryable: true
        }
      ), now, {
        checkpointPatch: { geographicJobId: null, quotaWait: null }
      });
    }
    await updateStageProgress(copilot.copilotId, 'geographic', {
      status: 'running', started: true, externalId: job.externalId, metrics,
      checkpoint: {
        ...withoutGeographicQuotaWait(cp),
        geographicJobId: job.externalId
      }
    }, now);
    return { status: 'active', stage, external };
  }

  async function persistGeographicQuotaWait(copilot, stage, now, body, geographicJobId) {
    const quotaWait = body.quotaWait || {};
    const retryAt = quotaWait.retryAt ? new Date(quotaWait.retryAt) : null;
    if (!geographicJobId || !retryAt || !Number.isFinite(retryAt.getTime())) {
      throw new DependencyError('Geographic Discovery returned an invalid quota-wait response', {
        code: 'INVALID_GEOGRAPHIC_QUOTA_WAIT',
        statusCode: 502,
        retryable: true
      });
    }
    const wait = {
      reason: quotaWait.reason || body.error || 'PROVIDER_QUOTA_WAIT',
      period: quotaWait.period || quotaWait.limitingWindow || 'hourly',
      providerCode: quotaWait.providerCode || null,
      retryAt: retryAt.toISOString()
    };
    const checkpoint = {
      ...stage.checkpoint,
      geographicJobId,
      quotaWait: wait
    };
    await updateStageProgress(copilot.copilotId, 'geographic', {
      status: 'waiting_for_dependencies',
      started: true,
      externalId: geographicJobId,
      metrics: { mode: copilot.city ? 'city_lookup' : 'country_discovery', status: body.status, ...wait },
      lastError: null,
      checkpoint
    }, now, {
      eventType: 'copilot.geographic_waiting_for_quota',
      message: 'Geographic Discovery is waiting for GeoNames quota',
      details: { geographicJobId, ...wait }
    });
    return {
      status: 'dependency_wait',
      stage: 'geographic',
      geographicJobId,
      ...wait
    };
  }

  // -------------------------------------------------------------------------
  // Stage: search_plan (M03)
  // -------------------------------------------------------------------------

  async function advanceSearchPlan(copilot, stage, now) {
    if (isStageDone(stage)) return { status: 'done', stage };
    const cp = stage.checkpoint || {};
    let planId = stage.externalId || cp.planId || null;
    if (!planId) {
      const requestKey = `search-plan:create:${stage.attemptCount + 1}`;
      const job = await submitExternalJob({
        copilotId: copilot.copilotId,
        stage: 'search_plan',
        kind: 'm03.plan',
        requestKey,
        requestPayload: {
          country: copilot.country,
          city: copilot.city || undefined,
          keywords: [copilot.keyword]
        },
        correlationId: null,
        now,
        invoke: (payload) => clients.planner.createPlan(payload),
        interpret: (body) => ({
          externalId: body.planId,
          status: body.status === 'complete'
            ? 'completed'
            : (['paused'].includes(body.status) ? 'paused' : 'running'),
          result: { status: body.status, phase: body.phase, idempotent: Boolean(body.idempotent) }
        })
      });
      planId = job.externalId;
      stage = await repository.updateStage(copilot.copilotId, 'search_plan', {
        started: true,
        status: 'running',
        externalId: planId,
        checkpoint: { ...cp, planId }
      }, { now });
      await repository.recordOutboxEvent({
        eventType: 'search.plan.requested',
        routingKey: ROUTING_KEYS.searchPlan,
        aggregateId: copilot.copilotId,
        copilotId: copilot.copilotId,
        stage: 'search_plan',
        payload: { copilotId: copilot.copilotId, planId },
        now
      });
      return { status: 'active', stage };
    }

    let plan = await clients.planner.getPlan(planId);
    if (plan.status === 'paused') {
      if (cp.resumeRequestedForAttempt !== stage.attemptCount) {
        await guardedResume(copilot.copilotId, () => clients.planner.resumePlan(planId), () => clients.planner.pausePlan(planId));
        await repository.setCheckpoint(copilot.copilotId, 'stage:search_plan', {
          ...cp, planId, resumeRequestedForAttempt: stage.attemptCount
        }, { now });
        await repository.recordEvent(copilot.copilotId, 'search.plan_resumed', {
          stage: 'search_plan',
          message: 'Paused search plan resumed by orchestrator',
          details: { planId }, now
        }).catch(() => {});
      }
      return { status: 'active', stage };
    }
    if (plan.status === 'failed') {
      if (cp.resumeRequestedForAttempt !== stage.attemptCount) {
        try {
          await guardedResume(copilot.copilotId, () => clients.planner.resumePlan(planId), () => clients.planner.pausePlan(planId));
          await repository.setCheckpoint(copilot.copilotId, 'stage:search_plan', {
            ...cp, planId, resumeRequestedForAttempt: stage.attemptCount
          }, { now });
          await repository.recordEvent(copilot.copilotId, 'search.plan_resumed', {
            stage: 'search_plan',
            message: 'Failed search plan resumed for another attempt',
            details: { planId }, now
          }).catch(() => {});
          return { status: 'active', stage };
        } catch (error) {
          if (!(error instanceof DependencyError && error.httpStatusCode === 409)) throw error;
        }
      }
      const retry = await scheduleStageRetry(copilot.copilotId, 'search_plan', new DependencyError(
        `Search plan ${planId} failed: ${plan.lastError?.message || 'unknown error'}`, {
          code: 'SEARCH_PLAN_FAILED', statusCode: 502, retryable: true
        }
      ), now);
      return retry;
    }

    const metrics = {
      status: plan.status,
      phase: plan.phase,
      searchJobsGenerated: plan.searchJobsGenerated ?? null,
      pendingJobs: plan.pendingJobs ?? null,
      runningJobs: plan.runningJobs ?? null,
      succeededJobs: plan.succeededJobs ?? null,
      failedJobs: plan.failedJobs ?? null,
      pendingGeographicLocations: plan.pendingGeographicLocations ?? null
    };
    if (plan.status === 'complete') {
      const updated = await markStageDone(copilot.copilotId, 'search_plan', {
        now,
        metrics,
        checkpoint: { ...cp, planId, phase: plan.phase },
        eventType: 'copilot.search_plan_completed',
        message: `Search plan ${planId} generated ${plan.searchJobsGenerated ?? plan.succeededJobs ?? 0} jobs`,
        outboxType: 'search.plan.completed',
        outboxPayload: { planId, searchJobsGenerated: plan.searchJobsGenerated ?? null }
      });
      await repository.updateStage(copilot.copilotId, 'coverage', { started: true }, { now });
      return { status: 'done', stage: updated };
    }
    if (plan.status === 'needs_resolution') {
      const updated = await repository.updateStage(copilot.copilotId, 'search_plan', {
        metrics, checkpoint: { ...cp, planId, phase: plan.phase }
      }, { now });
      return markStageBlocked(copilot.copilotId, 'search_plan', {
        code: 'PLAN_NEEDS_RESOLUTION',
        message: `Search plan ${planId} needs city resolution before execution can continue.`,
        details: { planId, phase: plan.phase, cityResolution: plan.cityResolution || null },
        now
      });
    }
    if (plan.status === 'failed') {
      return scheduleStageRetry(copilot.copilotId, 'search_plan', new DependencyError(
        `Search plan ${planId} failed: ${plan.lastError?.message || 'unknown error'}`, {
          code: 'SEARCH_PLAN_FAILED', statusCode: 502, retryable: true
        }
      ), now);
    }
    await updateStageProgress(copilot.copilotId, 'search_plan', {
      status: 'running', started: true, externalId: planId, metrics,
      checkpoint: { ...cp, planId, phase: plan.phase }
    }, now);
    return { status: 'active', stage };
  }

  // -------------------------------------------------------------------------
  // Helpers for M04/M05 and active jobs
  // -------------------------------------------------------------------------

  async function startWorkerForPlan(planId, now, copilotId) {
    const status = await clients.mapsWorker.status();
    if (status.active && status.planId === planId) {
      return status;
    }
    if (status.planId && status.planId !== planId) {
      logger?.warn?.({
        copilotId,
        requestedPlanId: planId,
        workerPlanId: status.planId,
        workerStatus: status.status || null,
        workerActive: Boolean(status.active)
      }, 'Maps Worker ownership conflict on startup; cooperative release required');
      throw new DependencyError(
        `Maps Worker is already assigned to plan ${status.planId}; cooperative release is required before starting ${planId}.`,
        { code: 'WORKER_BUSY', dependsOnCode: 'WORKER_BUSY', statusCode: 409, retryable: true }
      );
    }
    if (!status.active && status.planId === planId &&
        ['paused', 'interrupted'].includes(status.status) &&
        typeof clients.mapsWorker.resume === 'function') {
      try {
        logger?.info?.({ copilotId, planId, workerStatus: status.status },
          'Resuming existing Maps Worker assignment for plan');
        return await guardedResume(copilotId, () => clients.mapsWorker.resume(), () => clients.mapsWorker.release(planId));
      } catch (error) {
        if (!(error instanceof DependencyError && error.httpStatusCode === 409 &&
              error.dependsOnCode === 'WORKER_NOT_RESUMABLE')) {
          throw error;
        }
      }
    }
    try {
      return await guardedResume(copilotId, () => clients.mapsWorker.start(planId), () => clients.mapsWorker.release(planId));
    } catch (error) {
      if (error instanceof DependencyError && error.httpStatusCode === 409 &&
          ['WORKER_ALREADY_ACTIVE', 'WORKER_OWNED_BY_OTHER_PLAN'].includes(error.dependsOnCode)) {
        const latest = await clients.mapsWorker.status();
        if (latest.active && latest.planId === planId) return latest;
        if (latest.active || (latest.planId && latest.planId !== planId)) {
          logger?.warn?.({
            copilotId,
            requestedPlanId: planId,
            workerPlanId: latest.planId || null,
            workerStatus: latest.status || null,
            workerActive: Boolean(latest.active)
          }, 'Maps Worker ownership conflict after start attempt; cooperative release required');
          throw new DependencyError(
            `Maps Worker is already executing plan ${latest.planId || 'unknown'}; cooperative release is required before starting ${planId}.`,
            { code: 'WORKER_BUSY', dependsOnCode: 'WORKER_BUSY', statusCode: 409, retryable: true }
          );
        }
      }
      throw error;
    }
  }

  async function activeJobsForStage(copilotId, stageName) {
    // The durable ledger is authoritative; the cursor can be lost or contain
    // several parallel batches. Never stop only activeJobId.
    return (await listAllPages((limit, offset) => repository.listExternalJobs(
      copilotId, { stage: stageName, limit, offset })))
      .filter(job => job.externalId && ['requested', 'ambiguous', 'running', 'paused', 'queued', 'pending'].includes(job.status));
  }

  async function pauseActiveJobForStage(copilotId, stageName, now) {
    const jobs = await activeJobsForStage(copilotId, stageName);
    const results = await Promise.allSettled(jobs.map(async job => {
      try {
        await clients[stageName === 'extraction' ? 'extractor' : 'deduplication'].pauseJob(job.externalId);
        await repository.updateExternalJob(job.externalJobId, { status: 'paused' }, { now });
        return true;
      } catch (error) {
        if (!(error instanceof DependencyError && error.httpStatusCode === 409)) throw error;
        return false;
      }
    }));
    const failure = results.find(result => result.status === 'rejected');
    if (failure) throw failure.reason;
    return results.some(result => result.value === true);
  }

  async function resumeActiveJobForStage(copilotId, stageName, now) {
    let changed = false;
    for (const job of await activeJobsForStage(copilotId, stageName)) {
      if (job.status !== 'paused') continue;
      await assertWorkAllowed(copilotId);
      try {
        await guardedResume(copilotId,
          () => clients[stageName === 'extraction' ? 'extractor' : 'deduplication'].resumeJob(job.externalId),
          () => clients[stageName === 'extraction' ? 'extractor' : 'deduplication'].pauseJob(job.externalId));
        await repository.updateExternalJob(job.externalJobId, { status: 'running' }, { now });
        changed = true;
      } catch (error) {
        if (!(error instanceof DependencyError && error.httpStatusCode === 409)) throw error;
      }
    }
    return changed;
  }

  async function releaseActiveJobs(copilotId, now) {
    const results = await Promise.allSettled(['deduplication', 'extraction'].map(stage =>
      pauseActiveJobForStage(copilotId, stage, now)));
    const failure = results.find(result => result.status === 'rejected');
    if (failure) throw failure.reason;
  }

  // -------------------------------------------------------------------------
  // Stage: coverage / execution (M05 city coverage or M04 country plan)
  // -------------------------------------------------------------------------

  async function advanceCityCoverage(copilot, stage, stages, now) {
    if (isStageDone(stage)) return { status: 'done', stage };
    const cp = stage.checkpoint || {};
    const planId = stages.search_plan?.externalId || stages.search_plan?.checkpoint?.planId || null;
    let coverageId = stage.externalId || cp.coverageId || null;
    if (!coverageId) {
      const requestKey = 'coverage:create';
      const job = await submitExternalJob({
        copilotId: copilot.copilotId,
        stage: 'coverage',
        kind: 'm05.coverage',
        requestKey,
        requestPayload: {
          country: copilot.country,
          city: copilot.city,
          keywords: [copilot.keyword]
        },
        correlationId: null,
        now,
        invoke: (payload) => clients.coverage.create(payload),
        interpret: (body) => ({
          externalId: body.coverageId,
          status: body.status === 'converged'
            ? 'completed'
            : (body.status === 'failed' ? 'failed' : 'running'),
          result: { status: body.status, idempotent: Boolean(body.idempotent) }
        })
      });
      coverageId = job.externalId;
      stage = await repository.updateStage(copilot.copilotId, 'coverage', {
        started: true,
        status: 'running',
        externalId: coverageId,
        checkpoint: { ...cp, coverageId, planId, coverageMode: 'm05' }
      }, { now });
      await repository.recordOutboxEvent({
        eventType: 'coverage.requested',
        routingKey: ROUTING_KEYS.coverage,
        aggregateId: copilot.copilotId,
        copilotId: copilot.copilotId,
        stage: 'coverage',
        payload: { copilotId: copilot.copilotId, coverageId, planId },
        now
      });
      return { status: 'active', stage };
    }

    let coverage = await clients.coverage.get(coverageId);
    let coverageMetrics = cp.coverageMetrics || {};
    try {
      const metrics = await clients.coverage.metrics(coverageId);
      coverageMetrics = {
        businesses: Number(metrics.businesses || 0),
        websites: Number(metrics.websites || 0),
        groups: Array.isArray(metrics.groups) ? metrics.groups.length : 0
      };
    } catch (error) {
      logger?.warn?.({ copilotId: copilot.copilotId, coverageId, err: error }, 'Could not read coverage metrics');
      if (coverage.status === 'converged') throw error;
    }

    if (coverage.status === 'running' || coverage.status === 'queued' || coverage.status === 'pending') {
      await guardedResume(copilot.copilotId, () => clients.coverage.resume(coverageId), () => clients.coverage.pause(coverageId));
      if (cp.workerReleased) {
        await guardedResume(copilot.copilotId, () => clients.coverage.resume(coverageId), () => clients.coverage.pause(coverageId));
        await setWorkState(copilot.copilotId, { workerReleased: false }, now);
      }
      const updated = await updateStageProgress(copilot.copilotId, 'coverage', {
        status: 'running',
        started: true,
        externalId: coverageId,
        metrics: {
          ...coverageMetrics,
          coverageStatus: coverage.status,
          runtimeBlocker: coverage.error || null,
          coverageMode: 'm05'
        },
        checkpoint: { ...cp, coverageId, planId, coverageMode: 'm05', coverageMetrics }
      }, now);
      return { status: 'active', stage: updated };
    }

    if (coverage.status === 'paused') {
      if (copilot.status === 'running' || copilot.status === 'draining') {
        try {
          await guardedResume(copilot.copilotId, () => clients.coverage.resume(coverageId), () => clients.coverage.pause(coverageId));
        } catch (error) {
          if (!(error instanceof DependencyError && error.httpStatusCode === 409)) throw error;
        }
        // M05 owns selection and resumption of city-zone plans.
        await repository.addAnomaly(copilot.copilotId, {
          stage: 'coverage', code: 'COVERAGE_WAS_PAUSED',
          message: 'Coverage session was found paused while the Copilot was active; resumed for recovery.',
          details: { coverageId }, now
        });
      }
      return { status: 'active', stage };
    }

    if (coverage.status === 'failed') {
      if (cp.retryCoverageResume) {
        try {
          await guardedResume(copilot.copilotId, () => clients.coverage.resume(coverageId), () => clients.coverage.pause(coverageId));
        } catch (error) {
          if (!(error instanceof DependencyError && error.httpStatusCode === 409)) throw error;
        }
        if (planId) await startWorkerForPlan(planId, now, copilot.copilotId);
        const updated = await updateStageProgress(copilot.copilotId, 'coverage', {
          status: 'running',
          checkpoint: { ...cp, coverageId, planId, coverageMetrics, retryCoverageResume: false },
          lastError: null
        }, now, {
          eventType: 'copilot.coverage_resumed_after_failure',
          message: 'Coverage session resumed for retry after failure'
        });
        return { status: 'active', stage: updated };
      }
      const failedCheckpoint = { ...cp, coverageId, planId, coverageMetrics, retryCoverageResume: true };
      const retry = await scheduleStageRetry(copilot.copilotId, 'coverage', new DependencyError(
        `Coverage session ${coverageId} failed: ${coverage.error?.message || coverage.error || 'unknown error'}`, {
          code: 'COVERAGE_FAILED', statusCode: 502, retryable: true
        }
      ), now, { checkpointPatch: failedCheckpoint });
      return retry;
    }

    if (coverage.status === 'converged') {
      const updated = await markStageDone(copilot.copilotId, 'coverage', {
        now,
        metrics: {
          ...coverageMetrics,
          coverageStatus: coverage.status,
          convergenceReason: coverage.convergenceReason || null,
          coverageMode: 'm05'
        },
        checkpoint: {
          ...cp,
          coverageId,
          planId,
          coverageMode: 'm05',
          coverageMetrics,
          convergenceReason: coverage.convergenceReason || null
        },
        eventType: 'copilot.coverage_converged',
        message: `Coverage ${coverageId} converged`,
        outboxType: 'coverage.converged',
        outboxPayload: {
          coverageId,
          businesses: coverageMetrics.businesses,
          websites: coverageMetrics.websites
        }
      });
      return { status: 'done', stage: updated };
    }

    if (coverage.status === 'blocked') {
      return markStageBlocked(copilot.copilotId, 'coverage', {
        code: 'COVERAGE_BLOCKED',
        message: 'Coverage execution is blocked by a provider restriction or unrecoverable dependency.',
        details: { coverageId, error: coverage.error || null },
        now,
        checkpoint: { ...cp, coverageId, planId, coverageMetrics }
      });
    }

    throw new DependencyError(`Unexpected coverage status: ${coverage.status}`, {
      code: 'COVERAGE_STATUS_UNKNOWN', statusCode: 502, retryable: true
    });
  }

  async function advanceCountryExecution(copilot, stage, stages, now) {
    if (isStageDone(stage)) return { status: 'done', stage };
    const cp = stage.checkpoint || {};
    const planId = stages.search_plan?.externalId || stages.search_plan?.checkpoint?.planId || null;
    if (!planId) {
      throw new DependencyError('Country execution requires a completed search plan.', {
        code: 'PLAN_REQUIRED', statusCode: 409, retryable: true
      });
    }
    if (cp.executionRetryPending) {
      try {
        const plan = await clients.planner.getPlan(planId);
        if (['paused', 'failed'].includes(plan.status)) {
          try { await guardedResume(copilot.copilotId, () => clients.planner.resumePlan(planId), () => clients.planner.pausePlan(planId)); } catch (error) {
            if (!(error instanceof DependencyError && error.httpStatusCode === 409)) throw error;
          }
        }
      } catch (error) {
        if (!(error instanceof DependencyError && error.httpStatusCode === 404)) throw error;
      }
      await startWorkerForPlan(planId, now, copilot.copilotId);
      stage = await repository.updateStage(copilot.copilotId, 'coverage', {
        status: 'running',
        checkpoint: { ...cp, executionRetryPending: false }
      }, { now });
      await repository.recordEvent(copilot.copilotId, 'execution.retry_started', {
        stage: 'coverage',
        message: 'Maps Worker restarted to retry failed search jobs',
        details: { planId }, now
      });
      return { status: 'active', stage };
    }
    const requestKey = 'execution:plan';
    let external = await repository.getExternalJobByRequestKey(copilot.copilotId, requestKey);
    if (!external) {
      external = await submitExternalJob({
        copilotId: copilot.copilotId,
        stage: 'coverage',
        kind: 'm04.execution',
        requestKey,
        requestPayload: { planId },
        correlationId: null,
        now,
        invoke: () => startWorkerForPlan(planId, now, copilot.copilotId),
        interpret: (body) => ({
          externalId: body.currentExecutionId || body.planId || planId,
          status: body.status === 'blocked' || body.status === 'failed' ? 'blocked' : 'running',
          result: { workerStatus: body.status, planId: body.planId || null }
        })
      });
      stage = await repository.updateStage(copilot.copilotId, 'coverage', {
        started: true,
        status: 'running',
        checkpoint: { ...cp, coverageMode: 'm04_plan', planId, executionStarted: true }
      }, { now });
      await repository.recordOutboxEvent({
        eventType: 'execution.requested',
        routingKey: ROUTING_KEYS.coverage,
        aggregateId: copilot.copilotId,
        copilotId: copilot.copilotId,
        stage: 'coverage',
        payload: { copilotId: copilot.copilotId, planId },
        now
      });
      return { status: 'active', stage };
    }

    const [plan, worker] = await Promise.all([
      clients.planner.getPlan(planId),
      clients.mapsWorker.status()
    ]);
    if (plan.status === 'paused' || plan.status === 'failed') {
      if (cp.resumeRequestedForAttempt !== stage.attemptCount) {
        try {
          await guardedResume(copilot.copilotId, () => clients.planner.resumePlan(planId), () => clients.planner.pausePlan(planId));
        } catch (error) {
          if (!(error instanceof DependencyError && error.httpStatusCode === 409)) throw error;
        }
        await repository.setCheckpoint(copilot.copilotId, 'stage:coverage', {
          ...cp, planId, coverageMode: 'm04_plan', resumeRequestedForAttempt: stage.attemptCount
        }, { now });
        return { status: 'active', stage };
      }
    }

    const metrics = {
      coverageMode: 'm04_plan',
      planId,
      planStatus: plan.status,
      pendingJobs: Number(plan.pendingJobs || 0),
      runningJobs: Number(plan.runningJobs || 0),
      succeededJobs: Number(plan.succeededJobs || 0),
      failedJobs: Number(plan.failedJobs || 0),
      completedJobs: Number(plan.succeededJobs || 0) + Number(plan.failedJobs || 0),
      workerStatus: worker.status || null,
      workerActive: Boolean(worker.active),
      currentExecutionId: worker.currentExecutionId || null
    };
    await repository.updateExternalJob(external.externalJobId, {
      externalId: worker.currentExecutionId || external.externalId || planId,
      status: worker.status === 'blocked' ? 'blocked' : 'running',
      result: {
        planStatus: plan.status,
        workerStatus: worker.status,
        currentExecutionId: worker.currentExecutionId || null,
        pendingJobs: metrics.pendingJobs,
        runningJobs: metrics.runningJobs,
        failedJobs: metrics.failedJobs
      }
    }, { now });

    if (worker.status === 'blocked') {
      return markStageBlocked(copilot.copilotId, 'coverage', {
        code: 'COVERAGE_BLOCKED',
        message: 'Maps Worker is blocked by a provider restriction.',
        details: { planId, lastError: worker.lastError || null },
        now,
        checkpoint: { ...cp, planId, coverageMode: 'm04_plan', executionRetryPending: false }
      });
    }

    const activeWorkerForPlan = Boolean(worker.active && worker.planId === planId);
    if (metrics.pendingJobs > 0 || metrics.runningJobs > 0 || activeWorkerForPlan) {
      if (!activeWorkerForPlan && ['paused', 'failed', 'interrupted', 'idle', 'running'].includes(worker.status) &&
          metrics.pendingJobs + metrics.runningJobs > 0 && !worker.active) {
        await startWorkerForPlan(planId, now, copilot.copilotId);
      }
      const updated = await updateStageProgress(copilot.copilotId, 'coverage', {
        status: 'running',
        started: true,
        metrics,
        checkpoint: { ...cp, planId, coverageMode: 'm04_plan', executionRetryPending: false }
      }, now);
      return { status: 'active', stage: updated };
    }

    if (worker.active && worker.planId === planId) {
      const updated = await updateStageProgress(copilot.copilotId, 'coverage', {
        status: 'running', started: true, metrics,
        checkpoint: { ...cp, planId, coverageMode: 'm04_plan' }
      }, now);
      return { status: 'active', stage: updated };
    }

    if (metrics.failedJobs > 0) {
      const retry = await scheduleStageRetry(copilot.copilotId, 'coverage', new DependencyError(
        `Search plan ${planId} finished with ${metrics.failedJobs} failed job(s)`, {
          code: 'SEARCH_JOBS_FAILED', statusCode: 502, retryable: true
        }
      ), now, {
        exhaustedOutcome: 'completed_with_anomalies',
        checkpointPatch: {
          ...cp, planId, coverageMode: 'm04_plan', metrics,
          executionRetryPending: retryNextAttemptFlag(cp)
        }
      });
      return retry;
    }

    const updated = await markStageDone(copilot.copilotId, 'coverage', {
      now,
      metrics,
      checkpoint: { ...cp, planId, coverageMode: 'm04_plan', executionRetryPending: false },
      eventType: 'copilot.execution_completed',
      message: `Search plan ${planId} execution completed`,
      outboxType: 'execution.completed',
      outboxPayload: { planId, succeededJobs: metrics.succeededJobs }
    });
    return { status: 'done', stage: updated };
  }

  function retryNextAttemptFlag() {
    // scheduleStageRetry increments stage.attemptCount; the retry branch is
    // keyed by the explicit flag below through checkpoint evaluation.
    return true;
  }

  async function advanceCoverage(copilot, stage, stages, now) {
    if (isStageDone(stage)) return { status: 'done', stage };
    if (copilot.city) return advanceCityCoverage(copilot, stage, stages, now);
    return advanceCountryExecution(copilot, stage, stages, now);
  }

  // -------------------------------------------------------------------------
  // Business / lead membership
  // -------------------------------------------------------------------------

  async function listAllPages(fetchPage) {
    const all = [];
    let offset = 0;
    for (;;) {
      const page = await fetchPage(PAGE_SIZE, offset);
      const items = Array.isArray(page?.items) ? page.items : [];
      all.push(...items);
      const total = Number.isFinite(Number(page?.total)) ? Number(page.total) : null;
      offset += items.length;
      if (!items.length || (total === null && items.length < PAGE_SIZE)) break;
      if (total !== null && offset >= total) break;
    }
    return all;
  }

  async function listScopedBusinesses(filters, updatedSince = null) {
    const query = { ...filters };
    if (updatedSince) query.updatedSince = updatedSince;
    return listAllPages((limit, offset) => clients.deduplication.listBusinesses({ ...query, limit, offset }));
  }

  async function refreshBusinessMembers(copilot, coverageId, planId, now) {
    const filters = coverageId ? { coverageId } : { planId };
    const cursor = (await repository.getCheckpoint(copilot.copilotId, 'm06_member_sync'))?.cursor || {};
    const syncStartedAt = new Date(now).toISOString();
    let all;
    let usedIncremental = false;
    if (cursor.updatedSince && incrementalMemberSync) {
      try {
        all = await listScopedBusinesses(filters, cursor.updatedSince);
        usedIncremental = true;
        if (coverageId) {
          const coverage = await clients.coverage.get(coverageId);
          const plans = Object.values(coverage.city_data?.plans || coverage.cityData?.plans || {});
          for (const sourcePlanId of new Set(plans)) {
            const historical = await listScopedBusinesses({ planId: sourcePlanId }, cursor.updatedSince);
            all.push(...historical.map((business) => ({ ...business, verifiedPlanId: sourcePlanId })));
          }
        }
      } catch (error) {
        if (!(error instanceof DependencyError) || error.httpStatusCode !== 400) throw error;
        incrementalMemberSync = false;
        all = null;
      }
    }
    if (!all) {
      all = await listScopedBusinesses(filters);
      if (coverageId) {
        const coverage = await clients.coverage.get(coverageId);
        const plans = Object.values(coverage.city_data?.plans || coverage.cityData?.plans || {});
        for (const sourcePlanId of new Set(plans)) {
          const historical = await listScopedBusinesses({ planId: sourcePlanId });
          all.push(...historical.map((business) => ({ ...business, verifiedPlanId: sourcePlanId })));
        }
      }
    }
    all = [...new Map(all.map(b => [b.businessId, b])).values()];
    const items = all.map((business) => ({
      businessId: business.businessId,
      canonicalName: business.canonicalName || null,
      countryCode: business.countryCode || null,
      city: business.city || null,
      websiteUrl: business.websiteUrlPrimary || business.websiteUrl || null,
      sourcePlanId: business.verifiedPlanId ||
        (!coverageId || business.sourcePlanIds?.includes(planId) ? planId : null) || null,
      sourceCoverageId: coverageId || null
    })).filter((item) => item.businessId);
    const count = await repository.upsertBusinessMembers(copilot.copilotId, items, { now });
    if (usedIncremental || incrementalMemberSync) {
      await repository.setCheckpoint(copilot.copilotId, 'm06_member_sync', {
        updatedSince: syncStartedAt, mode: usedIncremental ? 'incremental' : 'full'
      }, { now });
    }
    return count;
  }

  async function refreshLeadMembers(copilot, coverageId, now, { businessId = null, businessIds = null, jobId = null } = {}) {
    let memberIds;
    if (businessId || businessIds) {
      memberIds = new Set(businessIds || [businessId]);
    } else {
      const businessMembers = await listAllPages((limit, offset) =>
        repository.listBusinessMembers(copilot.copilotId, { limit, offset })
      );
      memberIds = new Set(businessMembers.map((item) => item.businessId));
    }
    const filters = coverageId && !businessId
      ? {}
      : (businessId ? { businessId } : { country: copilot.country });
    const all = await listAllPages((limit, offset) =>
      clients.extractor.listLeads({
        ...filters,
        ...(jobId ? { jobId } : {}),
        validationStatus: 'domain_valid',
        limit,
        offset
      })
    );
    const items = all
      .filter((lead) => lead?.businessId && memberIds.has(lead.businessId))
      .map((lead) => {
        const preferred = lead.preferredEmail || {};
        return {
          businessId: lead.businessId,
          emailId: preferred.emailId,
          email: preferred.email || '',
          companyName: lead.companyName || null,
          websiteUrl: lead.website?.normalizedUrl || null,
          sourceUrl: preferred.sourceUrl || null,
          validationStatus: preferred.validationStatus || lead.validationStatus || 'domain_valid',
          associationStatus: preferred.associationStatus || null,
          qualityScore: Number(preferred.qualityScore ?? lead.qualityScore ?? 0)
        };
      })
      .filter((item) => item.emailId);
    const count = await repository.upsertLeadMembers(copilot.copilotId, items, { now });
    return count;
  }

  // -------------------------------------------------------------------------
  // Stage: deduplication (M06), progressive while coverage runs
  // -------------------------------------------------------------------------

  function dedupRequest(copilot, coverageId, planId, waveNumber) {
    return {
      mode: 'incremental',
      idempotencyKey: `m08:dedup:${copilot.copilotId}:wave:${waveNumber}`,
      filters: coverageId ? { coverageId } : { planId }
    };
  }

  async function enrichmentAvailable(stage) {
    const capacity = stage === 'deduplication' ? config.dedupConcurrency : config.extractionConcurrency;
    let used = 0;
    const copilots = await listAllPages((limit, offset) => repository.listCopilots({ limit, offset }));
    for (const item of copilots) {
      const jobs = await listAllPages((limit, offset) =>
        repository.listExternalJobs(item.copilotId, { stage, limit, offset }));
      used += jobs.filter(j => ['requested', 'ambiguous', 'running', 'queued', 'pending'].includes(j.status)).length;
    }
    return used < capacity;
  }

  async function advanceDeduplication(copilot, stage, context, now) {
    const { inputCount, detailCompleted = 0, detailOutstanding = 0, detailFailed = 0, executionTerminal, coverageId, planId } = context;
    await refreshBusinessMembers(copilot, coverageId, planId, now);
    if (isStageDone(stage)) return { status: 'done', stage };
    let cp = stage.checkpoint || {};
    const completedWaves = Number(cp.completedWaves || 0);
    const processedInput = Number(cp.processedInput || 0);

    if (cp.activeJobId) {
      let job = await repository.getExternalJob(cp.activeJobId);
      if (!job) {
        cp = { ...cp, activeJobId: null, activeJobExternalId: null, activeWaveSeq: null };
      } else {
        const waveNumber = Number(cp.activeWaveSeq || (completedWaves + 1));
        if (!job.externalId || ['requested', 'ambiguous'].includes(job.status)) {
          const request = dedupRequest(copilot, coverageId, planId, waveNumber);
          job = await submitExternalJob({
            copilotId: copilot.copilotId,
            stage: 'deduplication',
            kind: 'm06.dedup_job',
            requestKey: job.requestKey || `dedup:wave:${waveNumber}`,
            requestPayload: job.requestPayload || request,
            correlationId: null,
            now,
            invoke: (payload) => clients.deduplication.createJob(payload),
            interpret: (body) => ({
              externalId: body.jobId,
              status: mapSimpleJobStatus(body),
              result: summarizeSimpleJob(body)
            })
          });
          cp = { ...cp, activeJobId: job.externalJobId, activeJobExternalId: job.externalId };
          await updateStageProgress(copilot.copilotId, 'deduplication', {
            status: 'running', started: true, externalId: job.externalId, checkpoint: cp
          }, now);
          return { status: 'active', stage };
        }
        if (cp.dedupResumePending) {
          await assertWorkAllowed(copilot.copilotId);
          try {
            await guardedResume(copilot.copilotId, () => clients.deduplication.resumeJob(job.externalId), () => clients.deduplication.pauseJob(job.externalId));
          } catch (error) {
            if (!(error instanceof DependencyError && error.httpStatusCode === 409)) throw error;
          }
          cp = { ...cp, dedupResumePending: false };
          job = await repository.updateExternalJob(job.externalJobId, { status: 'running' }, { now });
        }
        if (job.status === 'paused' && copilot.status !== 'paused') {
          await assertWorkAllowed(copilot.copilotId);
          try {
            await guardedResume(copilot.copilotId, () => clients.deduplication.resumeJob(job.externalId), () => clients.deduplication.pauseJob(job.externalId));
            job = await repository.updateExternalJob(job.externalJobId, { status: 'running' }, { now });
          } catch (error) {
            if (!(error instanceof DependencyError && error.httpStatusCode === 409)) throw error;
          }
        }
        if (!['completed', 'failed', 'cancelled'].includes(job.status)) {
          job = await pollExternalJob(
            job,
            now,
            (id) => clients.deduplication.getJob(id),
            summarizeSimpleJob,
            mapSimpleJobStatus
          );
        }
        if (job.status === 'completed') {
          const businessCount = await refreshBusinessMembers(copilot, coverageId, planId, now);
          const metrics = {
            ...(stage.metrics || {}),
            completedWaves: waveNumber,
            lastWave: job.result?.metrics || null,
            businessMembers: businessCount,
            processedInput: Number(cp.activeInput || 0)
          };
          cp = {
            ...cp,
            activeJobId: null,
            activeJobExternalId: null,
            activeWaveSeq: null,
            activeInput: null,
            completedWaves: waveNumber,
            processedInput: Number(cp.activeInput || 0),
            lastBusinessMembers: businessCount,
            processedDetails: Number(cp.activeDetails || 0),
            activeDetails: null
          };
          const updated = await updateStageProgress(copilot.copilotId, 'deduplication', {
            status: 'running', started: true, metrics, checkpoint: cp, lastError: null
          }, now, {
            eventType: 'copilot.dedup_wave_completed',
            message: `Deduplication wave ${waveNumber} completed (${businessCount} member businesses)`,
            details: { waveNumber, businessCount, inputCount: Number(cp.activeInput || 0) },
            outboxType: 'dedup.wave_completed',
            outboxPayload: { waveNumber, businessCount }
          });
          await repository.clearRetry(operationKey(copilot.copilotId, 'deduplication'), { now });
          return { status: 'active', stage: updated };
        }
        if (job.status === 'failed') {
          const retry = await scheduleStageRetry(copilot.copilotId, 'deduplication', new DependencyError(
            `Deduplication job ${job.externalId} failed: ${job.lastError?.message || 'unknown error'}`, {
              code: 'DEDUP_JOB_FAILED', statusCode: 502, retryable: true
            }
          ), now, { checkpointPatch: { ...cp, dedupResumePending: true } });
          return retry;
        }
        const updated = await updateStageProgress(copilot.copilotId, 'deduplication', {
          status: 'running', started: true, externalId: job.externalId, checkpoint: cp
        }, now);
        return { status: 'active', stage: updated };
      }
    }

    const processedDetails = Number(cp.processedDetails || 0);
    if (executionTerminal && detailOutstanding === 0 && inputCount <= processedInput &&
        detailCompleted <= processedDetails) {
      const finalized = cp.finalized === true;
      const updated = await markStageDone(copilot.copilotId, 'deduplication', {
        now,
        stageStatus: detailFailed > 0 || Number(cp.anomalies || 0) > 0 ? 'completed_with_anomalies' : 'completed',
        checkpoint: { ...cp, finalized: true },
        eventType: 'copilot.deduplication_completed',
        message: `Deduplication completed after ${completedWaves} wave(s)`,
        outboxType: 'dedup.completed',
        outboxPayload: { waves: completedWaves, processedInput }
      });
      return { status: 'done', stage: updated, finalizedNow: !finalized };
    }

    if (inputCount > processedInput || detailCompleted > processedDetails) {
      if (!await enrichmentAvailable('deduplication')) return { status: 'active', stage };
      const waveNumber = completedWaves + 1;
      const request = dedupRequest(copilot, coverageId, planId, waveNumber);
      const job = await submitExternalJob({
        copilotId: copilot.copilotId,
        stage: 'deduplication',
        kind: 'm06.dedup_job',
        requestKey: `dedup:wave:${waveNumber}`,
        requestPayload: request,
        correlationId: null,
        now,
        invoke: (payload) => clients.deduplication.createJob(payload),
        interpret: (body) => ({
          externalId: body.jobId,
          status: mapSimpleJobStatus(body),
          result: summarizeSimpleJob(body)
        })
      });
      cp = {
        ...cp,
        activeJobId: job.externalJobId,
        activeJobExternalId: job.externalId,
        activeWaveSeq: waveNumber,
        activeInput: inputCount,
        activeDetails: detailCompleted,
        totalWavesStarted: Number(cp.totalWavesStarted || 0) + 1
      };
      const updated = await updateStageProgress(copilot.copilotId, 'deduplication', {
        status: 'running',
        started: true,
        externalId: job.externalId,
        metrics: { ...(stage.metrics || {}), activeWave: waveNumber, inputCount },
        checkpoint: cp
      }, now, {
        eventType: 'copilot.dedup_wave_started',
        message: `Started deduplication wave ${waveNumber} while scope discovery continues`,
        details: { waveNumber, inputCount, coverageId, planId },
        outboxType: 'dedup.wave_requested',
        outboxPayload: { waveNumber, inputCount }
      });
      return { status: 'active', stage: updated };
    }

    const updated = await updateStageProgress(copilot.copilotId, 'deduplication', {
      status: 'running', started: true, checkpoint: cp
    }, now);
    return { status: 'active', stage: updated };
  }

  // -------------------------------------------------------------------------
  // Stage: extraction (M07), progressive while dedup waves complete
  // -------------------------------------------------------------------------

  function extractionBusinessIds(job) {
    return job?.requestPayload?.filters?.businessIds ||
      (job?.requestPayload?.filters?.businessId ? [job.requestPayload.filters.businessId] : []);
  }

  function websiteIdentity(member) {
    let website = String(member.websiteUrl || '').trim();
    if (website) {
      try { const url = new URL(website); url.hash = ''; website = url.toString(); }
      catch { website = website.toLowerCase(); }
    }
    return JSON.stringify([member.businessId, website]);
  }

  function extractionIdentities(job) {
    return Array.isArray(job?.requestPayload?.memberIdentities)
      ? job.requestPayload.memberIdentities : [];
  }

  function submitExtraction(payload) {
    const { memberIdentities, ...request } = payload;
    return clients.extractor.createJob(request);
  }

  function extractionSlotUse(job) {
    const metrics = job?.result?.metrics || {};
    const active = Number(metrics.activeWebsiteWorkers);
    return Number.isFinite(active) ? active : null;
  }

  async function advanceExtraction(copilot, stage, context, now) {
    let cp = { ...(stage.checkpoint || {}), memberScopeVersion: 3 };
    let jobs = await listAllPages((limit, offset) =>
      repository.listExternalJobs(copilot.copilotId, { stage: 'extraction', limit, offset }));
    const tracked = new Set([...(cp.activeJobIds || []), cp.activeJobId].filter(Boolean));
    const active = jobs.filter((job) => {
      if (tracked.has(job.externalJobId)) return job.status !== 'completed';
      return ['requested', 'ambiguous', 'running', 'paused', 'queued', 'pending'].includes(job.status);
    });
    const refreshed = [];
    for (const original of active) {
      let job = original;
      if (!job.externalId || ['requested', 'ambiguous'].includes(job.status)) {
        job = await submitExternalJob({
          copilotId: copilot.copilotId, stage: 'extraction', kind: 'm07.extraction_job',
          requestKey: job.requestKey, requestPayload: job.requestPayload, correlationId: null, now,
          invoke: submitExtraction,
          interpret: body => ({ externalId: body.jobId, status: mapSimpleJobStatus(body), result: summarizeSimpleJob(body) })
        });
      } else {
        if (cp.extractionResumePending || job.status === 'paused') {
          await assertWorkAllowed(copilot.copilotId);
          try {
            await guardedResume(copilot.copilotId, () => clients.extractor.resumeJob(job.externalId), () => clients.extractor.pauseJob(job.externalId));
          } catch (error) {
            if (!(error instanceof DependencyError && error.httpStatusCode === 409)) throw error;
          }
          job = await repository.updateExternalJob(job.externalJobId, { status: 'running' }, { now });
        }
        if (!['completed', 'failed', 'cancelled', 'blocked'].includes(job.status)) {
          job = await pollExternalJob(job, now, id => clients.extractor.getJob(id), summarizeSimpleJob, mapSimpleJobStatus);
        }
      }
      const ids = extractionBusinessIds(job);
      await refreshLeadMembers(copilot, null, now, {
        jobId: job.status === 'completed' ? null : job.externalId,
        businessIds: ids.length ? ids : null
      });
      refreshed.push(job);
    }
    cp.extractionResumePending = false;
    if (refreshed.length) {
      const refreshedIds = new Set(refreshed.map((job) => job.externalJobId));
      jobs = jobs.filter((job) => !refreshedIds.has(job.externalJobId)).concat(refreshed);
    }
    const blocked = refreshed.find((job) => job.status === 'blocked');
    const cancelled = refreshed.find((job) => job.status === 'cancelled');
    const failed = refreshed.find((job) => job.status === 'failed');
    const running = jobs.filter((job) => ['requested', 'ambiguous', 'running', 'paused', 'queued', 'pending'].includes(job.status));
    cp.activeJobIds = running.map((job) => job.externalJobId);
    cp.activeJobId = cp.activeJobIds[0] || null;
    cp.activeJobExternalId = running[0]?.externalId || null;
    cp.activeBusinessIds = [...new Set(running.flatMap(extractionBusinessIds))];
    if (blocked) {
      return markStageBlocked(copilot.copilotId, 'extraction', {
        code: 'EXTRACTION_JOB_BLOCKED', message: 'Existing extraction job is blocked; preserve its checkpoint for review',
        details: { externalJobId: blocked.externalJobId, externalId: blocked.externalId }, checkpoint: cp, now
      });
    }
    if (cancelled) {
      return markStageBlocked(copilot.copilotId, 'extraction', {
        code: 'EXTRACTION_JOB_CANCELLED', message: 'Cancelled extraction requires explicit review; preserved original job and membership',
        details: { externalJobId: cancelled.externalJobId, externalId: cancelled.externalId }, checkpoint: cp, now
      });
    }
    if (failed) {
      return scheduleStageRetry(copilot.copilotId, 'extraction', new DependencyError(
        `Extraction job ${failed.externalId} ${failed.status}`, { code: 'EXTRACTION_JOB_FAILED', retryable: true }
      ), now, { checkpointPatch: { ...cp, extractionResumePending: true } });
    }
    const members = await listAllPages((limit, offset) =>
      repository.listBusinessMembers(copilot.copilotId, { limit, offset }));
    const completedIdentities = new Set(jobs.filter(job => job.status === 'completed').flatMap(extractionIdentities));
    const activeIdentities = new Set(running.flatMap(extractionIdentities));
    const legacyCompletedIds = new Set(jobs.filter(job => job.status === 'completed' &&
      !extractionIdentities(job).length).flatMap(extractionBusinessIds));
    const legacyActiveIds = new Set(running.filter(job => !extractionIdentities(job).length).flatMap(extractionBusinessIds));
    const completed = member => completedIdentities.has(websiteIdentity(member)) ||
      (!member.websiteUrl && legacyCompletedIds.has(member.businessId));
    const pendingMembers = members.filter(member => !completed(member) &&
      !activeIdentities.has(websiteIdentity(member)) && !legacyActiveIds.has(member.businessId));
    const pending = pendingMembers.slice(0, config.extractionBatchSize || 100);
    const total = members.length;
    const pendingTotal = members.filter(member => !completed(member)).length;
    const completedCount = total - pendingTotal;
    const leadRows = await listAllPages((limit, offset) => repository.listLeadMembers(copilot.copilotId, { limit, offset }));
    const leadCount = new Set(leadRows.map(row => row.businessId)).size;
    const startedAt = cp.batchStartedAt || stage.startedAt || now;
    cp.batchStartedAt = startedAt;
    const capacity = Number(config.extractionWorkerCapacity || 20);
    let unknownSlots = false;
    let occupied = 0;
    for (const job of running) {
      const slots = extractionSlotUse(job);
      if (slots === null) unknownSlots = true;
      else occupied += slots;
    }
    const completedThisTick = refreshed.some((job) => job.status === 'completed');
    const freeSlots = !running.length ? capacity : (unknownSlots ? 0 : Math.max(0, capacity - occupied));
    // A just-finished batch keeps one tick free so a restarted scheduler can recover
    // its checkpoint. A still-running batch with idle slots does not hold that boundary.
    const holdForRecovery = completedThisTick && running.length === 0;
    if (freeSlots > 0 && pending.length && !holdForRecovery) {
      const businessIds = pending.map(b => b.businessId).sort();
      const memberIdentities = pending.map(websiteIdentity).sort();
      const digest = require('node:crypto').createHash('sha256').update(JSON.stringify(memberIdentities)).digest('hex');
      const key = `extract:batch:${digest}`;
      const includeSocial = copilot.completionConditions?.includeSocial ?? config.includeSocial;
      const job = await submitExternalJob({
        copilotId: copilot.copilotId, stage: 'extraction', kind: 'm07.extraction_job',
        requestKey: key, requestPayload: {
          memberIdentities,
          mode: 'incremental', idempotencyKey: `m08:${copilot.copilotId}:${key}`,
          filters: { ...(businessIds.length === 1 ? { businessId: businessIds[0] } : { businessIds }), includeSocial }
        },
        correlationId: null, now, invoke: submitExtraction,
        interpret: body => ({ externalId: body.jobId, status: mapSimpleJobStatus(body), result: summarizeSimpleJob(body) })
      });
      running.push(job);
      cp.activeJobIds = running.map((item) => item.externalJobId);
      cp.activeJobId = job.externalJobId;
      cp.activeJobExternalId = job.externalId;
      cp.activeBusinessIds = [...new Set(running.flatMap(extractionBusinessIds))];
      cp.finalized = false;
    } else if (!running.length) {
      cp.activeJobId = null;
      cp.activeJobExternalId = null;
      cp.activeBusinessIds = [];
    }
    const metrics = {
      ...(stage.metrics || {}), completedBusinesses: completedCount,
      pendingBusinesses: pendingTotal, activeBatches: running.length,
      workerCapacity: capacity, occupiedWorkerSlots: unknownSlots ? null : occupied, availableWorkerSlots: freeSlots,
      leadMembers: leadCount, qualifiedLeads: leadCount,
      anomalies: jobs.reduce((n, j) => n + Number(j.result?.metrics?.anomalies || 0), 0),
      businessesPerMinute: completedCount / Math.max(1 / 60, (now.getTime() - new Date(startedAt).getTime()) / 60000)
    };
    if (!running.length && !pending.length && context.dedupFinalized) {
      if (isStageDone(stage) && stage.checkpoint?.memberScopeVersion === 3) return { status: 'done', stage };
      return { status: 'done', stage: await markStageDone(copilot.copilotId, 'extraction', {
        now, metrics, stageStatus: metrics.anomalies > 0 ? 'completed_with_anomalies' : 'completed',
        checkpoint: { ...cp, finalized: true, activeJobIds: [], activeJobId: null },
        eventType: 'copilot.extraction_completed',
        message: `Extraction accounted for ${completedCount} member businesses`,
        outboxType: 'extraction.completed', outboxPayload: { businesses: completedCount }
      }) };
    }
    return { status: 'active', stage: await updateStageProgress(copilot.copilotId, 'extraction', {
      status: 'running', started: true, checkpoint: cp, metrics, lastError: null
    }, now) };
  }

  // -------------------------------------------------------------------------
  // Work-state checkpoints, cooperative pause, resume
  // -------------------------------------------------------------------------

  async function getWorkState(copilotId) {
    return (await repository.getCheckpoint(copilotId, 'work_state'))?.cursor || {};
  }

  async function setWorkState(copilotId, patch, now) {
    const current = await getWorkState(copilotId);
    const next = { ...current, ...(patch || {}), updatedAt: now };
    await repository.setCheckpoint(copilotId, 'work_state', next, { now });
    return next;
  }

  async function performResume(copilot, stages, now) {
    const work = await getWorkState(copilot.copilotId);
    if (!work.needsResume) return;
    const planId = stages.search_plan?.externalId || stages.search_plan?.checkpoint?.planId || null;
    const coverageStage = stages.coverage;
    const coverageId = coverageStage?.checkpoint?.coverageMode === 'm05'
      ? (coverageStage.externalId || coverageStage.checkpoint?.coverageId)
      : null;
    if (coverageId && !isStageDone(coverageStage)) {
      const coverage = await clients.coverage.get(coverageId);
      if (planId) {
        const plan = await clients.planner.getPlan(planId);
        if (['paused', 'failed'].includes(plan.status)) {
          try {
            await guardedResume(copilot.copilotId, () => clients.planner.resumePlan(planId), () => clients.planner.pausePlan(planId));
          } catch (error) {
            if (!(error instanceof DependencyError && error.httpStatusCode === 409)) throw error;
          }
        }
      }
      if (['paused', 'failed'].includes(coverage.status)) {
        try {
          await guardedResume(copilot.copilotId, () => clients.coverage.resume(coverageId), () => clients.coverage.pause(coverageId));
        } catch (error) {
          if (!(error instanceof DependencyError && error.httpStatusCode === 409)) throw error;
        }
      }
      if (!['converged', 'blocked'].includes(coverage.status)) {
        await guardedResume(copilot.copilotId, () => clients.coverage.resume(coverageId), () => clients.coverage.pause(coverageId));
      }
    } else if (!copilot.city && planId && !isStageDone(coverageStage)) {
      const plan = await clients.planner.getPlan(planId);
      if (['paused', 'failed'].includes(plan.status)) {
        try { await guardedResume(copilot.copilotId, () => clients.planner.resumePlan(planId), () => clients.planner.pausePlan(planId)); } catch (error) {
          if (!(error instanceof DependencyError && error.httpStatusCode === 409)) throw error;
        }
      }
      const pending = Number(plan.pendingJobs || 0) + Number(plan.runningJobs || 0);
      if (pending > 0 || Number(plan.failedJobs || 0) > 0) {
        await startWorkerForPlan(planId, now, copilot.copilotId);
      }
    }
    await resumeActiveJobForStage(copilot.copilotId, 'deduplication', now);
    await resumeActiveJobForStage(copilot.copilotId, 'extraction', now);
    await setWorkState(copilot.copilotId, {
      needsResume: false,
      workerReleased: false,
      coveragePaused: false,
      resumedAt: now
    }, now);
    await repository.recordEvent(copilot.copilotId, 'copilot.work_resumed', {
      message: 'Copilot resumed external work from persisted checkpoints',
      details: { coverageId, planId }, now
    });
  }

  async function handleReleasing(copilot, lease, nowInput) {
    const now = nowDate(nowInput);
    const pauseKey = `pause:${lease.leaseId}`;
    let state = (await repository.getCheckpoint(copilot.copilotId, pauseKey))?.cursor || {};
    const stages = stageMap(await repository.getStages(copilot.copilotId));
    const planId = stages.search_plan?.externalId || stages.search_plan?.checkpoint?.planId || null;
    const coverageId = stages.coverage?.checkpoint?.coverageMode === 'm05'
      ? (stages.coverage?.externalId || stages.coverage?.checkpoint?.coverageId)
      : null;
    const coverageDone = isStageDone(stages.coverage);

    async function savePauseState() {
      await repository.setCheckpoint(copilot.copilotId, pauseKey, state, { now });
    }

    async function resolveOwnedPlans() {
      const plans = new Set();
      if (planId) plans.add(planId);
      if (!coverageId) return [...plans];
      try {
        const coverage = await clients.coverage.get(coverageId);
        const cityPlans = coverage?.city_data?.plans || coverage?.cityData?.plans || {};
        for (const id of Object.values(cityPlans)) {
          if (id) plans.add(id);
        }
        return [...plans];
      } catch (error) {
        return null;
      }
    }

    function classifyWorker(worker, ownedPlans) {
      if (!worker) return 'unverified';
      if (worker.planId) {
        return ownedPlans.includes(worker.planId) ? 'owned' : 'foreign';
      }
      if (worker.active) return 'unverified';
      return 'idle';
    }

    async function noteOwnershipIssue(reason, worker) {
      if (state.ownershipAnomalyRecorded) return;
      state.ownershipAnomalyRecorded = true;
      await repository.addAnomaly(copilot.copilotId, {
        stage: 'coverage',
        code: 'WORKER_OWNERSHIP_UNVERIFIED',
        message: 'Maps Worker ownership cannot be reconciled without explicit release confirmation',
        details: {
          leaseId: lease.leaseId,
          reason,
          workerPlanId: worker?.planId || null,
          workerActive: Boolean(worker?.active)
        },
        now
      });
    }

    async function readWorkerStatus() {
      try {
        return { worker: await clients.mapsWorker.status() };
      } catch (error) {
        return { worker: null, error };
      }
    }

    if (!state.initiated) {
      const pauseReason = copilot.userPaused
        ? 'user_pause'
        : copilot.cancelRequested
          ? 'user_cancel'
          : (lease.releaseReason || copilot.pauseReason || 'paused');
      state = {
        initiated: true,
        initiatedAt: now,
        pauseReason,
        releaseReason: lease.releaseReason || null,
        workerPauseRequested: false,
        workerReleased: false,
        coveragePaused: false,
        workerReleaseConfirmedAt: null
      };
      if (coverageId && !coverageDone) {
        try {
          await clients.coverage.pause(coverageId);
          state.coveragePaused = true;
        } catch (error) {
          if (!(error instanceof DependencyError && error.httpStatusCode === 409)) throw error;
        }
      }
      // Before M05 exists, M08 still owns the in-flight M03 plan.
      // Once city coverage exists, M05 owns its zone plans.
      if (planId && (!copilot.city || !coverageId) && !coverageDone) {
        try {
          await clients.planner.pausePlan(planId);
        } catch (error) {
          if (!(error instanceof DependencyError && error.httpStatusCode === 409)) throw error;
        }
      }
      if (lease.releaseReason !== 'round_robin_quantum_expired' ||
          ['quota_reached', 'time_budget_exhausted'].includes(copilot.completionReason)) {
        await releaseActiveJobs(copilot.copilotId, now);
      }
      await setWorkState(copilot.copilotId, {
        needsResume: true,
        coveragePaused: state.coveragePaused,
        pauseInitiatedAt: now
      }, now);
      await repository.recordEvent(copilot.copilotId, 'copilot.cooperative_pause_started', {
        message: 'Requested cooperative pause and checkpoint preservation',
        details: { leaseId: lease.leaseId, coveragePaused: state.coveragePaused }, now
      });
      await savePauseState();
    } else {
      // Re-confirm worker ownership and release on every attempt. Persisted
      // checkpoints never allow the slot to be freed without M04 confirmation.
      state = { ...state, workerReleased: false };
      if (['quota_reached', 'time_budget_exhausted'].includes(copilot.completionReason)) {
        await releaseActiveJobs(copilot.copilotId, now);
      }
    }

    const ownedPlans = await resolveOwnedPlans();
    if (ownedPlans === null) {
      state.workerReleased = false;
      await savePauseState();
      return { status: 'pending', reason: 'coverage_ownership_unavailable' };
    }

    let workerResult = await readWorkerStatus();
    let worker = workerResult.worker;
    if (!worker) {
      state.workerReleased = false;
      await savePauseState();
      return { status: 'pending', reason: 'worker_status_unavailable' };
    }

    let ownership = classifyWorker(worker, ownedPlans);
    if (ownership === 'foreign' || ownership === 'unverified') {
      const orphanOwnerId = (ownership === 'foreign' && worker.planId && !ownedPlans.includes(worker.planId))
        ? await repository.orphanedScheduledPlan?.(worker.planId, {
          excludeCopilotId: copilot.copilotId,
          now
        })
        : null;
      if (orphanOwnerId) {
        const action = (worker.active && worker.status !== 'paused') ? 'pause' : 'release';
        logger?.info?.({
          copilotId: copilot.copilotId,
          leaseId: lease.leaseId,
          workerPlanId: worker.planId,
          workerStatus: worker.status || null,
          workerActive: Boolean(worker.active),
          orphanOwnerCopilotId: orphanOwnerId,
          action
        }, 'Releasing genuinely orphaned scheduled Maps Worker plan');
        try {
          if (action === 'pause') {
            await clients.mapsWorker.pause();
          } else {
            await clients.mapsWorker.release(worker.planId);
          }
        } catch (error) {
          if (error instanceof DependencyError && error.httpStatusCode === 409 &&
              error.dependsOnCode === 'WORKER_NOT_ACTIVE') {
            // Concurrent completion/release; next tick confirms idle state.
          } else if (error instanceof DependencyError && error.httpStatusCode === 409 &&
              error.dependsOnCode === 'PLAN_MISMATCH') {
            await noteOwnershipIssue('orphan_release_plan_mismatch', worker);
            state.workerReleased = false;
            await savePauseState();
            return { status: 'pending', reason: 'worker_plan_mismatch', workerStatus: worker.status || null };
          } else {
            throw error;
          }
        }
        state.workerReleased = false;
        await savePauseState();
        return { status: 'pending', reason: 'orphaned_scheduled_worker_releasing' };
      }
      logger?.warn?.({
        copilotId: copilot.copilotId,
        leaseId: lease.leaseId,
        ownership,
        workerPlanId: worker.planId || null,
        workerStatus: worker.status || null,
        workerActive: Boolean(worker.active),
        ownedPlans
      }, 'Maps Worker ownership could not be verified for cooperative release');
      await noteOwnershipIssue(ownership, worker);
      state.workerReleased = false;
      await savePauseState();
      return {
        status: 'pending',
        reason: ownership === 'foreign' ? 'worker_plan_foreign' : 'worker_ownership_unverified',
        workerStatus: worker.status || null
      };
    }

    if (ownership === 'owned' && worker.active && state.workerPauseRequested !== true &&
        worker.status !== 'paused' &&
        !['paused', 'interrupted'].includes(worker.currentExecution?.status)) {
      try {
        await clients.mapsWorker.pause();
        state.workerPauseRequested = true;
      } catch (error) {
        if (!(error instanceof DependencyError && error.httpStatusCode === 409 &&
              error.dependsOnCode === 'WORKER_NOT_ACTIVE')) {
          state.workerReleased = false;
          await savePauseState();
          return { status: 'pending', reason: 'worker_pause_unavailable' };
        }
      }
      workerResult = await readWorkerStatus();
      worker = workerResult.worker;
      if (!worker) {
        state.workerReleased = false;
        await savePauseState();
        return { status: 'pending', reason: 'worker_status_unavailable' };
      }
      ownership = classifyWorker(worker, ownedPlans);
      if (ownership === 'foreign' || ownership === 'unverified') {
        await noteOwnershipIssue(ownership, worker);
        state.workerReleased = false;
        await savePauseState();
        return {
          status: 'pending',
          reason: ownership === 'foreign' ? 'worker_plan_foreign' : 'worker_ownership_unverified',
          workerStatus: worker.status || null
        };
      }
    }

    if (ownership === 'idle') {
      state.workerReleased = true;
      state.workerReleaseConfirmedAt = now;
      await savePauseState();
    } else {
      const paused = worker.status === 'paused' ||
        ['paused', 'interrupted'].includes(worker.currentExecution?.status);
      const canRelease = !worker.active || paused;
      if (!canRelease) {
        const elapsed = now.getTime() - toDate(state.initiatedAt, now).getTime();
        state.workerReleased = false;
        await savePauseState();
        if (elapsed >= config.preemptionConfirmationTimeoutMs) {
          // The scheduler records the timeout and keeps this releasing lease
          // (and therefore its worker slot) owned until release is confirmed.
          return { status: 'pending', reason: 'timeout_elapsed', workerStatus: worker.status };
        }
        return { status: 'pending', reason: 'waiting_for_worker_pause', workerStatus: worker.status };
      }
      let releaseFailed = false;
      try {
        await clients.mapsWorker.release(worker.planId || planId);
      } catch (error) {
        if (error instanceof DependencyError && error.httpStatusCode === 409 &&
            error.dependsOnCode === 'WORKER_NOT_ACTIVE') {
          // Confirmation below decides whether the release was actually safe.
        } else if (error instanceof DependencyError && error.httpStatusCode === 409 &&
            error.dependsOnCode === 'PLAN_MISMATCH') {
          await noteOwnershipIssue('release_plan_mismatch', worker);
          state.workerReleased = false;
          await savePauseState();
          return { status: 'pending', reason: 'worker_plan_mismatch' };
        } else {
          releaseFailed = true;
        }
      }
      if (releaseFailed) {
        state.workerReleased = false;
        await savePauseState();
        return { status: 'pending', reason: 'worker_release_unavailable' };
      }
      const confirmedResult = await readWorkerStatus();
      if (!confirmedResult.worker) {
        state.workerReleased = false;
        await savePauseState();
        return { status: 'pending', reason: 'worker_status_unavailable' };
      }
      const confirmed = confirmedResult.worker;
      if (!confirmed.active && !confirmed.planId) {
        state.workerReleased = true;
        state.workerReleaseConfirmedAt = now;
        await savePauseState();
      } else {
        const confirmedOwnership = classifyWorker(confirmed, ownedPlans);
        if (confirmedOwnership === 'foreign' || confirmedOwnership === 'unverified') {
          await noteOwnershipIssue(confirmedOwnership, confirmed);
        }
        if (confirmed.status !== 'paused') state.workerPauseRequested = false;
        state.workerReleased = false;
        await savePauseState();
        return {
          status: 'pending',
          reason: confirmedOwnership === 'foreign'
            ? 'worker_plan_foreign'
            : 'worker_release_unconfirmed',
          workerStatus: confirmed.status || null
        };
      }
    }

    if (!state.workerReleased) {
      return { status: 'pending', reason: 'worker_release_unconfirmed' };
    }

    const releaseReason = lease.releaseReason || '';
    const isFailedRelease = releaseReason.startsWith('stage_failed_worker_release:');
    const isBlockedRelease = releaseReason.startsWith('stage_blocked_worker_release:');
    const isRetryRelease = releaseReason.startsWith('stage_retry_worker_release:');
    const target = copilot.cancelRequested
      ? 'cancelled'
      : copilot.userPaused
        ? 'paused'
        : isFailedRelease
          ? 'failed'
          : isBlockedRelease
            ? 'blocked'
            : isRetryRelease
              ? 'retrying'
              : 'paused';
    const userPaused = Boolean(copilot.userPaused);
    const reason = ['quota_reached', 'time_budget_exhausted'].includes(copilot.completionReason)
      ? copilot.completionReason
      : userPaused
        ? 'user_pause'
        : copilot.cancelRequested
          ? 'user_cancel'
          : (state.pauseReason || lease.releaseReason || copilot.pauseReason || 'paused');
    const successfulStop = ['quota_reached', 'time_budget_exhausted'].includes(reason);
    const effectiveTarget = successfulStop ? 'completed' : target;
    const result = await repository.finalizeLease({
      leaseId: lease.leaseId,
      state: 'released',
      copilotStatus: effectiveTarget,
      reason,
      completionType: successfulStop ? (reason === 'quota_reached' ? 'external' : 'natural') : null,
      completionReason: successfulStop
        ? reason
        : (effectiveTarget === 'cancelled'
          ? 'cancelled_by_request'
          : (effectiveTarget === 'failed' ? 'stage_failed' : null)),
      enqueue: !successfulStop && ((effectiveTarget === 'paused' && !userPaused) || effectiveTarget === 'retrying'),
      patch: {
        userPaused: successfulStop ? false : userPaused,
        pauseReason: effectiveTarget === 'paused' ? reason : null
      },
      details: {
        workerReleased: true,
        workerReleaseConfirmedAt: state.workerReleaseConfirmedAt || now,
        planId,
        coverageId,
        cooperativePauseState: state
      },
      eventType: effectiveTarget === 'completed'
        ? 'copilot.completed'
        : target === 'cancelled'
        ? 'copilot.cancelled'
        : target === 'failed'
          ? 'copilot.failed'
          : target === 'blocked'
            ? 'copilot.blocked'
            : target === 'retrying'
              ? 'copilot.retrying'
              : 'copilot.paused',
      outboxType: effectiveTarget === 'completed'
        ? 'copilot.completed'
        : target === 'failed' || target === 'blocked' || target === 'retrying'
          ? `copilot.${target}`
          : 'copilot.schedule',
      now
    });
    await repository.setCheckpoint(copilot.copilotId, pauseKey, {
      ...state, finalizedAt: now, target: effectiveTarget
    }, { now });
    return {
      status: 'finalized',
      target: effectiveTarget,
      lease: result?.lease || null,
      copilot: result?.copilot || null,
      alreadyFinalized: Boolean(result?.alreadyFinalized)
    };
  }

  // -------------------------------------------------------------------------
  // Completion and top-level advance
  // -------------------------------------------------------------------------

  async function pauseExternalWork(copilot, nowInput) {
    const now = nowDate(nowInput);
    const stages = stageMap(await repository.getStages(copilot.copilotId));
    const planId = stages.search_plan?.externalId || stages.search_plan?.checkpoint?.planId;
    const coverageId = stages.coverage?.checkpoint?.coverageMode === 'm05'
      ? (stages.coverage.externalId || stages.coverage.checkpoint.coverageId) : null;
    const stops = [releaseActiveJobs(copilot.copilotId, now)];
    if (coverageId && !isStageDone(stages.coverage)) stops.push(clients.coverage.pause(coverageId));
    if (planId && !isStageDone(stages.coverage)) stops.push(clients.planner.pausePlan(planId));
    stops.push((async () => {
      const plans = new Set(planId ? [planId] : []);
      if (coverageId) {
        const coverage = await clients.coverage.get(coverageId);
        for (const id of Object.values(coverage.city_data?.plans || coverage.cityData?.plans || {})) if (id) plans.add(id);
      }
      const scopedStops = [];
      if (plans.size && clients.mapsWorker.pauseDetails) scopedStops.push(clients.mapsWorker.pauseDetails([...plans]));
      scopedStops.push((async () => {
        const worker = await clients.mapsWorker.status();
        if (plans.has(worker.planId)) {
          if (worker.active) await clients.mapsWorker.pause();
          await clients.mapsWorker.release(worker.planId);
        }
      })());
      const scopedResults = await Promise.allSettled(scopedStops);
      const failure = scopedResults.find(result => result.status === 'rejected');
      if (failure) throw failure.reason;
    })());
    // Attempt every stop even if another downstream service is unavailable.
    const results = await Promise.allSettled(stops);
    const failures = results.filter(result => result.status === 'rejected');
    await setWorkState(copilot.copilotId, { needsResume: true, pauseRequestedAt: now }, now);
    if (failures.length) {
      logger?.warn?.({
        copilotId: copilot.copilotId,
        planId,
        coverageId,
        stopCount: stops.length,
        failureCount: failures.length,
        err: failures[0].reason?.message || String(failures[0].reason)
      }, 'One or more external pause stops failed; needsResume checkpoint preserved');
      throw failures[0].reason;
    }
    logger?.info?.({
      copilotId: copilot.copilotId,
      planId,
      coverageId,
      stopCount: stops.length,
      decision: 'external_pause_confirmed'
    }, 'External pause stops confirmed and checkpoints preserved');
  }

  async function stopExternalWork(copilot, nowInput) {
    const now = nowDate(nowInput);
    const stages = stageMap(await repository.getStages(copilot.copilotId));
    const planId = stages.search_plan?.externalId || stages.search_plan?.checkpoint?.planId || null;
    const coverageId = stages.coverage?.checkpoint?.coverageMode === 'm05'
      ? (stages.coverage?.externalId || stages.coverage?.checkpoint?.coverageId)
      : null;
    if (coverageId && !isStageDone(stages.coverage)) {
      try {
        await clients.coverage.pause(coverageId);
      } catch (error) {
        if (!(error instanceof DependencyError && error.httpStatusCode === 409)) throw error;
      }
    }
    if (planId && !isStageDone(stages.coverage)) {
      try {
        await clients.planner.pausePlan(planId);
      } catch (error) {
        if (!(error instanceof DependencyError && error.httpStatusCode === 409)) throw error;
      }
    }
    if (planId && !isStageDone(stages.coverage) && !(copilot.city && !coverageId)) {
      const ownedPlans = new Set([planId]);
      if (coverageId) {
        try {
          const coverage = await clients.coverage.get(coverageId);
          for (const id of Object.values(coverage?.city_data?.plans || coverage?.cityData?.plans || {})) {
            if (id) ownedPlans.add(id);
          }
        } catch {
          // Keep planId as minimum known scope when coverage metadata is unavailable.
        }
      }
      try {
        const worker = await clients.mapsWorker.status();
        if (worker.planId && ownedPlans.has(worker.planId)) {
          if (worker.active) await clients.mapsWorker.pause();
          await clients.mapsWorker.release(worker.planId);
        } else if (worker.planId) {
          logger?.info?.({
            copilotId: copilot.copilotId,
            requestedPlanId: planId,
            workerPlanId: worker.planId
          }, 'Skipping Maps Worker stop because active plan belongs to another Copilot');
        }
      } catch (error) {
        if (!(error instanceof DependencyError && error.httpStatusCode === 409 &&
            error.dependsOnCode === 'WORKER_NOT_ACTIVE')) {
          throw error;
        }
      }
    }
    await releaseActiveJobs(copilot.copilotId, now);
    await setWorkState(copilot.copilotId, {
      needsResume: false,
      cancelledAt: now
    }, now);
    return { planId, coverageId };
  }

  async function completionStatus(copilotId) {
    const stages = stageMap(await repository.getStages(copilotId));
    const allStagesDone = STAGES.every((name) => isStageDone(stages[name]));
    const activeExternalJobs = await repository.countNonTerminalExternalJobs(copilotId);
    const activeRetries = await repository.listActiveRetries(copilotId);
    const activeBlocking = await repository.listActiveBlockingConditions(copilotId);
    return {
      safe: allStagesDone && activeExternalJobs === 0 && activeRetries.length === 0 && activeBlocking.length === 0,
      allStagesDone,
      activeExternalJobs,
      activeRetries: activeRetries.length,
      activeBlockingConditions: activeBlocking.length
    };
  }

  async function advance({ copilotId, leaseId, enrichmentOnly = false, now: nowInput }) {
    const now = nowDate(nowInput);
    let copilot = await repository.getCopilot(copilotId);
    if (!copilot) return { status: 'missing' };
    if (['completed', 'failed', 'cancelled'].includes(copilot.status)) {
      return { status: 'terminal', copilot };
    }
    if (copilot.userPaused || copilot.cancelRequested || copilot.status === 'pausing' || (copilot.status === 'paused' && !enrichmentOnly)) return { status: 'paused' };
    const stages = stageMap(await repository.getStages(copilotId));
    if (!enrichmentOnly) {
      try { await performResume(copilot, stages, now); }
      catch (error) { if (error.code === 'COPILOT_PAUSED') return { status: 'paused' }; throw error; }
    }

    const freshStages = stageMap(await repository.getStages(copilotId));

    if (enrichmentOnly && !isStageDone(freshStages.search_plan)) return { status: 'waiting' };
    const geographic = enrichmentOnly ? { status: 'done' } : await runStage(copilotId, 'geographic', now, () =>
      advanceGeographic(copilot, freshStages.geographic, now)
    );
    if (geographic.status !== 'done' && geographic.status !== 'continue') {
      if (leaseId && !enrichmentOnly && repository.markLeasePreparing) {
        await repository.markLeasePreparing({ leaseId, stage: 'geographic', now });
      }
      if (geographic.status === 'active') return { status: 'running' };
      return geographic;
    }

    const planStage = enrichmentOnly ? { status: 'done' } : await runStage(copilotId, 'search_plan', now, () =>
      advanceSearchPlan(copilot, freshStages.search_plan, now)
    );
    if (planStage.status !== 'done' && planStage.status !== 'continue') {
      if (leaseId && !enrichmentOnly && repository.markLeasePreparing) {
        await repository.markLeasePreparing({ leaseId, stage: 'search_plan', now });
      }
      if (planStage.status === 'active') return { status: 'running' };
      return planStage;
    }
    freshStages.search_plan = planStage.stage || freshStages.search_plan;

    const coverage = enrichmentOnly ? { status: 'active', stage: freshStages.coverage } : await runStage(copilotId, 'coverage', now, () =>
      advanceCoverage(copilot, freshStages.coverage, freshStages, now)
    );
    if (['retry', 'blocked', 'failed', 'paused'].includes(coverage.status)) {
      return coverage;
    }
    freshStages.coverage = coverage.stage || freshStages.coverage;
    const coverageDone = coverage.status === 'done' || isStageDone(freshStages.coverage);
    const coverageMetrics = freshStages.coverage?.metrics || {};
    const coverageCheckpoint = freshStages.coverage?.checkpoint || {};
    const coverageId = coverageCheckpoint.coverageMode === 'm05'
      ? (freshStages.coverage?.externalId || coverageCheckpoint.coverageId || null)
      : null;
    const planId = freshStages.search_plan?.externalId ||
      freshStages.search_plan?.checkpoint?.planId || null;
    const inputCount = copilot.city
      ? Number(coverageCheckpoint.coverageMetrics?.businesses ??
        coverageMetrics.businesses ?? 0)
      : Number(coverageMetrics.completedJobs ?? 0);

    let detailPlanIds = [planId].filter(Boolean);
    if (coverageCheckpoint.coverageMode === 'm05' && coverageId) {
      const detailCoverage = await clients.coverage.get(coverageId);
      detailPlanIds = [...new Set(Object.values(detailCoverage.city_data?.plans ||
        detailCoverage.cityData?.plans || {}).filter(Boolean))];
    }
    if (leaseId && !enrichmentOnly && repository.markLeaseExecutionStarted) {
      const worker = await clients.mapsWorker.status();
      if (worker.active && worker.currentExecutionId && detailPlanIds.includes(worker.planId)) {
        const startedLease = await repository.markLeaseExecutionStarted({ leaseId,
          quantumMs: config.quantumMs, now });
        if (startedLease) logger?.info?.({
          copilotId,
          parentSchedulingGroup: copilot.completionConditions?.schedulingGroup || copilotId,
          leaseId,
          planId: worker.planId,
          executionId: worker.currentExecutionId,
          preparationStartedAt: startedLease.resources?.preparationStartedAt || startedLease.acquiredAt,
          preparationDurationMs: startedLease.resources?.preparationDurationMs ?? 0,
          executionStartedAt: startedLease.resources?.executionStartedAt || null,
          quantumBudgetMs: startedLease.resources?.quantumBudgetMs ?? config.quantumMs,
          remainingQuantumMs: startedLease.resources?.remainingQuantumMs ?? config.quantumMs,
          quantumStartedAt: startedLease.quantumStartedAt,
          quantumExpiresAt: startedLease.quantumExpiresAt
        }, 'Maps execution started; parent discovery quantum began');
      } else if (repository.markLeasePreparing) {
        await repository.markLeasePreparing({ leaseId, stage: 'worker_startup', now });
      }
    }
    const detailMetrics = [];
    for (const detailPlanId of detailPlanIds) {
      detailMetrics.push(await clients.mapsWorker.detailMetrics(detailPlanId));
    }
    const detailCompleted = detailMetrics.reduce((sum, item) => sum + Number(item.completed || 0), 0);
    const detailOutstanding = detailMetrics.reduce((sum, item) => sum + Number(item.pending || 0) +
      Number(item.running || 0) + Number(item.retrying || 0), 0);
    const detailBlocked = detailMetrics.reduce((sum, item) => sum + Number(item.blocked || 0), 0);
    const detailFailed = detailMetrics.reduce((sum, item) => sum + Number(item.failed || 0), 0);
    if (detailBlocked) {
      return markStageBlocked(copilotId, 'deduplication', {
        code: 'DETAIL_TASKS_BLOCKED',
        message: 'M04 detail tasks are blocked by the provider',
        details: { blocked: detailBlocked, failed: detailFailed }, now
      });
    }

    if (detailFailed) {
      const previous = (await repository.getCheckpoint(copilotId, 'detail_failures'))?.cursor || {};
      if (previous.failed !== detailFailed) {
        await repository.addAnomaly(copilotId, { stage: 'deduplication', code: 'DETAIL_TASKS_FAILED',
          message: 'M04 detail tasks failed; continuing with persisted business data',
          details: { failed: detailFailed, planIds: detailPlanIds }, now });
        await repository.setCheckpoint(copilotId, 'detail_failures', { failed: detailFailed }, { now });
      }
    }

    const dedupContext = {
      inputCount,
      detailCompleted,
      detailOutstanding,
      detailFailed,
      executionTerminal: coverageDone,
      coverageId,
      planId
    };
    const dedup = await runStage(copilotId, 'deduplication', now, () =>
      advanceDeduplication(copilot, freshStages.deduplication, dedupContext, now)
    );
    if (['retry', 'blocked', 'failed', 'paused'].includes(dedup.status)) {
      return dedup;
    }
    freshStages.deduplication = dedup.stage || freshStages.deduplication;
    const dedupFinalized = dedup.status === 'done' || isStageDone(freshStages.deduplication);
    const dedupCompletedWaves = Number(
      freshStages.deduplication?.checkpoint?.completedWaves || 0
    );

    const extractionContext = {
      coverageId,
      dedupCompletedWaves,
      dedupFinalized
    };
    const extraction = await runStage(copilotId, 'extraction', now, () =>
      advanceExtraction(copilot, freshStages.extraction, extractionContext, now)
    );
    if (['retry', 'blocked', 'failed', 'paused'].includes(extraction.status)) {
      return extraction;
    }
    freshStages.extraction = extraction.stage || freshStages.extraction;

    const completion = await completionStatus(copilotId);
    if (completion.safe) {
      const hasAnomalyStages = STAGES.some((name) =>
        freshStages[name]?.status === 'completed_with_anomalies'
      );
      const allowAnomalies = copilot.completionConditions?.allowCompletionWithAnomalies !== false;
      if (!allowAnomalies && hasAnomalyStages) {
        return markStageBlocked(copilotId, 'extraction', {
          code: 'COMPLETION_CONDITIONS_UNMET',
          message: 'Stages completed with anomalies but completionConditions disallow completion with anomalies.',
          details: { anomalies: await repository.listAnomalies(copilotId, { limit: 100, offset: 0 }) },
          now
        });
      }
      const external = Boolean(copilot.externalCompletionRequested);
      return {
        status: 'completed',
        completionType: external ? 'external' : 'natural',
        completionReason: external ? 'external_completion_drained' : 'coverage_exhausted',
        completion
      };
    }
    return { status: 'running', completion };
  }

  async function releaseDiscovery(copilot, lease, now, completion = null) {
    const stages = stageMap(await repository.getStages(copilot.copilotId));
    if (!isStageDone(stages.coverage)) return false;
    let worker;
    try {
      worker = await clients.mapsWorker.status();
    } catch (error) {
      return false;
    }
    if (!worker || worker.active) return false;
    let ownedPlans = [stages.search_plan?.externalId || stages.search_plan?.checkpoint?.planId].filter(Boolean);
    if (stages.coverage.checkpoint?.coverageMode === 'm05') {
      try {
        const coverage = await clients.coverage.get(
          stages.coverage.externalId || stages.coverage.checkpoint.coverageId
        );
        ownedPlans = [...new Set(Object.values(
          coverage?.city_data?.plans || coverage?.cityData?.plans || {}
        ).filter(Boolean))];
      } catch (error) {
        return false;
      }
    }
    if (worker.planId) {
      if (!ownedPlans.includes(worker.planId)) {
        await repository.addAnomaly(copilot.copilotId, { stage: 'coverage', code: 'DISCOVERY_RELEASE_OWNERSHIP_UNVERIFIED',
          message: 'Cannot release a worker assigned to an unrelated plan', details: { planId: worker.planId }, now });
        return false;
      }
      try {
        await clients.mapsWorker.release(worker.planId);
      } catch (error) {
        if (error instanceof DependencyError && error.httpStatusCode === 409 &&
            error.dependsOnCode === 'PLAN_MISMATCH') {
          await repository.addAnomaly(copilot.copilotId, {
            stage: 'coverage', code: 'DISCOVERY_RELEASE_OWNERSHIP_UNVERIFIED',
            message: 'Maps Worker plan changed while releasing discovery ownership',
            details: { planId: worker.planId }, now
          });
        }
        return false;
      }
    }
    let confirmed;
    try {
      confirmed = await clients.mapsWorker.status();
    } catch (error) {
      return false;
    }
    if (!confirmed || confirmed.active || confirmed.planId) return false;
    await setWorkState(copilot.copilotId, { discoveryReleased: true, discoveryReleasedAt: now }, now);
    await repository.finalizeLease({ leaseId: lease.leaseId, state: 'released', copilotStatus: completion ? 'completed' : copilot.status,
      completionType: completion?.completionType || null, completionReason: completion?.completionReason || null,
      enqueue: false, reason: 'discovery_completed', eventType: completion ? 'copilot.completed' : 'copilot.discovery_released',
      details: { workerReleaseConfirmed: true }, now });
    return true;
  }

  async function recoverRunningWithoutLease(copilot, now) {
    const stages = stageMap(await repository.getStages(copilot.copilotId));
    const work = await getWorkState(copilot.copilotId);
    if (!work.needsResume) {
      await setWorkState(copilot.copilotId, { needsResume: true }, now);
    }
    return { planId: stages.search_plan?.externalId || null, stages };
  }

  function stageOrder() {
    return [...STAGES];
  }

  return {
    advance,
    releaseDiscovery,
    handleReleasing,
    stopExternalWork,
    pauseExternalWork,
    completionStatus,
    operationKey,
    stageOrder,
    getWorkState,
    setWorkState,
    pauseActiveJobForStage,
    resumeActiveJobForStage,
    refreshBusinessMembers,
    refreshLeadMembers,
    performResume
  };
}

module.exports = { createPipeline, isStageDone, serializeError, classifyError };
