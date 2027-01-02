'use strict';

const { randomUUID } = require('node:crypto');
const { createSystemClock } = require('./clock');
const { createClients } = require('./clients');
const { createResourceManager } = require('./resources');
const { createScheduler } = require('./scheduler');
const { createCheckpointManager } = require('./checkpoints');
const { createPipeline } = require('./pipeline');
const { createRecovery } = require('./recovery');
const { createMessaging } = require('./messaging');
const { normalizeCountry: normalizeCountryCode } = require('../../src/country');
const { ROUTING_KEYS, TERMINAL_STATUSES } = require('./constants');
const {
  AppError,
  ValidationError,
  NotFoundError,
  ConflictError,
  DependencyError
} = require('./errors');

const LEADER_NAME = 'copilot-scheduler';

function nowDate(value) {
  const date = value instanceof Date ? value : new Date(value);
  return Number.isFinite(date.getTime()) ? date : new Date();
}

function normalizeCountry(value) {
  if (typeof value !== 'string') return value;
  try {
    return normalizeCountryCode(value);
  } catch (error) {
    throw new ValidationError(error.message);
  }
}

function normalizeOptionalText(value) {
  if (value === undefined || value === null) return value;
  const trimmed = String(value).trim();
  return trimmed ? trimmed : null;
}

function createService({
  repository,
  clients = null,
  config,
  clock = createSystemClock(),
  logger = null,
  resourceProvider = undefined,
  messaging = null,
  amqp = null
}) {
  const ownerId = config.ownerId;
  const resolvedClients = clients || createClients({ config, logger });
  const resourceManager = createResourceManager({ config, resourceProvider });
  const pipelineBusy = new Set();
  const checkpoints = createCheckpointManager({ repository });
  const pipeline = createPipeline({
    repository,
    clients: resolvedClients,
    config,
    clock,
    checkpoints,
    logger
  });
  const scheduler = createScheduler({
    repository,
    resourceManager,
    config,
    clock,
    ownerId,
    logger,
    isCopilotBusy: copilotId => pipelineBusy.has(copilotId),
    reserveCopilot: copilotId => {
      if (pipelineBusy.has(copilotId)) return false;
      pipelineBusy.add(copilotId);
      return true;
    },
    releaseCopilot: copilotId => pipelineBusy.delete(copilotId)
  });
  const recovery = createRecovery({ repository, config, clock, pipeline, logger });

  const stats = {
    running: false,
    ticks: 0,
    lastTickAt: null,
    lastTickDurationMs: null,
    lastTickReason: null,
    lastError: null,
    lastSummary: null,
    messages: 0,
    startedAt: null,
    stoppedAt: null,
    lastMessagingAttemptAt: null
  };

  let timer = null;
  let heartbeatTimer = null;
  let enrichmentTimer = null;
  let heartbeatInFlight = null;
  let enrichmentInFlight = null;
  let tickInFlight = null;
  let stopped = true;
  let enrichmentStopping = false;

  const messagingClient = messaging || createMessaging({
    config,
    repository,
    clock,
    logger,
    amqp,
    onDisconnect: () => {
      logger?.warn?.('RabbitMQ connection lost; the service will reconnect on the next tick');
    }
  });

  function requireMessaging() {
    return messagingClient;
  }

  async function ensureMessaging(now) {
    const client = requireMessaging();
    if (!client.isEnabled() || client.status?.().connected) return;
    const lastAttempt = stats.lastMessagingAttemptAt
      ? new Date(stats.lastMessagingAttemptAt).getTime()
      : null;
    const nowMs = nowDate(now).getTime();
    if (lastAttempt !== null && nowMs - lastAttempt < config.rabbitmqReconnectMs) return;
    stats.lastMessagingAttemptAt = nowDate(now).toISOString();
    try {
      await client.connect();
      await client.startConsumer(async (envelope) => {
        stats.messages += 1;
        await tick({ now: clock.now(), reason: `message:${envelope.eventType}` });
      });
      logger?.info?.('RabbitMQ messaging connected and consuming');
    } catch (error) {
      stats.lastError = error?.message || String(error);
      logger?.warn?.({ err: error }, 'RabbitMQ connection failed; will retry');
    }
  }

  async function applyEnrichmentResult(copilot, result, now) {
    const current = await repository.getCopilot(copilot.copilotId);
    if (!current || current.userPaused || current.cancelRequested ||
        ['pausing', 'paused', 'cancelled'].includes(current.status) ||
        result.status === 'paused') {
      return;
    }
    if (result.status === 'completed') {
      await repository.transitionCopilot(copilot.copilotId, 'completed', {
        reason: result.completionReason, patch: { completionType: result.completionType,
          completionReason: result.completionReason, finishedAt: now, lastError: null, retryAfter: null },
        eventType: 'copilot.completed', now });
      await repository.removeFromQueue(copilot.copilotId);
    } else if (result.status === 'retry') {
      const failureNow = clock.now();
      const retryAfter = new Date(Math.max(
        result.retry?.nextAttemptAt ? nowDate(result.retry.nextAttemptAt).getTime() : 0,
        failureNow.getTime() + config.retryBaseMs
      ));
      await repository.transitionCopilot(copilot.copilotId, 'retrying', {
        reason: 'enrichment_retry', patch: { retryAfter, lastError: result.error || null },
        eventType: 'copilot.retrying', now: failureNow });
    } else if (['failed', 'blocked'].includes(result.status)) {
      await repository.transitionCopilot(copilot.copilotId, result.status, {
        reason: result.code || result.error?.code || 'enrichment_failed',
        patch: { lastError: result.error || { code: result.code, message: result.message },
          retryAfter: null, ...(result.status === 'failed' ? { finishedAt: now } : {
            blockingReason: { code: result.code, message: result.message, stage: result.stage } }) },
        eventType: `copilot.${result.status}`, now });
      await repository.removeFromQueue(copilot.copilotId);
    } else if (copilot.status === 'retrying' ||
        (['queued', 'paused', 'waiting_for_resources', 'waiting_for_dependencies'].includes(copilot.status) &&
          ['completed', 'completed_with_anomalies'].includes((await repository.getStage(copilot.copilotId, 'coverage'))?.status))) {
      await repository.transitionCopilot(copilot.copilotId, 'running', {
        reason: 'enrichment_resumed', patch: { retryAfter: null, pauseReason: null }, now });
    }
  }

  async function processLease(lease, now, summary) {
    if (pipelineBusy.has(lease.copilotId)) return;
    pipelineBusy.add(lease.copilotId);
    try {
      await processLeaseUnlocked(lease, now, summary);
    } finally {
      pipelineBusy.delete(lease.copilotId);
    }
  }

  async function processLeaseUnlocked(lease, now, summary) {
    const copilot = await repository.getCopilot(lease.copilotId);
    if (!copilot) return;

    if (lease.state === 'releasing') {
      const shared = repository.getDependencyBackoff &&
        await repository.getDependencyBackoff('email-extractor');
      const activeExtraction = shared &&
        await repository.hasActiveExternalJob(lease.copilotId, 'extraction');
      if (shared && activeExtraction) {
        const due = new Date(shared.next_probe_at).getTime() <= now.getTime();
        const claimed = due && await repository.claimDependencyProbe('email-extractor', now,
          config.requestTimeoutMs || 30000);
        if (!claimed) {
          summary.leases.push({ leaseId: lease.leaseId, copilotId: lease.copilotId,
            state: 'releasing', result: 'dependency_backoff', nextAttemptAt: shared.next_probe_at });
          return;
        }
        try {
          await resolvedClients.extractor.health();
          await repository.clearDependencyBackoff('email-extractor');
        } catch (error) {
          const nextProbeAt = new Date(clock.now().getTime() + config.retryMaxDelayMs);
          await repository.deferDependency('email-extractor', nextProbeAt,
            { code: error.code, message: error.message }, clock.now());
          summary.leases.push({ leaseId: lease.leaseId, copilotId: lease.copilotId,
            state: 'releasing', result: 'dependency_backoff', nextAttemptAt: nextProbeAt });
          return;
        }
      }
      try {
        const result = await pipeline.handleReleasing(copilot, lease, now);
        summary.leases.push({
          leaseId: lease.leaseId,
          copilotId: lease.copilotId,
          state: 'releasing',
          result: result?.status || 'pending',
          reason: result?.reason || null,
          target: result?.target || null
        });
        logger?.info?.({ leaseId: lease.leaseId, copilotId: lease.copilotId,
          result: result?.status || 'pending', reason: result?.reason || null },
        'Cooperative release reconciliation completed');
        if (result?.status === 'finalized' && !result.alreadyFinalized) {
          await repository.incrementCounter('leases_released', 1, { now });
        }
      } catch (error) {
        if (error instanceof DependencyError && error.service === 'email-extractor' &&
            error.retryable && [408, 429, 502, 503, 504].includes(Number(error.httpStatusCode))) {
          const nextProbeAt = new Date(clock.now().getTime() + config.retryMaxDelayMs);
          await repository.deferDependency('email-extractor', nextProbeAt,
            { code: error.code, message: error.message }, clock.now());
        }
        stats.lastError = error?.message || String(error);
        logger?.warn?.({ err: error, leaseId: lease.leaseId, copilotId: lease.copilotId },
          'Cooperative release is not complete yet');
        await repository.incrementCounter('releasing_errors', 1, { now }).catch(() => {});
        summary.leases.push({
          leaseId: lease.leaseId,
          copilotId: lease.copilotId,
          state: 'releasing',
          result: 'error',
          error: error?.message || String(error)
        });
      }
      return;
    }

    if (lease.state !== 'active') return;
    if (copilot.status === 'pausing' || copilot.status === 'paused' || copilot.cancelRequested) {
      return;
    }
    if (TERMINAL_STATUSES.has(copilot.status)) return;

    let result;
    try {
      result = await pipeline.advance({
        copilotId: lease.copilotId,
        leaseId: lease.leaseId,
        now
      });
    } catch (error) {
      stats.lastError = error?.message || String(error);
      const dependencyCode = error?.dependsOnCode || error?.code || null;
      if (dependencyCode === 'WORKER_BUSY' || dependencyCode === 'WORKER_ALREADY_ACTIVE') {
        logger?.warn?.({ err: error, leaseId: lease.leaseId, copilotId: lease.copilotId },
          'Maps Worker ownership conflict during resume; quarantining lease for reconciliation');
        const marked = await repository.markLeaseReleasing({
          leaseId: lease.leaseId,
          ownerId,
          reason: 'worker_ownership_reconciliation',
          details: { dependencyCode, workerConflict: true },
          now
        }).catch(() => null);
        await repository.addAnomaly(lease.copilotId, {
          code: 'WORKER_OWNERSHIP_CONFLICT',
          message: error?.message || String(error),
          details: {
            leaseId: lease.leaseId,
            dependencyCode,
            service: error?.service || null,
            statusCode: error?.httpStatusCode || error?.statusCode || null
          },
          now
        }).catch(() => {});
        await repository.incrementCounter('worker_ownership_conflicts', 1, { now }).catch(() => {});
        summary.leases.push({
          leaseId: lease.leaseId,
          copilotId: lease.copilotId,
          state: marked?.lease?.state || 'releasing',
          result: 'ownership_reconciliation_required',
          error: error?.message || String(error)
        });
        return;
      }
      logger?.error?.({ err: error, leaseId: lease.leaseId, copilotId: lease.copilotId },
        'Pipeline advance failed outside stage isolation');
      await repository.addAnomaly(lease.copilotId, {
        code: dependencyCode || 'PIPELINE_ADVANCE_ERROR',
        message: error?.message || String(error),
        details: {
          leaseId: lease.leaseId,
          service: error?.service || null,
          statusCode: error?.httpStatusCode || error?.statusCode || null
        },
        now
      }).catch(() => {});
      await repository.incrementCounter('pipeline_errors', 1, { now }).catch(() => {});
      summary.leases.push({
        leaseId: lease.leaseId,
        copilotId: lease.copilotId,
        state: 'active',
        result: 'error',
        error: error?.message || String(error)
      });
      return;
    }

    if (result && ['running', 'active', 'retry', 'blocked', 'failed'].includes(result.status)) {
      if (await pipeline.releaseDiscovery(copilot, lease, now)) {
        await applyEnrichmentResult(copilot, result, now);
        summary.leases.push({ leaseId: lease.leaseId, copilotId: lease.copilotId,
          state: 'released', result: 'discovery_completed' });
        return;
      }
    }

    if (!result || result.status === 'running' || result.status === 'active') {
      summary.leases.push({
        leaseId: lease.leaseId,
        copilotId: lease.copilotId,
        state: 'active',
        result: result?.status || 'running'
      });
      return;
    }

    const afterAdvance = await repository.getCopilot(copilot.copilotId);
    if (afterAdvance?.userPaused || afterAdvance?.cancelRequested || result.status === 'paused') return;

    if (result.status === 'dependency_wait' && result.stage === 'geographic') {
      const retryAt = new Date(result.retryAt);
      if (!Number.isFinite(retryAt.getTime())) {
        throw new Error('Geographic quota wait returned an invalid retry timestamp');
      }
      const finalized = await repository.finalizeLease({
        leaseId: lease.leaseId,
        state: 'released',
        copilotStatus: 'waiting_for_dependencies',
        reason: 'geographic_quota_wait',
        enqueue: true,
        patch: {
          retryAfter: retryAt,
          lastError: null,
          blockingReason: null,
          pauseReason: null
        },
        details: {
          stage: 'geographic',
          geographicJobId: result.geographicJobId,
          reason: result.reason,
          period: result.period,
          providerCode: result.providerCode,
          retryAt
        },
        eventType: 'copilot.geographic_quota_wait',
        outboxType: 'copilot.schedule',
        now
      });
      summary.leases.push({
        leaseId: lease.leaseId,
        copilotId: copilot.copilotId,
        state: finalized?.lease?.state || 'released',
        result: 'geographic_quota_wait',
        geographicJobId: result.geographicJobId,
        retryAt
      });
      return;
    }

    if (result.status === 'completed') {
      const released = await pipeline.releaseDiscovery(copilot, lease, now, result);
      summary.leases.push({ leaseId: lease.leaseId, copilotId: lease.copilotId,
        state: released ? 'released' : 'active', result: released ? 'completed' : 'waiting_for_worker_release' });
      return;
    }

    async function workerMayStillBeOwned() {
      const coverageStage = await repository.getStage(copilot.copilotId, 'coverage');
      if (['completed', 'completed_with_anomalies'].includes(coverageStage?.status)) return false;
      const planId = (await repository.getStage(copilot.copilotId, 'search_plan'))?.externalId || null;
      if (!planId && !coverageStage?.externalId) return false;
      try {
        const worker = await clients.mapsWorker.status();
        return Boolean(worker && (worker.active || worker.planId));
      } catch {
        // Cannot verify M04 is idle; keep slot quarantined in releasing state.
        return true;
      }
    }

    if (result.status === 'failed') {
      const error = result.error || {
        code: result.code || 'STAGE_FAILED',
        message: result.message || `Stage ${result.stage || 'pipeline'} failed`
      };
      if (await workerMayStillBeOwned()) {
        await repository.markLeaseReleasing({
          leaseId: lease.leaseId,
          ownerId,
          reason: `stage_failed_worker_release:${result.stage || 'unknown'}`,
          patch: { lastError: error, retryAfter: null },
          details: { stage: result.stage || null, error },
          now: clock.now()
        });
        summary.leases.push({ leaseId: lease.leaseId, copilotId: lease.copilotId, state: 'releasing', result: 'waiting_for_worker_release' });
        return;
      }
      await repository.finalizeLease({
        leaseId: lease.leaseId,
        state: 'released',
        copilotStatus: 'failed',
        completionReason: 'stage_failed',
        reason: result.message || error.code || 'stage_failed',
        patch: {
          lastError: error,
          blockingReason: null,
          retryAfter: null
        },
        details: { stage: result.stage || null, error },
        eventType: 'copilot.failed',
        outboxType: 'copilot.failed',
        now
      });
      await repository.clearBlockingConditions(lease.copilotId, { now }).catch(() => {});
      await repository.incrementCounter('copilots_failed', 1, { now });
      summary.leases.push({
        leaseId: lease.leaseId,
        copilotId: lease.copilotId,
        state: 'released',
        result: 'failed',
        stage: result.stage || null
      });
      return;
    }

    if (result.status === 'blocked') {
      const blockingReason = {
        code: result.code || 'STAGE_BLOCKED',
        message: result.message || `Stage ${result.stage || 'pipeline'} is blocked`,
        stage: result.stage || null,
        details: result.details || {}
      };
      if (await workerMayStillBeOwned()) {
        await repository.markLeaseReleasing({
          leaseId: lease.leaseId,
          ownerId,
          reason: `stage_blocked_worker_release:${blockingReason.code}`,
          patch: { blockingReason, lastError: { code: blockingReason.code, message: blockingReason.message }, retryAfter: null },
          details: { stage: result.stage || null, code: blockingReason.code },
          now: clock.now()
        });
        summary.leases.push({ leaseId: lease.leaseId, copilotId: lease.copilotId, state: 'releasing', result: 'waiting_for_worker_release' });
        return;
      }
      await repository.finalizeLease({
        leaseId: lease.leaseId,
        state: 'released',
        copilotStatus: 'blocked',
        reason: blockingReason.code,
        patch: {
          blockingReason,
          lastError: { code: blockingReason.code, message: blockingReason.message },
          retryAfter: null
        },
        details: { stage: result.stage || null, code: blockingReason.code },
        eventType: 'copilot.blocked',
        outboxType: 'copilot.blocked',
        now
      });
      await repository.incrementCounter('copilots_blocked', 1, { now });
      summary.leases.push({
        leaseId: lease.leaseId,
        copilotId: lease.copilotId,
        state: 'released',
        result: 'blocked',
        stage: result.stage || null,
        code: blockingReason.code
      });
      return;
    }

    if (result.status === 'retry') {
      const failureNow = clock.now();
      const nextAttemptAt = result.retry?.nextAttemptAt
        ? new Date(Math.max(nowDate(result.retry.nextAttemptAt).getTime(), failureNow.getTime() + config.retryBaseMs))
        : new Date(failureNow.getTime() + config.retryBaseMs);
      const error = result.error || {
        code: 'RETRY_SCHEDULED',
        message: result.message || `Stage ${result.stage || 'pipeline'} scheduled for retry`
      };
      if (await workerMayStillBeOwned()) {
        await repository.markLeaseReleasing({
          leaseId: lease.leaseId,
          ownerId,
          reason: `stage_retry_worker_release:${result.stage || 'unknown'}`,
          patch: { retryAfter: nextAttemptAt, lastError: error, blockingReason: null },
          details: { stage: result.stage || null, nextAttemptAt },
          now: failureNow
        });
        summary.leases.push({ leaseId: lease.leaseId, copilotId: lease.copilotId, state: 'releasing', result: 'waiting_for_worker_release' });
        return;
      }
      await repository.finalizeLease({
        leaseId: lease.leaseId,
        state: 'released',
        copilotStatus: 'retrying',
        reason: `stage_retry_scheduled:${result.stage || 'unknown'}`,
        patch: {
          retryAfter: nextAttemptAt,
          lastError: error,
          blockingReason: null
        },
        details: {
          stage: result.stage || null,
          attemptCount: result.retry?.attemptCount ?? null,
          maxAttempts: result.retry?.maxAttempts ?? config.maxRetries,
          nextAttemptAt
        },
        eventType: 'copilot.retrying',
        outboxType: 'copilot.retrying',
        now: failureNow
      });
      // Keep the Copilot in the persistent queue so its fairness position is
      // preserved across restarts. The scheduler skips it until retryAfter.
      await repository.enqueueCopilot(lease.copilotId, { now });
      await repository.incrementCounter('retries_scheduled', 1, { now });
      summary.leases.push({
        leaseId: lease.leaseId,
        copilotId: lease.copilotId,
        state: 'released',
        result: 'retrying',
        stage: result.stage || null,
        nextAttemptAt
      });
      return;
    }

    summary.leases.push({
      leaseId: lease.leaseId,
      copilotId: lease.copilotId,
      state: lease.state,
      result: result.status || 'unknown'
    });
  }

  async function doTick(nowInput, reason) {
    const now = nowDate(nowInput);
    const startedMs = Date.now();
    const summary = {
      at: now,
      reason,
      leader: false,
      recovered: null,
      outbox: null,
      actions: [],
      leases: [],
      messaging: null
    };

    if (!stopped) {
      await ensureMessaging(now);
    }

    // Acquisition/renewal/expiry recovery runs inside the scheduler tick.
    const sched = await scheduler.tick(now);
    summary.leader = Boolean(sched.leader);
    summary.actions = sched.actions || [];
    if (!sched.leader) {
      summary.durationMs = Date.now() - startedMs;
      stats.ticks += 1;
      stats.lastTickAt = now;
      stats.lastTickDurationMs = summary.durationMs;
      stats.lastTickReason = reason;
      stats.lastSummary = summary;
      return summary;
    }

    if (repository.listActiveScrapeGroups && repository.observeActiveScrapeGroups) {
      const activeGroups = await repository.listActiveScrapeGroups(now);
      summary.scrapeBudget = await repository.observeActiveScrapeGroups(activeGroups, {
        now,
        ownerId,
        budgetMs: config.activeScrapeBudgetMs || 90 * 60000,
        maxGapMs: Math.max((config.pollIntervalMs || 2000) * 3,
          (config.leaseRenewIntervalMs || 10000) * 2)
      });
      for (const due of await repository.listDueScrapeBudgetCompletions(now)) {
        try {
          const result = await completeCopilot(due.copilotId, { reason: 'time_budget_exhausted' });
          await repository.clearScrapeBudgetCompletionRetry(due.schedulingGroup, now);
          logger?.info?.({ copilotId: due.copilotId, schedulingGroup: due.schedulingGroup,
            consumedMs: due.consumedMs, budgetMs: due.budgetMs, status: result.status },
          'Active scraping budget reached; cooperative completion requested');
        } catch (error) {
          await repository.deferScrapeBudgetCompletion(due.schedulingGroup, {
            now, baseMs: config.retryBaseMs, maxMs: config.retryMaxDelayMs
          });
          logger?.warn?.({ err: error, copilotId: due.copilotId,
            schedulingGroup: due.schedulingGroup }, 'Active scraping budget completion deferred');
        }
      }
    }

    summary.recovered = await recovery.reconcile({ now, skipCopilots: pipelineBusy });

    const leases = await repository.listActiveLeases();
    // Confirm cooperative releases first so a paused/releasing lease can
    // release its slot before any new work is scheduled on the next tick.
    // The authorized leader must reconcile quarantined releases even when
    // they were created by a previous scheduler instance.
    for (const lease of leases.filter((item) => item.state === 'releasing')) {
      await processLease(lease, now, summary);
    }
    const activeAfterRelease = await repository.listActiveLeases();
    for (const lease of activeAfterRelease) {
      if (lease.ownerId !== ownerId || lease.state !== 'active') continue;
      await processLease(lease, now, summary);
    }

    if (messagingClient.isEnabled() && messagingClient.status().connected) {
      try {
        summary.outbox = await messagingClient.relayOutbox({ limit: 100 });
      } catch (error) {
        stats.lastError = error?.message || String(error);
        logger?.warn?.({ err: error }, 'Outbox relay failed; events remain persisted');
        summary.outbox = { skipped: false, error: error?.message || String(error) };
      }
    } else {
      summary.outbox = { skipped: true, reason: 'messaging_not_connected', published: 0 };
    }

    summary.durationMs = Date.now() - startedMs;
    summary.messaging = messagingClient.status();
    stats.ticks += 1;
    stats.lastTickAt = now;
    stats.lastTickDurationMs = summary.durationMs;
    stats.lastTickReason = reason;
    stats.lastSummary = summary;
    if (summary.recovered?.recoveredRunning || summary.recovered?.recoveredPausing ||
        summary.recovered?.requeued || summary.leases.length || summary.outbox?.published) {
      logger?.info?.({
        recovered: summary.recovered,
        leases: summary.leases,
        outbox: summary.outbox,
        actions: summary.actions.length
      }, 'Copilot scheduler tick completed');
    }
    return summary;
  }

  async function doEnrichment(now) {
    // Enrichment follows persisted membership, independently of Maps slot ownership.
    if (!stopped && !await scheduler.isLeader(now)) return;
    let enrichmentOffset = 0;
    for (;;) {
      if (enrichmentStopping) break;
      if (!stopped && !await scheduler.isLeader(clock.now())) break;
      const page = await repository.listCopilots({ limit: 100, offset: enrichmentOffset });
      for (const copilot of page.items) {
        if (enrichmentStopping) break;
        if (copilot.userPaused || copilot.cancelRequested || pipelineBusy.has(copilot.copilotId)) continue;
        if (!['queued', 'running', 'paused', 'draining', 'retrying', 'waiting_for_resources', 'waiting_for_dependencies'].includes(copilot.status)) continue;
        if (copilot.status === 'paused' && copilot.blockingReason) continue;
        if (copilot.retryAfter && new Date(copilot.retryAfter).getTime() > now.getTime()) continue;
        pipelineBusy.add(copilot.copilotId);
        try {
          if ((await repository.listActiveLeases()).some(l => l.copilotId === copilot.copilotId)) continue;
          const result = await pipeline.advance({ copilotId: copilot.copilotId, enrichmentOnly: true, now });
          if (!stopped && !await scheduler.isLeader(clock.now())) break;
          await applyEnrichmentResult(copilot, result, now);
        } finally {
          pipelineBusy.delete(copilot.copilotId);
        }
      }
      enrichmentOffset += page.items.length;
      if (!page.items.length || enrichmentOffset >= page.total) break;
    }
  }

  function enrich({ now = clock.now() } = {}) {
    if (enrichmentInFlight) return enrichmentInFlight;
    enrichmentInFlight = (async () => {
      try { await doEnrichment(nowDate(now)); }
      catch (error) {
        stats.lastError = error?.message || String(error);
        logger?.error?.({ err: error }, 'Enrichment cycle failed');
        throw error;
      } finally { enrichmentInFlight = null; }
    })();
    return enrichmentInFlight;
  }

  async function tick({ now = clock.now(), reason = 'poll' } = {}) {
    if (tickInFlight) return tickInFlight;
    tickInFlight = (async () => {
      try {
        return await doTick(now, reason);
      } catch (error) {
        stats.lastError = error?.message || String(error);
        logger?.error?.({ err: error, reason }, 'Scheduler tick failed');
        throw error;
      } finally {
        tickInFlight = null;
      }
    })();
    return tickInFlight;
  }

  function heartbeat() {
    if (heartbeatInFlight) return heartbeatInFlight;
    heartbeatInFlight = (async () => {
      try {
        const now = clock.now();
        return { at: now, ...(await scheduler.heartbeat(now)) };
      } catch (error) {
        logger?.warn?.({ err: error }, 'Scheduler heartbeat failed');
        throw error;
      } finally {
        heartbeatInFlight = null;
      }
    })();
    return heartbeatInFlight;
  }

  async function start() {
    if (!stopped) return { started: false };
    stopped = false;
    enrichmentStopping = false;
    stats.running = true;
    stats.startedAt = clock.now();
    const now = nowDate(clock.now());
    await ensureMessaging(now);
    timer = setInterval(() => {
      tick({ reason: 'poll' }).catch(() => {});
    }, config.pollIntervalMs);
    timer.unref?.();
    heartbeatTimer = setInterval(() => {
      if (stopped) return;
      heartbeat().catch(() => {});
    }, config.leaseRenewIntervalMs);
    heartbeatTimer.unref?.();
    enrichmentTimer = setInterval(() => {
      if (!stopped) enrich().catch(() => {});
    }, config.pollIntervalMs);
    enrichmentTimer.unref?.();
    tick({ now: clock.now(), reason: 'startup' }).catch(() => {});
    enrich().catch(() => {});
    return { started: true };
  }

  async function stop() {
    if (stopped) return;
    stopped = true;
    enrichmentStopping = true;
    stats.running = false;
    stats.stoppedAt = clock.now();
    if (timer) clearInterval(timer);
    timer = null;
    if (heartbeatTimer) clearInterval(heartbeatTimer);
    heartbeatTimer = null;
    if (enrichmentTimer) clearInterval(enrichmentTimer);
    enrichmentTimer = null;
    try {
      if (heartbeatInFlight) await heartbeatInFlight.catch(() => {});
    } catch { /* ignore */ }
    try {
      if (tickInFlight) await tickInFlight.catch(() => {});
    } catch { /* ignore */ }
    try {
      if (enrichmentInFlight) await enrichmentInFlight.catch(() => {});
    } catch { /* ignore */ }
    try { await requireMessaging().close?.(); } catch { /* ignore */ }
    try { await repository.releaseLeadership(LEADER_NAME, ownerId); } catch { /* ignore */ }
  }

  async function kick(reason = 'api') {
    return tick({ now: clock.now(), reason }).catch((error) => {
      logger?.warn?.({ err: error }, 'Request-triggered scheduler tick failed');
      return null;
    });
  }

  // -------------------------------------------------------------------------
  // Copilot API operations
  // -------------------------------------------------------------------------

  async function requireCopilot(copilotId) {
    const copilot = await repository.getCopilot(copilotId);
    if (!copilot) {
      throw new NotFoundError(`Copilot ${copilotId} was not found`, 'COPILOT_NOT_FOUND');
    }
    return copilot;
  }

  async function getQueuePosition(copilotId) {
    const queue = await repository.getQueue();
    const entry = queue.find((item) => item.copilotId === copilotId);
    return entry ? entry.position : null;
  }

  async function registerCopilot({
    copilotId = null, idempotencyKey = null, name = null, country, city = null,
    keyword, completionConditions = {}
  } = {}) {
    const normalizedCountry = normalizeCountry(country);
    if (typeof normalizedCountry !== 'string' || !/^[A-Z]{2}$/.test(normalizedCountry)) {
      throw new ValidationError('country must be a two-letter country code');
    }
    const normalizedKeyword = typeof keyword === 'string' ? keyword.trim() : '';
    if (!normalizedKeyword) throw new ValidationError('keyword is required');
    const normalizedCity = normalizeOptionalText(city);
    if (city !== null && city !== undefined && !normalizedCity) {
      throw new ValidationError('city must not be blank when provided');
    }
    const key = idempotencyKey ? String(idempotencyKey).trim().slice(0, 200) : null;
    if (key) {
      const existing = await repository.getCopilotByIdempotencyKey(key);
      if (existing) return { ...existing, created: false };
    }
    const id = copilotId ? String(copilotId).trim().slice(0, 200) : randomUUID();
    if (!id) throw new ValidationError('copilotId must not be empty');
    const conditions = { ...(completionConditions || {}) };
    if (conditions.includeSocial === undefined) conditions.includeSocial = config.includeSocial;
    const now = clock.now();
    let result;
    try {
      result = await repository.createCopilot({
        copilotId: id,
        idempotencyKey: key,
        name: normalizeOptionalText(name),
        country: normalizedCountry,
        city: normalizedCity,
        keyword: normalizedKeyword,
        completionConditions: conditions,
        now
      });
    } catch (error) {
      if (error?.code === '23505' && key) {
        const existing = await repository.getCopilotByIdempotencyKey(key);
        if (existing) return { ...existing, created: false };
      }
      throw error;
    }
    return { ...result.copilot, created: result.created };
  }

  async function listCopilots({ status = null, country = null, city = null, keyword = null, limit = 100, offset = 0 } = {}) {
    if (status && typeof status !== 'string') throw new ValidationError('status must be a string');
    const page = await repository.listCopilots({
      status,
      country: country ? normalizeCountry(country) : null,
      city,
      keyword,
      limit,
      offset
    });
    const nextOffset = offset + page.items.length < page.total
      ? offset + page.items.length
      : null;
    return { total: page.total, limit, offset, items: page.items, nextOffset };
  }

  async function getCopilotDetail(copilotId) {
    const copilot = await requireCopilot(copilotId);
    const [stages, activeLease, completion, workState, queuePosition, businesses, leads] = await Promise.all([
      repository.getStages(copilotId),
      repository.getActiveLeaseForCopilot(copilotId),
      pipeline.completionStatus(copilotId),
      pipeline.getWorkState(copilotId),
      getQueuePosition(copilotId),
      repository.countBusinessMembers(copilotId),
      repository.countLeadMembers(copilotId)
    ]);
    return {
      ...copilot,
      stages,
      queuePosition,
      activeLease,
      completion,
      workState,
      counts: {
        businesses,
        leadMembers: leads
      }
    };
  }

  async function updateCopilot(copilotId, body = {}) {
    const copilot = await requireCopilot(copilotId);
    if (TERMINAL_STATUSES.has(copilot.status)) {
      throw new ConflictError(
        `Copilot in status ${copilot.status} cannot be updated`,
        'INVALID_COPILOT_STATE'
      );
    }
    const patch = {};
    if (body.name !== undefined) patch.name = normalizeOptionalText(body.name);
    if (body.keyword !== undefined) {
      if (['running', 'pausing', 'draining'].includes(copilot.status)) {
        throw new ConflictError(
          'keyword cannot be changed while the Copilot is active',
          'COPILOT_ACTIVE'
        );
      }
      const keyword = String(body.keyword).trim();
      if (!keyword) throw new ValidationError('keyword must not be empty');
      patch.keyword = keyword;
    }
    if (body.completionConditions !== undefined) {
      if (['running', 'pausing', 'draining'].includes(copilot.status)) {
        throw new ConflictError(
          'completionConditions cannot be changed while the Copilot is active',
          'COPILOT_ACTIVE'
        );
      }
      patch.completionConditions = {
        ...(copilot.completionConditions || {}),
        ...(body.completionConditions || {})
      };
    }
    if (!Object.keys(patch).length) {
      throw new ValidationError('No updatable fields were provided');
    }
    const now = clock.now();
    const updated = await repository.updateCopilot(copilotId, patch, { now });
    await repository.recordEvent(copilotId, 'copilot.updated', {
      message: 'Copilot configuration updated',
      details: { fields: Object.keys(patch) },
      now
    });
    await repository.recordOutboxEvent({
      eventType: 'copilot.updated',
      routingKey: ROUTING_KEYS.reconcile,
      aggregateId: copilotId,
      copilotId,
      payload: { copilotId, fields: Object.keys(patch) },
      now
    });
    return updated;
  }

  async function deleteCopilot(copilotId) {
    const copilot = await requireCopilot(copilotId);
    if (!TERMINAL_STATUSES.has(copilot.status)) {
      throw new ConflictError(
        'Only completed, failed, or cancelled Copilots can be deleted',
        'COPILOT_NOT_TERMINAL'
      );
    }
    const deleted = await repository.deleteCopilot(copilotId);
    return { copilotId, deleted };
  }

  async function getCopilotProgress(copilotId) {
    const copilot = await requireCopilot(copilotId);
    const [stages, completion, workState, queuePosition, activeLease, businesses, leads, scrapeBudget] = await Promise.all([
      repository.getStages(copilotId),
      pipeline.completionStatus(copilotId),
      pipeline.getWorkState(copilotId),
      getQueuePosition(copilotId),
      repository.getActiveLeaseForCopilot(copilotId),
      repository.countBusinessMembers(copilotId),
      repository.countLeadMembers(copilotId),
      repository.getScrapeBudgetForCopilot?.(copilotId) || null
    ]);
    return {
      copilotId,
      status: copilot.status,
      completionType: copilot.completionType,
      completionReason: copilot.completionReason,
      externalCompletionRequested: copilot.externalCompletionRequested,
      cumulativeDiscoveryMs: copilot.cumulativeDiscoveryMs,
      activeScrapeBudget: scrapeBudget,
      queuePosition,
      activeLease,
      workState,
      completion,
      stages,
      counts: {
        businesses,
        leadMembers: leads
      },
      startedAt: copilot.startedAt,
      finishedAt: copilot.finishedAt,
      updatedAt: copilot.updatedAt
    };
  }

  async function getCopilotMetrics(copilotId) {
    const copilot = await requireCopilot(copilotId);
    const [
      stages, activeLease, completion, retries, blockingConditions,
      businesses, leads, anomalies, events, externalJobCounts,
      activeExternalJobs, transitionCount
    ] = await Promise.all([
      repository.getStages(copilotId),
      repository.getActiveLeaseForCopilot(copilotId),
      pipeline.completionStatus(copilotId),
      repository.listActiveRetries(copilotId),
      repository.listActiveBlockingConditions(copilotId),
      repository.countBusinessMembers(copilotId),
      repository.countLeadMembers(copilotId),
      repository.countCopilotAnomalies(copilotId),
      repository.countCopilotEvents(copilotId),
      repository.getCopilotStatusCounts(copilotId),
      repository.countNonTerminalExternalJobs(copilotId),
      repository.listTransitions(copilotId, { limit: 1, offset: 0 })
    ]);
    const stageMetrics = {};
    for (const stage of stages) stageMetrics[stage.stage] = stage.metrics || {};
    return {
      copilotId,
      status: copilot.status,
      cumulativeDiscoveryMs: copilot.cumulativeDiscoveryMs,
      currentWindowStartedAt: copilot.currentWindowStartedAt,
      retryAfter: copilot.retryAfter,
      completionType: copilot.completionType,
      completionReason: copilot.completionReason,
      activeLease,
      completion,
      stageMetrics,
      members: {
        businesses,
        leads
      },
      externalJobs: {
        total: Number(externalJobCounts?.external_jobs || 0),
        active: Number(activeExternalJobs || 0)
      },
      retries,
      blockingConditions,
      retriesActive: retries.filter((item) => item.status !== 'exhausted').length,
      retriesExhausted: retries.filter((item) => item.status === 'exhausted').length,
      anomalies,
      events,
      transitions: transitionCount.total
    };
  }

  async function listCopilotLeads(copilotId, { limit = 100, offset = 0, afterEmailId = null, order = null } = {}) {
    await requireCopilot(copilotId);
    const page = await repository.listLeadMembers(copilotId, { limit, offset, afterEmailId, order });
    const keyset = order === 'email_id';
    const last = page.items[page.items.length - 1];
    return {
      copilotId,
      total: page.total,
      limit,
      offset: keyset ? 0 : offset,
      items: page.items,
      nextOffset: keyset ? null : (offset + page.items.length < page.total ? offset + page.items.length : null),
      nextAfterEmailId: keyset && last ? last.emailId : null
    };
  }

  async function getCopilotLeadRevision(copilotId) {
    await requireCopilot(copilotId);
    return { copilotId, revision: await repository.getLeadMemberRevision(copilotId) };
  }

  async function listCopilotBusinesses(copilotId, { limit = 100, offset = 0 } = {}) {
    await requireCopilot(copilotId);
    const page = await repository.listBusinessMembers(copilotId, { limit, offset });
    return {
      copilotId,
      total: page.total,
      limit,
      offset,
      items: page.items,
      nextOffset: offset + page.items.length < page.total ? offset + page.items.length : null
    };
  }

  async function listCopilotEvents(copilotId, { limit = 100, offset = 0 } = {}) {
    await requireCopilot(copilotId);
    const page = await repository.listEvents(copilotId, { limit, offset });
    return {
      copilotId,
      total: page.total,
      limit,
      offset,
      items: page.items,
      nextOffset: offset + page.items.length < page.total ? offset + page.items.length : null
    };
  }

  async function listCopilotAnomalies(copilotId, { limit = 100, offset = 0 } = {}) {
    await requireCopilot(copilotId);
    const page = await repository.listAnomalies(copilotId, { limit, offset });
    return {
      copilotId,
      total: page.total,
      limit,
      offset,
      items: page.items,
      nextOffset: offset + page.items.length < page.total ? offset + page.items.length : null
    };
  }

  async function listCopilotStages(copilotId) {
    const copilot = await requireCopilot(copilotId);
    const stages = await repository.getStages(copilotId);
    return {
      copilotId,
      status: copilot.status,
      stages
    };
  }

  async function listCopilotTransitions(copilotId, { limit = 100, offset = 0 } = {}) {
    await requireCopilot(copilotId);
    const page = await repository.listTransitions(copilotId, { limit, offset });
    return {
      copilotId,
      total: page.total,
      limit,
      offset,
      items: page.items,
      nextOffset: offset + page.items.length < page.total ? offset + page.items.length : null
    };
  }

  async function pauseCopilot(copilotId) {
    const copilot = await requireCopilot(copilotId);
    if (TERMINAL_STATUSES.has(copilot.status)) {
      throw new ConflictError(
        `Copilot in status ${copilot.status} cannot be paused`,
        'INVALID_COPILOT_STATE'
      );
    }
    if (copilot.status === 'pausing') {
      const now = clock.now();
      const updated = await repository.updateCopilot(copilotId, {
        userPaused: true,
        pauseReason: 'user_pause'
      }, { now });
      logger?.info?.({ copilotId, status: updated?.status || 'pausing', decision: 'pause_idempotent_while_pausing' },
        'Pause request updated existing pausing Copilot');
      await pipeline.pauseExternalWork(updated || copilot, now);
      return { ...(updated || copilot), accepted: true };
    }
    if (copilot.status === 'paused' && copilot.userPaused) {
      await repository.removeFromQueue(copilotId);
      await pipeline.pauseExternalWork(copilot, clock.now());
      return { ...copilot, accepted: true };
    }
    const now = clock.now();
    const lease = await repository.getActiveLeaseForCopilot(copilotId);
    if (lease) {
      if (lease.state === 'releasing') {
        const updated = await repository.updateCopilot(copilotId, {
          userPaused: true,
          pauseReason: 'user_pause'
        }, { now });
        await repository.recordEvent(copilotId, 'copilot.pause_requested', {
          message: 'Pause requested while cooperative release was already in progress',
          details: { leaseId: lease.leaseId },
          now
        });
        await pipeline.pauseExternalWork(updated, now);
        return { ...updated, accepted: true, leaseId: lease.leaseId };
      }
      const marked = await repository.markLeaseReleasing({
        leaseId: lease.leaseId,
        reason: 'user_pause',
        patch: { userPaused: true, cancelRequested: false },
        details: { requestedBy: 'api' },
        now
      });
      const updated = marked?.copilot || await requireCopilot(copilotId);
      await pipeline.pauseExternalWork(updated, now);
      return { ...updated, accepted: true, leaseId: lease.leaseId };
    }
    await repository.clearBlockingConditions(copilotId, { now });
    const updated = await repository.transitionCopilot(copilotId, 'paused', {
      reason: 'user_pause',
      details: { userPaused: true },
      patch: {
        userPaused: true,
        pauseReason: 'user_pause',
        retryAfter: null,
        blockingReason: null
      },
      eventType: 'copilot.paused',
      eventMessage: 'Copilot paused by user',
      outboxType: 'copilot.paused',
      routingKey: ROUTING_KEYS.scheduler,
      now
    });
    await repository.removeFromQueue(copilotId);
    await pipeline.pauseExternalWork(updated, now);
    await repository.incrementCounter('copilots_paused', 1, { now });
    return { ...updated, accepted: true };
  }

  async function resumeCopilot(copilotId) {
    const copilot = await requireCopilot(copilotId);
    const now = clock.now();
    if (TERMINAL_STATUSES.has(copilot.status)) {
      throw new ConflictError(
        `Copilot in status ${copilot.status} cannot be resumed`,
        'INVALID_COPILOT_STATE'
      );
    }
    if (copilot.status === 'pausing') {
      throw new ConflictError(
        'Copilot is still pausing; wait for the cooperative release to finish',
        'PAUSE_IN_PROGRESS'
      );
    }
    const geographic = await repository.getStage(copilotId, 'geographic');
    const quotaWait = geographic?.checkpoint?.quotaWait;
    const quotaRetryAt = quotaWait?.retryAt ? new Date(quotaWait.retryAt) : null;
    if (quotaRetryAt && Number.isFinite(quotaRetryAt.getTime()) &&
        quotaRetryAt.getTime() > now.getTime()) {
      const waiting = copilot.status === 'waiting_for_dependencies' && !copilot.userPaused
        ? copilot
        : await repository.transitionCopilot(copilotId, 'waiting_for_dependencies', {
          reason: 'geographic_quota_wait',
          details: {
            geographicJobId: geographic.checkpoint.geographicJobId,
            retryAt: quotaRetryAt
          },
          patch: {
            userPaused: false,
            pauseReason: null,
            blockingReason: null,
            retryAfter: quotaRetryAt
          },
          eventType: 'copilot.geographic_quota_wait_restored',
          now
        });
      await repository.enqueueCopilot(copilotId, { now });
      return { ...(waiting || copilot), accepted: true };
    }
    if (['queued', 'running', 'draining'].includes(copilot.status) && !copilot.userPaused) {
      return { ...copilot, accepted: true };
    }
    if (!['paused', 'blocked', 'retrying', 'waiting_for_resources',
      'waiting_for_dependencies', 'queued', 'draining'].includes(copilot.status)) {
      throw new ConflictError(
        `Copilot in status ${copilot.status} cannot be resumed`,
        'INVALID_COPILOT_STATE'
      );
    }
    await repository.clearBlockingConditions(copilotId, { now });
    await pipeline.setWorkState(copilotId, {
      needsResume: true,
      resumedAt: now
    }, now);
    const updated = await repository.transitionCopilot(copilotId, 'queued', {
      reason: 'user_resume',
      details: { previousStatus: copilot.status },
      patch: {
        userPaused: false,
        pauseReason: null,
        blockingReason: null,
        retryAfter: null
      },
      eventType: 'copilot.resumed',
      eventMessage: 'Copilot resumed and appended to the scheduling queue',
      outboxType: 'copilot.resumed',
      routingKey: ROUTING_KEYS.scheduler,
      now
    });
    await repository.enqueueCopilot(copilotId, { now });
    await repository.incrementCounter('copilots_resumed', 1, { now });
    logger?.info?.({
      copilotId, previousStatus: copilot.status, status: updated?.status || 'queued',
      decision: 'resume_confirmed'
    }, 'Copilot resumed and re-enqueued from persisted checkpoints');
    return { ...updated, accepted: true };
  }

  async function cancelCopilot(copilotId) {
    const copilot = await requireCopilot(copilotId);
    if (copilot.status === 'cancelled') {
      return { ...copilot, accepted: true };
    }
    if (TERMINAL_STATUSES.has(copilot.status)) {
      throw new ConflictError(
        `Copilot in status ${copilot.status} cannot be cancelled`,
        'INVALID_COPILOT_STATE'
      );
    }
    const now = clock.now();
    const lease = await repository.getActiveLeaseForCopilot(copilotId);
    if (lease) {
      if (lease.state === 'active') {
        const marked = await repository.markLeaseReleasing({
          leaseId: lease.leaseId,
          reason: 'user_cancel',
          patch: { cancelRequested: true, userPaused: false },
          details: { requestedBy: 'api' },
          now
        });
        const updated = marked?.copilot || await requireCopilot(copilotId);
        return { ...updated, accepted: true, leaseId: lease.leaseId };
      }
      // Already releasing (pausing): flip cancelRequested so handleReleasing
      // finalizes the lease as cancelled once the worker confirms the pause.
      const updated = await repository.updateCopilot(copilotId, {
        cancelRequested: true,
        userPaused: false,
        pauseReason: copilot.pauseReason || 'user_cancel'
      }, { now });
      await repository.recordEvent(copilotId, 'copilot.cancel_requested', {
        message: 'Cancel requested while cooperative release was already in progress',
        details: { leaseId: lease.leaseId },
        now
      });
      return { ...updated, accepted: true, leaseId: lease.leaseId };
    }

    await pipeline.stopExternalWork(copilot, now);
    await repository.clearBlockingConditions(copilotId, { now });
    const updated = await repository.transitionCopilot(copilotId, 'cancelled', {
      reason: 'user_cancel',
      details: { previousStatus: copilot.status },
      patch: {
        cancelRequested: true,
        userPaused: false,
        pauseReason: null,
        blockingReason: null,
        retryAfter: null,
        finishedAt: now,
        completionReason: 'cancelled_by_request'
      },
      eventType: 'copilot.cancelled',
      eventMessage: 'Copilot cancelled by user',
      outboxType: 'copilot.cancelled',
      routingKey: ROUTING_KEYS.scheduler,
      now
    });
    await repository.removeFromQueue(copilotId);
    await repository.markStageExternalJobsTerminal(copilotId, 'deduplication', 'cancelled', { now })
      .catch(() => {});
    await repository.markStageExternalJobsTerminal(copilotId, 'extraction', 'cancelled', { now })
      .catch(() => {});
    await repository.incrementCounter('copilots_cancelled', 1, { now });
    return { ...updated, accepted: true };
  }

  async function completeCopilot(copilotId, { reason = null } = {}) {
    if (reason !== null && (typeof reason !== 'string' || !reason.trim() || reason.length > 120)) {
      throw new ValidationError('completion reason must be a non-empty string of at most 120 characters');
    }
    const copilot = await requireCopilot(copilotId);
    if (copilot.status === 'completed') {
      return { ...copilot, accepted: true };
    }
    if (TERMINAL_STATUSES.has(copilot.status)) {
      throw new ConflictError(
        `Copilot in status ${copilot.status} cannot be completed`,
        'INVALID_COPILOT_STATE'
      );
    }
    const immediateCompletion = reason === 'quota_reached' || reason === 'time_budget_exhausted';
    const completionType = reason === 'quota_reached' ? 'external' : 'natural';
    if (copilot.status === 'pausing' && !immediateCompletion) {
      throw new ConflictError(
        'Copilot is pausing; resume it before requesting external completion',
        'PAUSE_IN_PROGRESS'
      );
    }
    const now = clock.now();
    const lease = await repository.getActiveLeaseForCopilot(copilotId);
    if (lease?.state === 'releasing' && !immediateCompletion) {
      throw new ConflictError(
        'Copilot is releasing its worker; resume it before requesting external completion',
        'PAUSE_IN_PROGRESS'
      );
    }
    if (immediateCompletion) {
      if (lease?.state === 'releasing') {
        const updated = await repository.updateCopilot(copilotId, {
          externalCompletionRequested: true,
          externalCompletionRequestedAt: copilot.externalCompletionRequestedAt || now,
          completionType,
          completionReason: reason,
          userPaused: false,
          cancelRequested: false,
          blockingReason: null,
          retryAfter: null
        }, { now });
        await repository.recordEvent(copilotId, 'copilot.quota_completion_requested', {
          message: 'Quota completion requested during cooperative worker release',
          details: { leaseId: lease.leaseId }, now
        });
        return { ...updated, accepted: true, leaseId: lease.leaseId };
      }
      if (lease) {
        const result = await repository.markLeaseReleasing({
          leaseId: lease.leaseId,
          reason,
          patch: {
            externalCompletionRequested: true,
            externalCompletionRequestedAt: copilot.externalCompletionRequestedAt || now,
            completionType,
            completionReason: reason,
            userPaused: false,
            cancelRequested: false,
            blockingReason: null,
            retryAfter: null
          },
          details: { leaseId: lease.leaseId, completionType, completionReason: reason },
          now
        });
        if (!result) {
          throw new ConflictError('Scheduling lease changed during quota completion; retry the request', 'LEASE_CHANGED');
        }
        return { ...result.copilot, accepted: true, leaseId: lease.leaseId };
      }
      const claimed = await repository.beginQuotaCompletion(copilotId, { now, reason });
      if (claimed?.lease) {
        return completeCopilot(copilotId, { reason });
      }
      if (claimed?.copilot?.status === 'completed') {
        return { ...claimed.copilot, accepted: true };
      }
      await pipeline.stopExternalWork(claimed.copilot, now);
      await repository.clearBlockingConditions(copilotId, { now });
      await repository.removeFromQueue(copilotId);
      const updated = await repository.transitionCopilot(copilotId, 'completed', {
        reason,
        details: { previousStatus: copilot.status, completionType, completionReason: reason },
        patch: {
          externalCompletionRequested: true,
          externalCompletionRequestedAt: copilot.externalCompletionRequestedAt || now,
          completionType,
          completionReason: reason,
          userPaused: false,
          cancelRequested: false,
          pauseReason: null,
          blockingReason: null,
          retryAfter: null,
          lastError: null,
          finishedAt: now
        },
        eventType: 'copilot.completed',
        eventMessage: `Copilot completed: ${reason}`,
        outboxType: 'copilot.completed',
        routingKey: ROUTING_KEYS.scheduler,
        now
      });
      return { ...updated, accepted: true };
    }
    if (lease) {
      const updated = await repository.transitionCopilot(copilotId, 'draining', {
        reason: 'external_completion_requested',
        details: { leaseId: lease.leaseId },
        patch: {
          externalCompletionRequested: true,
          externalCompletionRequestedAt: copilot.externalCompletionRequestedAt || now,
          blockingReason: null,
          cancelRequested: false
        },
        eventType: 'copilot.external_completion_requested',
        eventMessage: 'External completion requested; draining in-flight pipeline work before completing',
        outboxType: 'copilot.completion_requested',
        routingKey: ROUTING_KEYS.scheduler,
        now
      });
      return { ...updated, accepted: true, leaseId: lease.leaseId };
    }
    await repository.clearBlockingConditions(copilotId, { now });
    await pipeline.setWorkState(copilotId, {
      needsResume: true,
      externalCompletionRequestedAt: now
    }, now);
    const updated = await repository.transitionCopilot(copilotId, 'draining', {
      reason: 'external_completion_requested',
      details: { previousStatus: copilot.status, previousUserPaused: copilot.userPaused },
      patch: {
        externalCompletionRequested: true,
        externalCompletionRequestedAt: copilot.externalCompletionRequestedAt || now,
        userPaused: false,
        cancelRequested: false,
        pauseReason: null,
        blockingReason: null,
        retryAfter: null
      },
      eventType: 'copilot.external_completion_requested',
      eventMessage: 'External completion requested; draining remaining pipeline work before completing',
      outboxType: 'copilot.completion_requested',
      routingKey: ROUTING_KEYS.scheduler,
      now
    });
    await repository.enqueueCopilot(copilotId, { now });
    return { ...updated, accepted: true };
  }

  // -------------------------------------------------------------------------
  // Scheduler observability
  // -------------------------------------------------------------------------

  async function getSchedulerStatus() {
    const now = clock.now();
    const [leadership, counts, counters, leases, queue, messaging] = await Promise.all([
      repository.getLeadership(LEADER_NAME),
      repository.getSchedulerCounts(),
      repository.getCounters(),
      repository.listActiveLeases(),
      repository.getQueue(),
      Promise.resolve(requireMessaging().status())
    ]);
    return {
      service: 'copilot-scheduler',
      at: now,
      ownerId,
      leader: Boolean(leadership && leadership.ownerId === ownerId),
      leadership,
      running: stats.running,
      scheduler: {
        quantumMs: config.quantumMs,
        quantumSeconds: config.quantumMs / 1000,
        leaseMs: config.leaseMs,
        pollIntervalMs: config.pollIntervalMs,
        reconcileIntervalMs: config.reconcileIntervalMs,
        preemptionConfirmationTimeoutMs: config.preemptionConfirmationTimeoutMs,
        mapsWorkerSlots: config.mapsWorkerSlots,
        dedupConcurrency: config.dedupConcurrency,
        extractionConcurrency: config.extractionConcurrency,
        browserCapacity: config.browserCapacity,
        minFreeMemoryRatio: config.minFreeMemoryRatio,
        maxRetries: config.maxRetries,
        retryBaseMs: config.retryBaseMs,
        retryMaxDelayMs: config.retryMaxDelayMs
      },
      counts,
      counters,
      queue: {
        length: queue.length,
        items: queue.map((entry) => ({
          position: entry.position,
          copilotId: entry.copilotId,
          status: entry.copilot?.status || null,
          userPaused: entry.copilot?.userPaused ?? null,
          retryAfter: entry.copilot?.retryAfter || null,
          enqueuedAt: entry.enqueuedAt
        }))
      },
      leases,
      resources: resourceManager.snapshot(leases),
      messaging,
      runtime: runtimeStats()
    };
  }

  async function getSchedulerMetrics() {
    const status = await getSchedulerStatus();
    const memory = process.memoryUsage();
    return {
      ...status,
      process: {
        pid: process.pid,
        uptimeSeconds: process.uptime(),
        memory: {
          rss: memory.rss,
          heapTotal: memory.heapTotal,
          heapUsed: memory.heapUsed,
          external: memory.external
        }
      }
    };
  }

  async function getQueue({ limit = 100, offset = 0 } = {}) {
    const page = await repository.getQueuePage({ limit, offset });
    return {
      ...page,
      limit,
      offset
    };
  }

  async function getResources() {
    const leases = await repository.listActiveLeases();
    const now = clock.now();
    return {
      service: 'copilot-scheduler',
      at: now,
      ownerId,
      ...resourceManager.snapshot(leases)
    };
  }

  async function getHealth() {
    const now = clock.now();
    await repository.ping();
    const [leadership, messaging] = await Promise.all([
      repository.getLeadership(LEADER_NAME),
      Promise.resolve(requireMessaging().status())
    ]);
    const messagingOk = !messaging.enabled || messaging.connected;
    return {
      status: messagingOk ? 'ok' : 'degraded',
      service: 'copilot-scheduler',
      at: now,
      database: 'ok',
      ownerId,
      leader: Boolean(leadership && leadership.ownerId === ownerId),
      schedulerRunning: stats.running,
      rabbitmq: {
        enabled: messaging.enabled,
        connected: messaging.connected,
        consuming: messaging.consuming
      }
    };
  }

  function runtimeStats() {
    return {
      running: stats.running,
      ticks: stats.ticks,
      lastTickAt: stats.lastTickAt,
      lastTickDurationMs: stats.lastTickDurationMs,
      lastTickReason: stats.lastTickReason,
      lastError: stats.lastError,
      messages: stats.messages,
      startedAt: stats.startedAt,
      stoppedAt: stats.stoppedAt
    };
  }

  async function reconcile({ now = clock.now() } = {}) {
    return recovery.reconcile({ now, skipCopilots: pipelineBusy });
  }

  return {
    config,
    ownerId,
    repository,
    clients: resolvedClients,
    resourceManager,
    checkpoints,
    pipeline,
    scheduler,
    recovery,
    messaging: messagingClient,
    stats,
    tick,
    enrich,
    heartbeat,
    start,
    stop,
    kick,
    ensureMessaging,
    reconcile,
    registerCopilot,
    listCopilots,
    getCopilotDetail,
    updateCopilot,
    deleteCopilot,
    getCopilotProgress,
    getCopilotMetrics,
    listCopilotLeads,
    getCopilotLeadRevision,
    listCopilotBusinesses,
    listCopilotEvents,
    listCopilotAnomalies,
    listCopilotStages,
    listCopilotTransitions,
    pauseCopilot,
    resumeCopilot,
    cancelCopilot,
    completeCopilot,
    getSchedulerStatus,
    getSchedulerMetrics,
    getQueue,
    getResources,
    getHealth,
    runtimeStats
  };
}

module.exports = { createService };
