'use strict';

const { randomUUID } = require('node:crypto');
const {
  BrowserSearchError,
  ProviderRestrictionError,
  SearchInterruptedError,
  runGoogleMapsSearch
} = require('./browser');
const { PlannerApiError } = require('./planner-client');

class WorkerServiceError extends Error {
  constructor(message, statusCode = 500, code = 'WORKER_ERROR') {
    super(message);
    this.name = 'WorkerServiceError';
    this.statusCode = statusCode;
    this.code = code;
  }
}

function createWorkerService({
  repository,
  planner,
  browserManager,
  config,
  logger,
  search = runGoogleMapsSearch,
  detailWorker = null
}) {
  let state = null;
  let loopPromise = null;
  let stopping = false;
  let pauseRequested = false;
  let retryFailedOnStart = false;
  let activeExecutionId = null;
  let leaseLost = null;
  let currentJob = null;
  let controlChain = Promise.resolve();

  function withControlLock(fn) {
    const run = controlChain.then(fn, fn);
    controlChain = run.catch(() => {});
    return run;
  }

  async function saveAuthorizedState(next) {
    if (repository.saveAuthorizedWorkerState) {
      const saved = await repository.saveAuthorizedWorkerState(next);
      if (saved) return saved;
    } else if (!repository.planHasSchedulerLease || await repository.planHasSchedulerLease(next.planId)) {
      return repository.saveWorkerState(next);
    }
    throw new WorkerServiceError('An active scheduler lease is required for this plan.', 409, 'SCHEDULER_LEASE_REQUIRED');
  }

  async function initialize() {
    state = await repository.getWorkerState(config.workerId || randomUUID());
    config.workerId = state.workerId;
    pauseRequested = state.status === 'paused' || state.status === 'blocked';
    if (detailWorker && !pauseRequested) await detailWorker.start();
    if (['running', 'interrupted'].includes(state.status) && state.planId) {
      if (repository.planHasSchedulerLease && !await repository.planHasSchedulerLease(state.planId)) {
        pauseRequested = true;
        return getStatus();
      }
      retryFailedOnStart = false;
      try {
        state = await saveAuthorizedState({ ...state, status: 'running', lastError: null });
      } catch (error) {
        if (error.code !== 'SCHEDULER_LEASE_REQUIRED') throw error;
        pauseRequested = true;
        return getStatus();
      }
      startLoop(state.planId);
    }
    return getStatus();
  }

  async function start(planId) {
    return withControlLock(() => startUnlocked(planId));
  }

  async function startUnlocked(planId) {
    if (loopPromise) {
      logger?.warn?.({
        requestedPlanId: planId,
        currentPlanId: state?.planId || null,
        status: state?.status || null
      }, 'Maps Worker start rejected: worker already active');
      throw new WorkerServiceError('The Maps Worker is already active.', 409, 'WORKER_ALREADY_ACTIVE');
    }
    if (!planId) {
      throw new WorkerServiceError('planId is required to start the Maps Worker.', 400);
    }
    if (state?.planId && state.planId !== planId) {
      logger?.warn?.({
        requestedPlanId: planId,
        currentPlanId: state.planId,
        status: state.status || null
      }, 'Maps Worker start rejected: different plan is still assigned and must be released first');
      throw new WorkerServiceError(
        `The Maps Worker is assigned to plan ${state.planId}; release it before starting ${planId}.`,
        409,
        'WORKER_OWNED_BY_OTHER_PLAN'
      );
    }
    if (repository.planHasSchedulerLease && !await repository.planHasSchedulerLease(planId)) {
      logger?.warn?.({ requestedPlanId: planId }, 'Maps Worker start rejected: no active scheduler lease');
      throw new WorkerServiceError('An active scheduler lease is required for this plan.', 409, 'SCHEDULER_LEASE_REQUIRED');
    }
    const health = await planner.health();
    if (health.status !== 'ok') {
      throw new WorkerServiceError('Search Planner is not healthy.', 503, 'PLANNER_UNAVAILABLE');
    }
    const existing = await planner.getPlan(planId);
    if (!existing || !Array.isArray(existing.keywords)) {
      throw new WorkerServiceError('Search plan was not found.', 404, 'PLAN_NOT_FOUND');
    }
    if (['needs_resolution', 'failed'].includes(existing.status) && existing.pendingJobs === 0) {
      throw new WorkerServiceError(
        'Search plan has no claimable jobs; resolve or resume the plan in Search Planner first.',
        409,
        'PLAN_HAS_NO_CLAIMABLE_JOBS'
      );
    }
    pauseRequested = false;
    retryFailedOnStart = true;
    state = await saveAuthorizedState({
      status: 'running',
      planId,
      workerId: state?.workerId || config.workerId || randomUUID(),
      currentExecutionId: null,
      retryFailedOnStart,
      lastError: null
    });
    logger?.info?.({ planId, workerId: state.workerId }, 'Maps Worker ownership acquired for plan');
    startLoop(planId);
    if (detailWorker) await detailWorker.resume();
    return getStatus();
  }

  function startLoop(planId) {
    if (loopPromise) return;
    stopping = false;
    loopPromise = Promise.resolve()
      .then(() => workerLoop(planId))
      .catch(async (error) => {
        logger?.error({ err: error, planId }, 'Maps Worker loop failed');
        state = await repository.saveWorkerState({
          status: 'failed',
          planId,
          workerId: state.workerId,
          currentExecutionId: activeExecutionId,
          retryFailedOnStart: false,
          lastError: errorDetails(error)
        });
      })
      .finally(() => {
        loopPromise = null;
        currentJob = null;
      });
  }

  async function pause() {
    return withControlLock(() => pauseUnlocked());
  }

  async function pauseUnlocked() {
    if (!state?.planId || (!loopPromise && state.status !== 'paused')) {
      throw new WorkerServiceError('The Maps Worker has no active plan.', 409, 'WORKER_NOT_ACTIVE');
    }
    pauseRequested = true;
    state = await repository.saveWorkerState({
      ...state,
      status: 'paused',
      currentExecutionId: activeExecutionId,
      retryFailedOnStart,
      lastError: null
    });
    await browserManager.interruptActivePages();
    if (detailWorker?.pausePlans && state.planId) await detailWorker.pausePlans([state.planId]);
    else await detailWorker?.pause();
    logger?.info?.({ planId: state.planId, executionId: activeExecutionId }, 'Maps Worker paused active plan');
    return getStatus();
  }

  async function release(planId = null) {
    return withControlLock(() => releaseUnlocked(planId));
  }

  async function releaseUnlocked(planId = null) {
    if (!state) state = await repository.getWorkerState(config.workerId || randomUUID());
    if (!state.planId && !loopPromise) {
      return getStatus();
    }
    if (planId && state.planId && state.planId !== planId) {
      logger?.warn?.({ requestedPlanId: planId, currentPlanId: state.planId, status: state.status || null },
        'Maps Worker release rejected: plan mismatch');
      throw new WorkerServiceError(
        'The Maps Worker is assigned to a different plan.',
        409,
        'PLAN_MISMATCH'
      );
    }
    const releasingPlanId = state.planId;
    const releasingExecutionId = activeExecutionId || state.currentExecutionId || null;
    stopping = true;
    pauseRequested = false;
    await browserManager.interruptActivePages();
    if (loopPromise) await loopPromise;

    if (releasingExecutionId) {
      const execution = await repository.getExecution(releasingExecutionId);
      if (execution && ['running', 'paused', 'interrupted', 'waiting_lease'].includes(execution.status)) {
        await repository.updateExecution(releasingExecutionId, {
          status: 'interrupted',
          error: {
            code: 'WORKER_RELEASED',
            message: 'Worker released its execution slot for cooperative scheduling; persisted businesses were retained for recovery.'
          }
        });
      }
    }
    state = await repository.saveWorkerState({
      status: 'idle',
      planId: null,
      workerId: state.workerId,
      currentExecutionId: null,
      retryFailedOnStart: false,
      lastError: null
    });
    activeExecutionId = null;
    currentJob = null;
    pauseRequested = false;
    // The detail queue has independent ownership and must keep polling after
    // a restart from a paused discovery assignment.
    await detailWorker?.start?.();
    logger?.info?.({ planId: releasingPlanId, executionId: releasingExecutionId }, 'Maps Worker released active slot');
    return getStatus();
  }

  async function resume() {
    return withControlLock(() => resumeUnlocked());
  }

  async function resumeUnlocked() {
    if (!state?.planId) {
      throw new WorkerServiceError('There is no plan to resume.', 409, 'WORKER_NOT_RESUMABLE');
    }
    if (repository.planHasSchedulerLease && !await repository.planHasSchedulerLease(state.planId)) {
      logger?.warn?.({ planId: state.planId }, 'Maps Worker resume rejected: no active scheduler lease');
      throw new WorkerServiceError('An active scheduler lease is required for this plan.', 409, 'SCHEDULER_LEASE_REQUIRED');
    }
    pauseRequested = false;
    retryFailedOnStart = true;
    if (loopPromise) {
      state = await saveAuthorizedState({
        ...state,
        status: 'running',
        currentExecutionId: activeExecutionId,
        retryFailedOnStart,
        lastError: null
      });
    } else {
      state = await saveAuthorizedState({
        ...state,
        status: 'running',
        currentExecutionId: null,
        retryFailedOnStart,
        lastError: null
      });
      startLoop(state.planId);
    }
    logger?.info?.({ planId: state.planId, workerId: state.workerId }, 'Maps Worker resumed plan ownership');
    if (detailWorker) await detailWorker.resume();
    return getStatus();
  }

  async function enqueueHistoricalDetails({ planId = null, executionId = null, searchJobId = null } = {}) {
    if (!planId && !executionId && !searchJobId) {
      throw new WorkerServiceError(
        'Historical detail enqueue requires planId, executionId, or searchJobId. A full backfill is not started automatically.',
        400,
        'DETAIL_SCOPE_REQUIRED'
      );
    }
    const rows = await repository.listBusinessesMissingWebsite({ planId, executionId, searchJobId });
    const summary = { examined: rows.length, enqueued: 0, cacheHits: 0, skipped: 0 };
    for (const row of rows) {
      const outcome = await repository.observeBusinessForDetail({
        business: {
          companyName: row.companyName,
          googleMapsUrl: row.googleMapsUrl,
          placeId: row.placeId,
          website: row.website,
          phoneNumber: row.phoneNumber,
          address: row.address,
          businessCategory: row.businessCategory,
          maxAttempts: config.detailMaxAttempts
        },
        businessId: row.businessId,
        executionId: row.executionId,
        searchJobId: row.searchJobId,
        planId: row.planId
      });
      if (outcome.cacheHit) summary.cacheHits += 1;
      else if (outcome.enqueued) summary.enqueued += 1;
      else summary.skipped += 1;
    }
    return summary;
  }

  async function workerLoop(planId) {
    let retryFailed = retryFailedOnStart;
    while (!stopping) {
      if (repository.planHasSchedulerLease && !await repository.planHasSchedulerLease(planId)) {
        pauseRequested = true;
      }
      if (pauseRequested) {
        await saveControlState('paused', planId, activeExecutionId);
        await delay(config.pollIntervalMs);
        continue;
      }

      const recoverable = await repository.getRecoverableExecution(planId);
      if (recoverable && recoverable.status !== 'waiting_lease') {
        const recovered = await resumeRecoverable(recoverable);
        if (recovered === 'processed') continue;
        if (recovered === 'waiting') {
          await delay(config.pollIntervalMs);
          continue;
        }
      }

      if (pauseRequested || stopping) continue;
      const claimed = await planner.claimJobs(planId, state.workerId, retryFailed);
      retryFailed = false;
      retryFailedOnStart = false;
      if (claimed.jobs.length) {
        const job = {
          ...claimed.jobs[0],
          leaseSeconds: claimed.leaseSeconds
        };
        await processJob(job);
        if (state.status === 'blocked') return;
        if (!stopping) await saveControlState('running', planId, null);
        continue;
      }

      const plan = await planner.getPlan(planId);
      if (plan.pendingJobs === 0 && plan.runningJobs === 0) {
        const status = plan.failedJobs > 0 ? 'failed' : 'idle';
        const lastError = plan.failedJobs > 0
          ? {
            code: 'SEARCH_JOBS_FAILED',
            failedJobs: plan.failedJobs,
            message: 'One or more jobs remain failed; inspect executions and resume explicitly.'
          }
          : null;
        await saveControlState(status, planId, null, lastError);
        return;
      }
      if (plan.runningJobs > 0) {
        const waiting = await repository.getRecoverableExecution(planId);
        if (waiting?.status !== 'waiting_lease') {
          await saveControlState('running', planId, activeExecutionId);
        }
      }
      await delay(config.pollIntervalMs);
    }

    if (activeExecutionId) {
      await repository.updateExecution(activeExecutionId, {
        status: 'interrupted',
        error: {
          code: 'WORKER_SHUTDOWN',
          message: 'Worker process stopped; persisted businesses will be retained for recovery.'
        }
      });
    }
    if (state?.status !== 'paused' && state?.status !== 'blocked') {
      await saveControlState('interrupted', planId, activeExecutionId);
    }
  }

  async function resumeRecoverable(execution) {
    const job = {
      ...execution.claimedJob,
      leaseSeconds: execution.leaseSeconds
    };
    try {
      const lease = await planner.renewLease(job.jobId, state.workerId);
      job.leaseExpiresAt = lease.leaseExpiresAt;
      await repository.updateLease(execution.executionId, lease.leaseExpiresAt);
      await processJob(job, execution.executionId);
      return 'processed';
    } catch (error) {
      if (error instanceof PlannerApiError && error.statusCode === 409) {
        await repository.updateExecution(execution.executionId, {
          status: 'waiting_lease',
          error: {
            code: 'LEASE_NOT_OWNED',
            message: 'Waiting for the previous Search Planner lease to expire before reclaiming.'
          }
        });
        await saveControlState('running', state.planId, execution.executionId, {
          code: 'WAITING_FOR_LEASE',
          message: 'Waiting for Search Planner to make the interrupted job claimable.'
        });
        return 'waiting';
      }
      throw error;
    }
  }

  async function processJob(job, existingExecutionId) {
    currentJob = job;
    leaseLost = null;
    const execution = await repository.createOrResumeExecution(
      job,
      state.workerId,
      existingExecutionId
    );
    activeExecutionId = execution.executionId;
    await saveControlState('running', job.planId, execution.executionId);
    const heartbeat = startHeartbeat(job, execution.executionId);
    let navigationAttempt = 0;
    try {
      while (!stopping) {
        if (pauseRequested) {
          await repository.updateExecution(execution.executionId, { status: 'paused' });
          await saveControlState('paused', job.planId, execution.executionId);
          await delay(config.pollIntervalMs);
          continue;
        }

        try {
          navigationAttempt += 1;
          const result = await search({
            browserManager,
            config,
            job,
            shouldPause: () => pauseRequested || stopping || Boolean(leaseLost),
            onBusiness: async (business) => {
              const stored = await repository.storeBusiness(execution.executionId, business);
              queueDetailObservation({
                repository, logger, config, job, executionId: execution.executionId, business, stored
              });
              return stored.inserted;
            },
            onDuplicate: () => repository.recordDuplicate(execution.executionId),
            onScroll: () => repository.recordScroll(execution.executionId)
          });
          if (leaseLost) {
            await markLeaseLost(execution.executionId, leaseLost);
            return;
          }
          const incomplete = result.completenessUncertain || result.networkFailures.length > 0;
          const complete = !incomplete &&
            ['explicit_end_of_results', 'empty_results'].includes(result.terminationReason);
          const counts = await repository.getExecution(execution.executionId);
          await repository.updateExecution(execution.executionId, {
            status: complete ? 'complete' : 'partial',
            terminationReason: result.terminationReason,
            completenessUncertain: incomplete,
            error: result.networkFailures.length
              ? {
                code: 'MAPS_NETWORK_REQUEST_FAILURES',
                failures: result.networkFailures,
                message: result.message || null
              }
              : result.message
                ? { message: result.message }
                : null,
            finishedAt: new Date().toISOString()
            ,actualViewport: result.actualViewport
          });
          await planner.reportResult(
            job.jobId,
            state.workerId,
            complete ? 'succeeded' : 'failed',
            {
              executionId: execution.executionId,
              terminationReason: result.terminationReason,
              completenessUncertain: incomplete,
              businessesDiscovered: counts.businessesDiscovered,
              duplicateListings: counts.duplicateListings,
              scrollIterations: result.scrollIterations,
              actualViewport: result.actualViewport,
              errors: result.networkFailures
            }
          );
          activeExecutionId = null;
          currentJob = null;
          return;
        } catch (error) {
          if (leaseLost) {
            await markLeaseLost(execution.executionId, leaseLost);
            return;
          }
          if (error instanceof SearchInterruptedError || pauseRequested) {
            if (stopping) return;
            navigationAttempt = Math.max(0, navigationAttempt - 1);
            await repository.updateExecution(execution.executionId, { status: 'paused' });
            await saveControlState('paused', job.planId, execution.executionId);
            continue;
          }
          if (error instanceof ProviderRestrictionError) {
            await repository.updateExecution(execution.executionId, {
              status: 'blocked',
              terminationReason: 'provider_restriction',
              completenessUncertain: true,
              providerRestriction: error.restriction,
              error: errorDetails(error),
              finishedAt: new Date().toISOString()
            });
            await planner.reportResult(job.jobId, state.workerId, 'failed', {
              executionId: execution.executionId,
              terminationReason: 'provider_restriction',
              providerRestriction: error.restriction,
              completenessUncertain: true
            });
            activeExecutionId = null;
            currentJob = null;
            pauseRequested = true;
            await detailWorker?.pause();
            await saveControlState('blocked', job.planId, null, errorDetails(error));
            return;
          }

          if (error instanceof BrowserSearchError &&
              navigationAttempt < config.navigationAttempts) {
            await delay(config.retryBaseMs * (2 ** (navigationAttempt - 1)));
            continue;
          }
          await repository.updateExecution(execution.executionId, {
            status: 'failed',
            terminationReason: error.reason || 'browser_failure',
            completenessUncertain: true,
            error: errorDetails(error),
            finishedAt: new Date().toISOString()
          });
          await planner.reportResult(job.jobId, state.workerId, 'failed', {
            executionId: execution.executionId,
            terminationReason: error.reason || 'browser_failure',
            completenessUncertain: true,
            error: errorDetails(error)
          });
          activeExecutionId = null;
          currentJob = null;
          return;
        }
      }
    } finally {
      await heartbeat.stop();
    }
  }

  function startHeartbeat(job, executionId) {
    let stopped = false;
    let pending = null;
    let timer;
    let wakeTimer;
    const intervalMs = Math.max(100, Math.floor((job.leaseSeconds * 1000) / 3));
    const promise = (async () => {
      while (!stopped && !stopping) {
        await new Promise((resolve) => {
          wakeTimer = () => {
            wakeTimer = null;
            resolve();
          };
          timer = setTimeout(wakeTimer, intervalMs);
        });
        if (stopped || stopping) return;
        try {
          const renewed = await planner.renewLease(job.jobId, state.workerId);
          job.leaseExpiresAt = renewed.leaseExpiresAt;
          await repository.updateLease(executionId, renewed.leaseExpiresAt);
        } catch (error) {
          leaseLost = error;
          pending = error;
          await browserManager.interruptActivePages();
          return;
        }
      }
    })();
    return {
      stop: async () => {
        stopped = true;
        clearTimeout(timer);
        wakeTimer?.();
        await promise;
        return pending;
      }
    };
  }

  async function markLeaseLost(executionId, error) {
    await repository.updateExecution(executionId, {
      status: 'lease_lost',
      terminationReason: 'lease_lost',
      completenessUncertain: true,
      error: errorDetails(error)
    });
    activeExecutionId = null;
    currentJob = null;
  }

  async function saveControlState(status, planId, currentExecutionId, lastError = null) {
    state = await repository.saveWorkerState({
      status,
      planId,
      workerId: state.workerId,
      currentExecutionId,
      retryFailedOnStart,
      lastError
    });
  }

  async function getStatus() {
    if (!state) state = await repository.getWorkerState(config.workerId || randomUUID());
    let currentExecution = null;
    const currentId = activeExecutionId || state.currentExecutionId;
    if (currentId) currentExecution = await repository.getExecution(currentId);
    const detail = detailWorker ? {
      ...detailWorker.snapshot(),
      ...(repository.getDetailMetrics ? await repository.getDetailMetrics({ planId: state.planId }) : {})
    } : null;
    return {
      status: state.status,
      active: Boolean(loopPromise),
      planId: state.planId,
      workerId: state.workerId,
      currentExecutionId: currentId,
      currentJobId: currentJob?.jobId || currentExecution?.searchJobId || null,
      currentQuery: currentJob?.searchQuery || currentExecution?.searchQuery || null,
      lastError: state.lastError,
      updatedAt: state.updatedAt,
      currentExecution,
      detail
    };
  }

  async function shutdown() {
    stopping = true;
    await browserManager.interruptActivePages();
    await loopPromise;
    if (state?.status === 'running') {
      await repository.saveWorkerState({
        ...state,
        status: 'interrupted',
        currentExecutionId: activeExecutionId,
        lastError: {
          code: 'WORKER_SHUTDOWN',
          message: 'The service is shutting down; the job will be recovered after restart.'
        }
      });
    }
    await detailWorker?.stop();
    await browserManager.close();
  }

  return {
    initialize,
    start,
    pause,
    resume,
    release,
    getStatus,
    getExecution: (executionId) => repository.getExecution(executionId),
    getBusinesses: (executionId, limit, offset) =>
      repository.listBusinesses(executionId, limit, offset),
    shutdown,
    enqueueHistoricalDetails,
    pauseDetails: async (planIds) => detailWorker?.pausePlans(planIds),
    getDetailMetrics: (filters) => repository.getDetailMetrics(filters),
    WorkerServiceError
  };
}

function queueDetailObservation({ repository, logger, config, job, executionId, business, stored }) {
  if (!stored?.businessId || config.detailEnabled === false) return;
  repository.observeBusinessForDetail({
    business: { ...business, maxAttempts: config.detailMaxAttempts },
    businessId: stored.businessId,
    executionId,
    searchJobId: job.jobId,
    planId: job.planId
  }).catch((error) => logger?.warn?.({ err: error }, 'Detail enqueue failed'));
}

function errorDetails(error) {
  return {
    name: error.name || 'Error',
    code: error.code || error.reason || 'WORKER_ERROR',
    message: error.message || String(error),
    statusCode: error.statusCode || null
  };
}

function delay(milliseconds) {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}

module.exports = { createWorkerService, WorkerServiceError, errorDetails, queueDetailObservation };
