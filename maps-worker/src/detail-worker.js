'use strict';

const { extractDetailFromHtml, verifyDetailIdentity, classifyDetailInspection, classifyTransportFailure, retryDelayMs } = require('./detail-extract');
const { ProviderRestrictionError } = require('./browser');

function selectClaimCandidates(tasks, now, limit) {
  return tasks
    .filter((task) => (task.status === 'pending' || task.status === 'retry_pending') &&
      new Date(task.next_attempt_at || 0).getTime() <= now)
    .sort((left, right) => new Date(left.next_attempt_at || 0) - new Date(right.next_attempt_at || 0) ||
      String(left.task_id).localeCompare(String(right.task_id)))
    .slice(0, Math.max(0, limit));
}

async function navigateDetailPage({ page, task, config }) {
  const started = Date.now();
  try {
    await page.goto(task.google_maps_url || task.googleMapsUrl, {
      waitUntil: 'domcontentloaded',
      timeout: config.detailNavigationTimeoutMs
    });
    await page.waitForSelector('h1, [role="progressbar"]', { timeout: config.detailLoadingTimeoutMs }).catch(() => {});
    const html = await page.content();
    const truncated = html.length > config.detailMaxHtmlBytes;
    const source = truncated ? html.slice(0, config.detailMaxHtmlBytes) : html;
    const extracted = extractDetailFromHtml(source, page.url(), { htmlTruncated: truncated });
    const identity = verifyDetailIdentity({
      companyName: task.company_name || task.companyName,
      placeId: task.place_id || task.placeId
    }, extracted);
    const classified = classifyDetailInspection(extracted, identity);
    return { ...classified, extracted, identity, latencyMs: Date.now() - started };
  } catch (error) {
    if (error instanceof ProviderRestrictionError) {
      return { ...classifyTransportFailure('blocked'), failureReason: error.restriction, latencyMs: Date.now() - started, message: error.message };
    }
    const timeout = /timeout/i.test(error.message || '');
    return {
      ...classifyTransportFailure(timeout ? 'timeout' : 'navigation_failure'),
      latencyMs: Date.now() - started,
      message: error.message
    };
  }
}

function createDetailWorker({
  repository,
  browserManager,
  config,
  logger = null,
  navigate = navigateDetailPage,
  clock = () => Date.now()
}) {
  let running = false;
  let paused = false;
  let stopping = false;
  let active = 0;
  let pumpPromise = null;
  let pollTimer = null;
  const activeTasks = new Map();
  const stats = { startedAt: null, completed: 0, navigationFailures: 0, cacheHits: 0 };
  const workerId = () => config.workerId;

  function snapshot() {
    const elapsed = Math.max(1, clock() - (stats.startedAt || clock()));
    return {
      enabled: config.detailEnabled !== false,
      activeWorkers: active,
      capacity: config.detailConcurrency,
      paused,
      running,
      completed: stats.completed,
      navigationFailures: stats.navigationFailures,
      cacheHits: stats.cacheHits,
      tasksPerMinute: stats.completed * 60000 / elapsed
    };
  }

  async function start() {
    if (config.detailEnabled === false || running) return snapshot();
    running = true;
    paused = false;
    stopping = false;
    stats.startedAt = clock();
    if (pollTimer) clearInterval(pollTimer);
    await repository.recoverDetailLeases?.({ workerId: workerId(), force: true });
    const timer = setInterval(() => {
      if (running && !paused && !stopping) {
        repository.recoverDetailLeases?.({ workerId: workerId(), force: false }).catch(() => {});
        void pump();
      }
    }, config.detailPollMs);
    timer.unref?.();
    pollTimer = timer;
    void pump();
    return snapshot();
  }

  async function cancelTasks(entries) {
    for (const entry of entries) entry.cancelled = true;
    await Promise.all(entries.map(entry => entry.session?.close?.()));
    await Promise.allSettled(entries.map(entry => entry.promise));
  }

  async function pause() {
    paused = true;
    if (pumpPromise) await pumpPromise;
    await cancelTasks([...activeTasks.values()]);
  }

  async function pausePlans(planIds) {
    const ids = new Set(await repository.detailTasksForPlans(planIds));
    await cancelTasks([...activeTasks.entries()].filter(([id]) => ids.has(id)).map(([, entry]) => entry));
    return snapshot();
  }

  async function resume() {
    if (config.detailEnabled === false) return snapshot();
    if (!running) return start();
    paused = false;
    stopping = false;
    running = true;
    if (!stats.startedAt) stats.startedAt = clock();
    void pump();
    return snapshot();
  }

  async function stop({ releaseLeases = true } = {}) {
    stopping = true;
    running = false;
    paused = true;
    if (pollTimer) clearInterval(pollTimer);
    pollTimer = null;
    await pause();
    if (browserManager?.interruptDetailPages) await browserManager.interruptDetailPages();
    if (pumpPromise) await pumpPromise.catch(() => {});
    if (releaseLeases) await repository.releaseDetailLeases?.(workerId()).catch(() => {});
    active = 0;
  }

  async function pump() {
    if (pumpPromise) return pumpPromise;
    pumpPromise = (async () => {
      while (running && !paused && !stopping) {
        const room = config.detailConcurrency - active;
        if (room <= 0) return;
        const claimed = await repository.claimDetailTasks(workerId(), room, config.detailLeaseSeconds);
        if (!claimed.length) return;
        for (const task of claimed) {
          active += 1;
          const entry = { cancelled: paused || stopping, session: null, promise: null };
          activeTasks.set(task.task_id, entry);
          entry.promise = runTask(task, entry).finally(() => {
            activeTasks.delete(task.task_id);
            active = Math.max(0, active - 1);
            if (running && !paused && !stopping) void pump();
          });
        }
      }
    })().finally(() => {
      pumpPromise = null;
    });
    return pumpPromise;
  }

  async function runTask(task, entry) {
    let session;
    try {
      if (entry.cancelled || paused || stopping || (repository.isDetailTaskRunnable && !await repository.isDetailTaskRunnable(task.task_id))) {
        await repository.releaseDetailTask(task.task_id, { workerId: workerId(), leaseGeneration: task.lease_generation });
        return;
      }
      session = await browserManager.borrowDetailPage();
      entry.session = session;
      if (entry.cancelled || paused || stopping || (repository.isDetailTaskRunnable && !await repository.isDetailTaskRunnable(task.task_id))) {
        await session.close?.();
        await repository.releaseDetailTask(task.task_id, { workerId: workerId(), leaseGeneration: task.lease_generation });
        return;
      }
      const result = await navigate({ page: session.page, task, config });
      if (entry.cancelled || paused || stopping) {
        await repository.releaseDetailTask(task.task_id, { workerId: workerId(), leaseGeneration: task.lease_generation });
        return;
      }
      if (result.status === 'retry_pending' || result.failureReason === 'timeout' || result.failureReason === 'navigation_failure' || result.failureReason === 'incomplete') {
        stats.navigationFailures += 1;
      }
      await finishTask(task, result);
    } catch (error) {
      if (entry.cancelled || paused || stopping) {
        await repository.releaseDetailTask(task.task_id, { workerId: workerId(), leaseGeneration: task.lease_generation });
        return;
      }
      stats.navigationFailures += 1;
      logger?.warn?.({ err: error, taskId: task.task_id }, 'Detail enrichment failed');
      await finishTask(task, {
        ...classifyTransportFailure('navigation_failure'),
        latencyMs: 0,
        message: error.message
      }).catch(() => {});
    } finally {
      if (session) browserManager.releaseDetailPage(session);
    }
  }

  async function finishTask(task, result) {
    const attempts = Number(task.attempts || 0) + (result.status === 'retry_pending' ? 1 : 0);
    let status = result.status;
    if (status === 'retry_pending' && attempts >= Number(task.max_attempts || config.detailMaxAttempts)) {
      status = 'failed';
    }
    const delay = status === 'retry_pending' ? retryDelayMs(attempts, config) : 0;
    const acceptFields = status === 'website_found' || status === 'website_absent';
    await repository.completeDetailTask(task.task_id, {
      status,
      attempts,
      failureReason: status === 'failed' && result.status === 'retry_pending' ? 'attempts_exhausted' : result.failureReason,
      nextAttemptAt: status === 'retry_pending' ? new Date(clock() + delay).toISOString() : null,
      website: acceptFields ? result.extracted?.website || null : null,
      phoneNumber: acceptFields ? result.extracted?.phoneNumber || null : null,
      address: acceptFields ? result.extracted?.address || null : null,
      businessCategory: acceptFields ? result.extracted?.businessCategory || null : null,
      latencyMs: result.latencyMs ?? null,
      navigationFailure: status === 'retry_pending' || result.failureReason === 'navigation_failure' || result.failureReason === 'timeout',
      result: {
        outcome: status,
        identity: result.identity?.reason || null,
        message: result.message || null
      },
      workerId: workerId(),
      leaseGeneration: task.lease_generation
    });
    if (status === 'failed' || status === 'blocked') {
      logger?.warn?.({ taskId: task.task_id, status, attempts,
        failureReason: status === 'failed' && result.status === 'retry_pending' ? 'attempts_exhausted' : result.failureReason,
        underlyingReason: result.failureReason || null, identityReason: result.identity?.reason || null,
        message: result.message || null }, 'Detail enrichment reached a terminal failure');
    }
    if (status === 'website_found' || status === 'website_absent') stats.completed += 1;
    if (status === 'blocked') paused = true;
  }

  return { start, pause, pausePlans, resume, stop, pump, snapshot, selectClaimCandidates };
}

module.exports = { createDetailWorker, navigateDetailPage, selectClaimCandidates };
