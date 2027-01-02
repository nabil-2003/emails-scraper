'use strict';

const { ROUTING_KEYS } = require('./constants');

function toDate(value) {
  if (!value) return null;
  const date = value instanceof Date ? value : new Date(value);
  return Number.isFinite(date.getTime()) ? date : null;
}

function createRecovery({ repository, config, clock, pipeline, logger = null }) {
  async function allWithStatus(status) {
    const items = [];
    const limit = 500;
    let offset = 0;
    for (;;) {
      const page = await repository.listCopilots({ status, limit, offset });
      items.push(...page.items);
      offset += page.items.length;
      if (!page.items.length || offset >= page.total) break;
    }
    return items;
  }

  async function enqueueMissing(copilot, queued, now, reason) {
    if (queued.has(copilot.copilotId)) return false;
    await repository.enqueueCopilot(copilot.copilotId, { now });
    queued.add(copilot.copilotId);
    await repository.recordEvent(copilot.copilotId, 'copilot.requeued', {
      message: reason,
      details: { status: copilot.status, reason },
      now
    });
    await repository.recordOutboxEvent({
      eventType: 'copilot.recovered',
      routingKey: ROUTING_KEYS.reconcile,
      aggregateId: copilot.copilotId,
      copilotId: copilot.copilotId,
      payload: { copilotId: copilot.copilotId, reason },
      now
    });
    return true;
  }

  async function reconcile({ now: nowInput = clock.now(), copilotId = null, skipCopilots = null } = {}) {
    const now = nowInput instanceof Date ? nowInput : new Date(nowInput);
    const leases = await repository.listActiveLeases();
    const leaseByCopilot = new Map(leases.map((lease) => [lease.copilotId, lease]));
    const queue = await repository.getQueue();
    const queued = new Set(queue.map((entry) => entry.copilotId));
    const result = {
      checkedAt: now,
      recoveredRunning: 0,
      recoveredPausing: 0,
      requeued: 0,
      anomalies: 0
    };

    for (const status of ['running', 'draining', 'pausing']) {
      const copilots = await allWithStatus(status);
      for (const copilot of copilots) {
        if ((copilotId && copilot.copilotId !== copilotId) || skipCopilots?.has(copilot.copilotId)) continue;
        if (leaseByCopilot.has(copilot.copilotId)) continue;
        const coverage = await repository.getStage(copilot.copilotId, 'coverage');
        if (['running', 'draining'].includes(status) &&
            ['completed', 'completed_with_anomalies'].includes(coverage?.status)) continue;

        if (status === 'pausing') {
          // A quota completion without a Maps lease is stopping independent
          // enrichment jobs. M09 retries the request after a restart; turning
          // this state into an ordinary pause could admit work again.
          if (['quota_reached', 'time_budget_exhausted'].includes(copilot.completionReason)) continue;
          const target = copilot.cancelRequested ? 'cancelled' : 'paused';
          const enqueue = target === 'paused' && !copilot.userPaused;
          const updated = await repository.transitionCopilot(copilot.copilotId, target, {
            reason: 'reconciled_missing_lease',
            patch: {
              pauseReason: target === 'paused'
                ? (copilot.pauseReason || 'reconciled_missing_lease')
                : null,
              retryAfter: null,
              finishedAt: target === 'cancelled' ? now : copilot.finishedAt
            },
            eventType: 'copilot.reconciled',
            eventMessage: 'Recovered a pausing Copilot with no active scheduling lease',
            outboxType: 'copilot.recovered',
            routingKey: ROUTING_KEYS.reconcile,
            details: { previousStatus: status, target, enqueue },
            now
          });
          if (updated) {
            result.recoveredPausing += 1;
            if (enqueue) {
              if (await enqueueMissing(updated, queued, now, 'reconciled pausing Copilot')) {
                result.requeued += 1;
              }
            } else {
              await repository.removeFromQueue(updated.copilotId);
              queued.delete(updated.copilotId);
            }
          }
          continue;
        }

        // running/draining without a lease cannot make progress; preserve the
        // persisted pipeline checkpoints and put it back into the fair queue.
        const target = copilot.cancelRequested ? 'cancelled' : 'paused';
        const enqueue = target === 'paused' && !copilot.userPaused;
        await repository.addAnomaly(copilot.copilotId, {
          code: 'MISSING_ACTIVE_LEASE',
          message: `Copilot was ${status} without an active scheduling lease; requeued from persisted checkpoints.`,
          details: { previousStatus: status, target, enqueue },
          now
        });
        result.anomalies += 1;
        const updated = await repository.transitionCopilot(copilot.copilotId, target, {
          reason: 'reconciled_missing_lease',
          patch: {
            pauseReason: target === 'paused'
              ? (copilot.pauseReason || 'reconciled_missing_lease')
              : null,
            retryAfter: null,
            finishedAt: target === 'cancelled' ? now : copilot.finishedAt
          },
          eventType: 'copilot.reconciled',
          eventMessage: `Recovered ${status} Copilot without an active scheduling lease`,
          outboxType: 'copilot.recovered',
          routingKey: ROUTING_KEYS.reconcile,
          details: { previousStatus: status, target, enqueue },
          now
        });
        if (!updated) continue;
        result.recoveredRunning += 1;
        if (enqueue) {
          await pipeline.setWorkState(updated.copilotId, {
            needsResume: true,
            reconciledAt: now
          }, now);
          if (await enqueueMissing(updated, queued, now, 'reconciled missing lease')) {
            result.requeued += 1;
          }
        } else {
          await repository.removeFromQueue(updated.copilotId);
          queued.delete(updated.copilotId);
        }
      }
    }

    // A scheduler-preempted Copilot is persisted as paused (userPaused=false)
    // and must remain in the persistent queue so fairness ordering survives
    // restarts and reconciliation.
    const paused = await allWithStatus('paused');
    for (const copilot of paused) {
      if ((copilotId && copilot.copilotId !== copilotId) || skipCopilots?.has(copilot.copilotId)) continue;
      if (copilot.userPaused || copilot.cancelRequested) continue;
      const geographic = await repository.getStage(copilot.copilotId, 'geographic');
      const quotaWait = geographic?.checkpoint?.quotaWait;
      const retryAt = toDate(quotaWait?.retryAt);
      const hasQuotaWait = Boolean(quotaWait && retryAt);
      const resumed = hasQuotaWait
        ? await repository.transitionCopilot(
          copilot.copilotId,
          'waiting_for_dependencies',
          {
            reason: 'restored_geographic_quota_wait',
            details: {
              geographicJobId: geographic.checkpoint.geographicJobId,
              retryAt
            },
            patch: { retryAfter: retryAt, pauseReason: null, blockingReason: null },
            eventType: 'copilot.geographic_quota_wait_restored',
            now
          }
        )
        : copilot;
      if (await enqueueMissing(
        resumed || copilot,
        queued,
        now,
        hasQuotaWait ? 'restored geographic quota wait' : 'requeued scheduler-paused Copilot'
      )) {
        result.requeued += 1;
      }
    }

    for (const status of ['queued', 'waiting_for_resources', 'waiting_for_dependencies', 'draining']) {
      const copilots = await allWithStatus(status);
      for (const copilot of copilots) {
        if ((copilotId && copilot.copilotId !== copilotId) || skipCopilots?.has(copilot.copilotId)) continue;
        if (copilot.userPaused || copilot.cancelRequested) continue;
        if (await enqueueMissing(copilot, queued, now, `requeued ${status} Copilot`)) {
          result.requeued += 1;
        }
      }
    }

    const retrying = await allWithStatus('retrying');
    for (const copilot of retrying) {
      if ((copilotId && copilot.copilotId !== copilotId) || skipCopilots?.has(copilot.copilotId)) continue;
      if (copilot.userPaused || copilot.cancelRequested) continue;
      // Keep retrying Copilots in the persistent queue so their fairness
      // position survives restarts; the scheduler gates eligibility on
      // retryAfter and skips them until the backoff is due.
      if (await enqueueMissing(copilot, queued, now, 'requeued retrying Copilot')) {
        result.requeued += 1;
      }
    }

    if (result.recoveredRunning || result.recoveredPausing || result.requeued) {
      logger?.info?.({ ...result }, 'Copilot scheduler reconciliation completed');
    }
    return result;
  }

  return { reconcile };
}

module.exports = { createRecovery };
