'use strict';

const { parseTargetAudience } = require('./scopes');
const { dedupeKey, deliveryPayload, enrichPayload, acknowledgement } = require('./leads');
const { DependencyError } = require('./errors');

const START_STATUSES = new Set(['active', 'running']);
const STOP_STATUSES = new Set(['stopped', 'paused', 'cancelled', 'canceled', 'inactive', 'disabled', 'archived', 'completed']);
const PROCESSING_STATUSES = new Set([
  'running', 'pausing', 'paused', 'draining', 'retrying', 'waiting_for_dependencies', 'blocked', 'completed', 'failed'
]);

function statusOf(value) {
  return String(value || '').trim().toLowerCase();
}

function backoff(attempt, config) {
  const baseDelay = Math.min(config.retryMaxDelayMs, config.retryBaseMs * (2 ** Math.max(0, attempt - 1)));
  if (config.retryMaxDelayMs <= baseDelay) return baseDelay;
  const jitter = Math.floor(Math.random() * Math.max(1, Math.min(config.retryBaseMs, Math.floor(baseDelay * 0.15))));
  return Math.min(config.retryMaxDelayMs, baseDelay + jitter);
}

function roundRobinByExternalId(batches) {
  if (batches.length <= 1) return batches;
  const buckets = new Map();
  for (const batch of batches) {
    if (!buckets.has(batch.externalId)) buckets.set(batch.externalId, []);
    buckets.get(batch.externalId).push(batch);
  }
  const queues = [...buckets.values()];
  const ordered = [];
  let index = 0;
  for (;;) {
    let added = false;
    for (const queue of queues) {
      if (index < queue.length) {
        ordered.push(queue[index]);
        added = true;
      }
    }
    if (!added) break;
    index += 1;
  }
  return ordered;
}

function createService({
  repository,
  remote = null,
  scheduler = null,
  extractor = null,
  config,
  clock = () => new Date(),
  logger = null
}) {
  let timer = null;
  let ticking = null;
  let cleanupTimer = null;
  let cleaning = null;

  function nowDate() {
    const value = clock();
    return value instanceof Date ? value : new Date(value);
  }

  async function anomaly(fields) {
    await repository.insertAnomaly({ ...fields, now: fields.now || nowDate() });
  }

  async function syncList(now) {
    let page;
    try {
      page = await remote.listCopilots();
    } catch (error) {
      await anomaly({ code: 'remote_list_failed', message: error.message, details: { retryable: true }, now });
      return { ok: false, reason: error.code || 'list_failed' };
    }
    const items = Array.isArray(page?.data) ? page.data : null;
    if (!items) {
      await anomaly({ code: 'remote_list_malformed', message: 'GET /copilots did not return a data array', now });
      return { ok: false, reason: 'malformed' };
    }
    const seen = [];
    for (const item of items) {
      if (item?.id === undefined || item?.id === null || item.id === '') continue;
      const externalId = String(item.id);
      seen.push(externalId);
      const parsed = parseTargetAudience(item.targetAudience, { externalId });
      const subscriptionId = item.subscription?.id === undefined || item.subscription?.id === null
        ? null
        : String(item.subscription.id);
      await repository.upsertExternalCopilot({
        externalId,
        remoteStatus: item.status || null,
        searchQuery: parsed.ok ? parsed.searchQuery : null,
        targetAudience: item.targetAudience || {},
        subscriptionId,
        scopeError: parsed.ok ? null : { reason: parsed.reason, details: parsed.details },
        now
      });
      if (item.subscription && subscriptionId) {
        await repository.upsertSubscription(item.subscription, now);
      }
      if (STOP_STATUSES.has(statusOf(item.status))) {
        await repository.patchExternal(externalId, { stop: true, remoteStatus: item.status }, now);
        await stopChildren(externalId, now);
        continue;
      }
      if (!parsed.ok) {
        await anomaly({
          externalId,
          code: 'malformed_scope',
          message: parsed.reason,
          details: parsed.details,
          now
        });
        continue;
      }
      if (!START_STATUSES.has(statusOf(item.status))) continue;
      for (const scope of parsed.scopes) {
        await repository.upsertChild(scope, now);
      }
    }
    return { ok: true, seen };
  }

  async function ensureChildren(now) {
    const parents = await repository.listExternalCopilots();
    for (const parent of parents) {
      if (parent.remoteStoppedAt || parent.quotaExhaustedAt || parent.completedAnnouncedAt || !START_STATUSES.has(statusOf(parent.remoteStatus))) continue;
      const children = await repository.listChildren(parent.externalId);
      for (const child of children) {
        if (child.m08CopilotId) continue;
        try {
          const created = await scheduler.registerCopilot({
            copilotId: child.childId,
            idempotencyKey: child.childId,
            name: child.city ? `${child.keyword} ${child.city}` : `${child.keyword} ${child.countryCode}`,
            country: child.countryCode,
            ...(child.city ? { city: child.city } : {}),
            keyword: child.keyword,
            completionConditions: {
              includeSocial: config.includeSocial,
              schedulingGroup: child.schedulingGroup
            }
          });
          await repository.updateChild(child.childId, {
            m08CopilotId: created.copilotId || child.childId,
            status: 'registered'
          }, now);
        } catch (error) {
          await anomaly({
            externalId: parent.externalId,
            childId: child.childId,
            code: 'm08_register_failed',
            message: error.message,
            details: { retryable: true },
            now
          });
        }
      }
    }
  }

  async function pollStatuses(now) {
    const parents = await repository.listExternalCopilots();
    for (const parent of parents) {
      if (parent.completedAnnouncedAt) continue;
      const last = parent.lastStatusPollAt ? new Date(parent.lastStatusPollAt).getTime() : 0;
      if (now.getTime() - last < config.statusPollIntervalMs) continue;
      let body;
      try {
        body = await remote.getStatus(parent.externalId);
      } catch (error) {
        await repository.patchExternal(parent.externalId, {
          polled: true,
          lastError: { code: error.code || 'status_failed', message: error.message }
        }, now);
        await anomaly({
          externalId: parent.externalId,
          code: error.code === 'DEPENDENCY_TIMEOUT' ? 'remote_status_timeout' : 'remote_status_failed',
          message: error.message,
          details: { retryable: true, treatedAsCancellation: false },
          now
        });
        continue;
      }
      const remoteStatus = statusOf(body?.status);
      if (!remoteStatus) {
        await repository.patchExternal(parent.externalId, { polled: true }, now);
        await anomaly({
          externalId: parent.externalId,
          code: 'remote_status_malformed',
          message: 'Status response had no status',
          details: { treatedAsCancellation: false },
          now
        });
        continue;
      }
      if (STOP_STATUSES.has(remoteStatus)) {
        await repository.patchExternal(parent.externalId, { remoteStatus, stop: true, polled: true }, now);
        await stopChildren(parent.externalId, now, 'remote_paused');
      } else if (START_STATUSES.has(remoteStatus)) {
        const patch = {
          remoteStatus, clearStop: true, polled: true
        };
        if (body?.quota && Number.isInteger(body.quota.limit)) {
          patch.quotaLimit = body.quota.limit;
          if (Number.isInteger(body.quota.imported)) patch.quotaImported = body.quota.imported;
          if (Number.isInteger(body.quota.remaining)) patch.quotaRemaining = body.quota.remaining;
        }
        await repository.patchExternal(parent.externalId, patch, now);
        if (parent.quotaExhaustedAt) {
          // T14.3: Quota exhaustion completes the parent; a later quota increase
          // must NOT automatically reopen it. Retry any pending child completion.
          await completeChildrenForQuota(parent.externalId, now);
        } else {
          await resumeChildren(parent.externalId, now);
        }
      } else {
        await repository.patchExternal(parent.externalId, { remoteStatus, polled: true }, now);
        await anomaly({
          externalId: parent.externalId,
          code: 'remote_status_unrecognized',
          message: `Unrecognized remote status ${body.status}`,
          details: { treatedAsCancellation: false },
          now
        });
      }
    }
  }

  async function stopChildren(externalId, now, pauseStatus = 'remote_paused') {
    const children = await repository.listChildren(externalId);
    await Promise.all(children.map(async child => {
      if (!child.m08CopilotId || child.remotePaused) return;
      try {
        await scheduler.pauseCopilot(child.m08CopilotId);
        await repository.updateChild(child.childId, { remotePaused: true, status: pauseStatus }, now);
      } catch (error) {
        await anomaly({
          externalId, childId: child.childId, code: 'm08_pause_failed', message: error.message, now
        });
      }
    }));
  }

  async function completeChildrenForQuota(externalId, now) {
    const children = await repository.listChildren(externalId);
    let allCompleted = children.length > 0;
    for (const child of children) {
      if (!child.m08CopilotId) {
        allCompleted = false;
        continue;
      }
      if (child.status === 'completed') continue;
      try {
        if (typeof scheduler.completeCopilot === 'function') {
          const res = await scheduler.completeCopilot(child.m08CopilotId, { reason: 'quota_reached' });
          const st = statusOf(res?.status);
          if (st === 'completed') {
            await repository.updateChild(child.childId, { remotePaused: false, status: 'completed' }, now);
          } else {
            const detail = await scheduler.getCopilot(child.m08CopilotId);
            if (statusOf(detail?.status) === 'completed') {
              await repository.updateChild(child.childId, { remotePaused: false, status: 'completed' }, now);
            } else {
              allCompleted = false;
            }
          }
        } else {
          await scheduler.pauseCopilot(child.m08CopilotId);
          await repository.updateChild(child.childId, { remotePaused: true, status: 'quota_paused' }, now);
          allCompleted = false;
        }
      } catch (error) {
        allCompleted = false;
        await anomaly({
          externalId, childId: child.childId, code: 'm08_complete_failed', message: error.message,
          details: { reason: 'quota_reached', retryable: true }, now
        });
      }
    }
    return allCompleted;
  }

  async function resumeChildren(externalId, now, { onlyQuotaPaused = false } = {}) {
    const children = await repository.listChildren(externalId);
    for (const child of children) {
      if (!child.remotePaused || !child.m08CopilotId) continue;
      if (onlyQuotaPaused && child.status !== 'quota_paused') continue;
      try {
        await scheduler.resumeCopilot(child.m08CopilotId);
        await repository.updateChild(child.childId, { remotePaused: false, status: 'registered' }, now);
      } catch (error) {
        await anomaly({
          externalId, childId: child.childId, code: 'm08_resume_failed', message: error.message, now
        });
      }
    }
  }

  async function announceRunning(now) {
    const parents = await repository.listExternalCopilots();
    for (const parent of parents) {
      if (parent.runningAnnouncedAt || parent.remoteStoppedAt) continue;
      const children = await repository.listChildren(parent.externalId);
      let started = false;
      for (const child of children) {
        if (!child.m08CopilotId) continue;
        try {
          const detail = await scheduler.getCopilot(child.m08CopilotId);
          if (detail?.startedAt || PROCESSING_STATUSES.has(statusOf(detail?.status))) started = true;
        } catch (error) {
          await anomaly({
            externalId: parent.externalId, childId: child.childId,
            code: 'm08_status_failed', message: error.message, now
          });
        }
      }
      if (!started) continue;
      try {
        await remote.markRunning(parent.externalId);
        await repository.patchExternal(parent.externalId, { announceRunning: true }, now);
      } catch (error) {
        await anomaly({
          externalId: parent.externalId, code: 'remote_running_failed', message: error.message, now
        });
      }
    }
  }

  async function syncChildLeads(child, parent, now) {
    if (!child.m08CopilotId || child.remotePaused || parent.remoteStoppedAt || parent.quotaExhaustedAt) return { scanned: 0, inserted: 0, complete: false };
    const cursor = { ...(child.leadCursor || {}) };
    const revisionResult = typeof scheduler.getLeadRevision === 'function'
      ? await scheduler.getLeadRevision(child.m08CopilotId) : null;
    const revision = revisionResult?.revision === undefined || revisionResult?.revision === null
      ? null : String(revisionResult.revision);
    if (revision !== null && cursor.scanComplete && cursor.revision === revision) {
      return { scanned: 0, inserted: 0, complete: true, unchanged: true };
    }
    let afterEmailId = cursor.afterEmailId || null;
    let inserted = 0;
    let scanned = 0;
    let complete = false;
    for (let page = 0; page < config.leadPagesPerTick; page += 1) {
      const result = await scheduler.listLeads(child.m08CopilotId, {
        limit: config.leadPageSize,
        afterEmailId
      });
      const items = Array.isArray(result?.items) ? result.items : [];
      for (const lead of items) {
        scanned += 1;
        let payload = deliveryPayload(lead, child.sourceQuery);
        if (!payload) {
          await anomaly({
            externalId: parent.externalId,
            childId: child.childId,
            code: 'lead_missing_required_fields',
            message: 'Qualified lead is missing companyName or email',
            details: { businessId: lead.businessId || null, emailId: lead.emailId || null },
            now
          });
          continue;
        }
        if (extractor && lead.businessId && (!payload.phone || !payload.address || !payload.placeId)) {
          try {
            const business = await extractor.getBusiness(lead.businessId);
            payload = enrichPayload(payload, business?.business || business);
          } catch (error) {
            await anomaly({
              externalId: parent.externalId,
              childId: child.childId,
              code: 'lead_enrichment_unavailable',
              message: error.message,
              details: { businessId: lead.businessId },
              now
            });
          }
        }
        const key = dedupeKey({
          email: payload.email,
          companyName: payload.companyName,
          businessId: lead.businessId
        });
        const saved = await repository.insertCandidate({
          externalId: parent.externalId,
          childId: child.childId,
          businessId: lead.businessId || null,
          emailId: lead.emailId || null,
          dedupeKey: key,
          companyName: payload.companyName,
          email: payload.email,
          payload,
          now
        });
        if (saved.inserted) inserted += 1;
      }
      const last = items[items.length - 1];
      if (!last || items.length < config.leadPageSize) {
        complete = true;
        afterEmailId = null;
        break;
      }
      afterEmailId = result.nextAfterEmailId || last.emailId;
    }
    await repository.updateChild(child.childId, {
      leadCursor: {
        afterEmailId,
        scanComplete: complete,
        scanStartedAt: cursor.scanComplete ? now.toISOString() : (cursor.scanStartedAt || now.toISOString()),
        scanFinishedAt: complete ? now.toISOString() : null,
        revision: cursor.scanComplete ? revision : (cursor.revision ?? revision)
      }
    }, now);
    return { scanned, inserted, complete };
  }

  async function syncLeads(now) {
    const parents = await repository.listExternalCopilots();
    for (const parent of parents) {
      if (parent.remoteStoppedAt) continue;
      const children = await repository.listChildren(parent.externalId);
      for (const child of children) {
        try {
          const progress = await syncChildLeads(child, parent, now);
          logger?.debug?.({ externalId: parent.externalId, childId: child.childId,
            m08CopilotId: child.m08CopilotId, remotePaused: child.remotePaused,
            ...progress }, 'EmailCopilot lead scan checkpoint');
          if (progress.scanned || progress.inserted) logger?.info?.({
            externalId: parent.externalId, childId: child.childId,
            m08CopilotId: child.m08CopilotId, ...progress
          }, 'EmailCopilot lead membership synchronized');
        } catch (error) {
          await anomaly({
            externalId: parent.externalId,
            childId: child.childId,
            code: 'lead_sync_failed',
            message: error.message,
            now
          });
        }
      }
    }
  }

  async function enqueueBatches(now) {
    const parents = await repository.listExternalCopilots();
    for (const parent of parents) {
      if (parent.remoteStoppedAt) continue;
      const children = await repository.listChildren(parent.externalId);
      let finished = children.length > 0;
      for (const child of children) {
        if (!child.m08CopilotId || statusOf((await scheduler.getCopilot(child.m08CopilotId))?.status) !== 'completed') {
          finished = false;
          break;
        }
      }
      const batchSize = Math.min(100, config.deliveryBatchSize);
      for (;;) {
        const pending = await repository.listPendingCandidates(parent.externalId, batchSize);
        if (!pending.length) break;
        const oldest = new Date(pending[0].createdAt).getTime();
        if (pending.length < batchSize && !finished && now.getTime() - oldest < 60000) {
          logger?.debug?.({ externalId: parent.externalId, pending: pending.length,
            oldestCandidateAt: pending[0].createdAt, batchSize },
          'EmailCopilot partial lead batch is waiting for its delivery window');
          break;
        }
        await repository.createBatch({ externalId: parent.externalId, candidates: pending, now });
        if (pending.length < batchSize) break;
      }
    }
  }

  async function deliverDue(now) {
    const batches = roundRobinByExternalId(await repository.listDueBatches(now));
    for (const batch of batches) {
      const parent = await repository.getExternalCopilot(batch.externalId);
      if (parent?.remoteStoppedAt || parent?.quotaExhaustedAt) continue;
      const leads = batch.requestBody?.leads || [];
      const attempt = batch.attempt + 1;
      const batchAgeMs = batch.createdAt
        ? Math.max(0, now.getTime() - new Date(batch.createdAt).getTime())
        : null;
      const startedAt = Date.now();
      try {
        const response = await remote.submitLeads(batch.externalId, leads);
        const durationMs = Date.now() - startedAt;
        const result = acknowledgement(leads.length, response);
        if (result.accounted) {
          const hasQuotaRejected = Number.isInteger(result.quotaRejected) && result.quotaRejected > 0;
          const externalQuota = (result.quotaExhausted || Number.isInteger(result.quotaLimit) || Number.isInteger(result.quotaRemaining))
            ? {
                quotaExhausted: Boolean(result.quotaExhausted),
                quotaLimit: Number.isInteger(result.quotaLimit) ? result.quotaLimit : null,
                quotaImported: Number.isInteger(result.quotaLimit) && Number.isInteger(result.quotaRemaining)
                  ? Math.max(0, result.quotaLimit - result.quotaRemaining)
                  : null,
                quotaRemaining: Number.isInteger(result.quotaRemaining) ? result.quotaRemaining : (result.quotaExhausted ? 0 : null)
              }
            : null;
          await repository.saveBatchResult(batch.batchId, {
            countAttempt: true,
            status: hasQuotaRejected ? 'partial' : 'acknowledged',
            responseBody: response,
            imported: result.imported,
            duplicates: result.duplicates,
            ...(result.quotaRejected !== undefined ? { quotaRejected: result.quotaRejected } : {}),
            ...(hasQuotaRejected ? { error: { reason: 'quota_exhausted', category: 'quota', quotaRejected: result.quotaRejected } } : {}),
            ...(externalQuota ? { externalQuota } : {}),
            candidateStatus: hasQuotaRejected ? 'held_partial' : 'acknowledged'
          }, now);
          if (result.quotaExhausted) {
            await completeChildrenForQuota(batch.externalId, now);
            await anomaly({
              externalId: batch.externalId,
              code: 'quota_exhausted',
              message: 'External backend quota reached; completing parent and children with reason quota_reached',
              details: {
                batchId: batch.batchId,
                completionReason: 'quota_reached',
                imported: result.imported,
                duplicates: result.duplicates,
                quotaRejected: result.quotaRejected || 0,
                quotaLimit: result.quotaLimit ?? null,
                quotaRemaining: 0
              },
              now
            });
          }
          logger?.info?.({
            service: 'email-copilot',
            eventCategory: 'delivery',
            externalId: batch.externalId, batchId: batch.batchId,
            attempt, durationMs, batchAgeMs, dueBatchCount: batches.length,
            submitted: leads.length,
            imported: result.imported, duplicates: result.duplicates,
            ...(result.quotaRejected !== undefined ? { quotaRejected: result.quotaRejected } : {}),
            classification: result.quotaExhausted ? 'quota_exhausted' : 'acknowledged'
          }, result.quotaExhausted ? 'EmailCopilot lead batch hit quota exhaustion' : 'EmailCopilot lead batch acknowledged');
        } else {
          await repository.saveBatchResult(batch.batchId, {
            countAttempt: true,
            status: 'partial',
            responseBody: response,
            imported: result.imported,
            duplicates: result.duplicates,
            error: { reason: result.reason, category: 'partial' },
            candidateStatus: 'held_partial'
          }, now);
          logger?.warn?.({
            externalId: batch.externalId, batchId: batch.batchId,
            attempt, durationMs, submitted: leads.length,
            imported: result.imported, duplicates: result.duplicates,
            classification: 'partial', reason: result.reason
          }, 'EmailCopilot lead batch partially acknowledged; held for reconciliation');
          await anomaly({
            externalId: batch.externalId,
            code: 'delivery_partial',
            message: result.reason,
            details: { batchId: batch.batchId, submitted: leads.length, imported: result.imported, duplicates: result.duplicates },
            now
          });
        }
      } catch (error) {
        const durationMs = Date.now() - startedAt;
        const isPermanent = error.retryable === false;
        const isAmbiguous = error.code === 'DEPENDENCY_TIMEOUT' ||
          error.statusCode === 408 || error.statusCode === 504 ||
          error.details?.status === 408 || error.details?.status === 504;
        if (isPermanent) {
          await repository.saveBatchResult(batch.batchId, {
            countAttempt: true,
            status: 'failed',
            error: {
              message: error.message,
              code: error.code || 'delivery_permanent_error',
              statusCode: error.statusCode || error.details?.status || null,
              category: 'permanent'
            },
            candidateStatus: 'failed'
          }, now);
          logger?.error?.({
            externalId: batch.externalId, batchId: batch.batchId,
            attempt, durationMs, submitted: leads.length,
            statusCode: error.statusCode || error.details?.status || null,
            code: error.code || 'delivery_permanent_error',
            classification: 'permanent_failure'
          }, 'EmailCopilot lead batch failed permanently; will not retry');
          await anomaly({
            externalId: batch.externalId,
            code: 'delivery_permanent_failure',
            message: error.message,
            details: {
              batchId: batch.batchId,
              attempt,
              statusCode: error.statusCode || error.details?.status || null,
              code: error.code || 'delivery_permanent_error'
            },
            now
          });
          continue;
        }
        const next = new Date(now.getTime() + backoff(attempt, config));
        const category = isAmbiguous ? 'ambiguous' : 'transient';
        await repository.saveBatchResult(batch.batchId, {
          countAttempt: true,
          status: 'retry',
          error: {
            message: error.message,
            code: error.code || 'delivery_failed',
            statusCode: error.statusCode || error.details?.status || null,
            category,
            ambiguous: isAmbiguous
          },
          nextAttemptAt: next
        }, now);
        logger?.warn?.({
          externalId: batch.externalId, batchId: batch.batchId,
          attempt, durationMs, submitted: leads.length,
          statusCode: error.statusCode || error.details?.status || null,
          code: error.code || 'delivery_failed',
          classification: category,
          ambiguous: isAmbiguous,
          nextAttemptAt: next.toISOString()
        }, isAmbiguous
          ? 'EmailCopilot lead batch timed out with ambiguous acknowledgement; scheduling retry preserving batch identity'
          : 'EmailCopilot lead batch delivery failed transiently; scheduling retry');
        await anomaly({
          externalId: batch.externalId,
          code: isAmbiguous ? 'delivery_ambiguous_timeout' : 'delivery_retry',
          message: error.message,
          details: {
            batchId: batch.batchId, attempt, category, ambiguous: isAmbiguous,
            nextAttemptAt: next.toISOString()
          },
          now
        });
      }
    }
  }

  async function maybeComplete(now) {
    const parents = await repository.listExternalCopilots();
    for (const parent of parents) {
      if (parent.completedAnnouncedAt) continue;
      if (parent.quotaExhaustedAt) {
        const ambiguous = await repository.countAmbiguousQuotaBatches(parent.externalId);
        if (ambiguous) {
          logger?.warn?.({ externalId: parent.externalId, ambiguousBatches: ambiguous },
            'Quota completion deferred because delivery acknowledgements remain ambiguous');
          continue;
        }
        const allQuotaCompleted = await completeChildrenForQuota(parent.externalId, now);
        if (!allQuotaCompleted) continue;
        try {
          await remote.markComplete(parent.externalId);
          await repository.patchExternal(parent.externalId, { announceComplete: true }, now);
          logger?.info?.({
            externalId: parent.externalId,
            completionReason: 'quota_reached',
            decision: 'completion_announced'
          }, 'Parent completion announced after backend quota was reached');
        } catch (error) {
          await anomaly({
            externalId: parent.externalId,
            code: 'remote_complete_failed',
            message: error.message,
            details: { completionReason: 'quota_reached', retryable: true },
            now
          });
        }
        continue;
      }
      if (parent.remoteStoppedAt || !parent.runningAnnouncedAt) continue;
      const children = await repository.listChildren(parent.externalId);
      if (!children.length) continue;
      let allCompleted = true;
      let latestCompletion = null;
      for (const child of children) {
        if (!child.m08CopilotId) {
          allCompleted = false;
          break;
        }
        const detail = await scheduler.getCopilot(child.m08CopilotId);
        if (statusOf(detail?.status) !== 'completed') {
          allCompleted = false;
          break;
        }
        const finished = detail.finishedAt ? new Date(detail.finishedAt).getTime() : now.getTime();
        latestCompletion = latestCompletion === null ? finished : Math.max(latestCompletion, finished);
      }
      if (!allCompleted) continue;
      const scansReady = children.every((child) => {
        const cursor = child.leadCursor || {};
        if (!cursor.scanComplete || !cursor.scanFinishedAt) return false;
        return new Date(cursor.scanFinishedAt).getTime() >= latestCompletion;
      });
      if (!scansReady) {
        for (const child of children) {
          const cursor = child.leadCursor || {};
          if (!cursor.scanComplete || !cursor.scanFinishedAt || new Date(cursor.scanFinishedAt).getTime() < latestCompletion) {
            await repository.updateChild(child.childId, {
              leadCursor: { afterEmailId: null, scanComplete: false, scanStartedAt: now.toISOString() }
            }, now);
          }
        }
        continue;
      }
      const blocking = await repository.countBlockingDeliveries(parent.externalId);
      if (blocking.candidates || blocking.batches) {
        logger?.debug?.({
          externalId: parent.externalId,
          blockingCandidates: blocking.candidates,
          blockingBatches: blocking.batches,
          decision: 'completion_deferred_pending_deliveries'
        }, 'Parent completion deferred while deliveries remain pending or unresolved');
        continue;
      }
      try {
        await remote.markComplete(parent.externalId);
        await repository.patchExternal(parent.externalId, { announceComplete: true }, now);
        logger?.info?.({
          externalId: parent.externalId,
          decision: 'completion_announced'
        }, 'Parent completion announced after all processing and deliveries completed');
      } catch (error) {
        await anomaly({
          externalId: parent.externalId,
          code: 'remote_complete_failed',
          message: error.message,
          now
        });
      }
    }
  }

  async function tick({ reason = 'interval' } = {}) {
    if (ticking) return ticking;
    ticking = (async () => {
      const now = nowDate();
      if (!config.enabled) return { enabled: false, reason };
      if (!remote || !scheduler) throw new DependencyError('EmailCopilot and M08 clients are required');
      const listed = await syncList(now);
      await ensureChildren(now);
      await pollStatuses(now);
      await announceRunning(now);
      await syncLeads(now);
      await enqueueBatches(now);
      await deliverDue(now);
      await maybeComplete(now);
      await repository.setCheckpoint('last_tick', { reason, at: now.toISOString(), listed: listed.ok }, now);
      return { enabled: true, reason, listed };
    })().finally(() => { ticking = null; });
    return ticking;
  }

  async function cleanup() {
    if (cleaning) return cleaning;
    if (!config.enabled || typeof repository.cleanupCompletedParentBatch !== 'function') return null;
    cleaning = (async () => {
      const max = config.cleanupDryRun ? 1 : config.cleanupBatchesPerRun;
      for (let i = 0; i < max; i += 1) {
        const result = await repository.cleanupCompletedParentBatch({
          batchSize: config.cleanupBatchSize,
          dryRun: config.cleanupDryRun,
          now: nowDate()
        });
        if (!result) return;
        logger?.info?.({ ...result, component: 'completion_cleanup' }, 'Completion cleanup batch');
        if (config.cleanupDryRun || result.nextPhase === 'done') return;
      }
    })().finally(() => { cleaning = null; });
    return cleaning;
  }

  function start() {
    if (!config.enabled || timer) return { started: false, enabled: config.enabled };
    timer = setInterval(() => {
      tick({ reason: 'interval' }).catch((error) => logger?.error?.({ err: error }, 'EmailCopilot tick failed'));
    }, config.pollIntervalMs);
    timer.unref?.();
    cleanupTimer = setInterval(() => {
      cleanup().catch((error) => logger?.error?.({ err: error, component: 'completion_cleanup' }, 'Completion cleanup failed'));
    }, config.cleanupIntervalMs);
    cleanupTimer.unref?.();
    cleanup().catch((error) => logger?.error?.({ err: error, component: 'completion_cleanup' }, 'Completion cleanup failed'));
    return { started: true, enabled: true };
  }

  async function stop() {
    if (timer) clearInterval(timer);
    timer = null;
    if (cleanupTimer) clearInterval(cleanupTimer);
    cleanupTimer = null;
    if (ticking) await ticking.catch(() => {});
    if (cleaning) await cleaning.catch(() => {});
  }

  async function getHealth() {
    await repository.ping();
    return {
      status: 'ok',
      service: 'email-copilot',
      enabled: config.enabled,
      apiKeyConfigured: Boolean(config.apiKey)
    };
  }

  return {
    tick,
    cleanup,
    start,
    stop,
    getHealth,
    START_STATUSES,
    STOP_STATUSES
  };
}

module.exports = { createService, START_STATUSES, STOP_STATUSES, PROCESSING_STATUSES };
