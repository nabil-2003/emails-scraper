'use strict';

const { randomUUID } = require('node:crypto');

function createMemoryRepository() {
  const state = {
    externals: new Map(),
    subscriptions: new Map(),
    children: new Map(),
    candidates: new Map(),
    batches: new Map(),
    anomalies: [],
    checkpoints: new Map()
  };

  function copy(value) {
    return value === undefined ? value : JSON.parse(JSON.stringify(value));
  }

  return {
    state,
    async ping() { return true; },
    async upsertExternalCopilot(record) {
      const existing = state.externals.get(record.externalId) || {
        externalId: record.externalId,
        createdAt: record.now
      };
      const next = {
        ...existing,
        remoteStatus: record.remoteStatus || null,
        searchQuery: record.searchQuery || existing.searchQuery || null,
        targetAudience: copy(record.targetAudience || {}),
        subscriptionId: record.subscriptionId || existing.subscriptionId || null,
        scopeError: record.scopeError ? copy(record.scopeError) : null,
        lastSeenAt: record.now,
        updatedAt: record.now
      };
      state.externals.set(record.externalId, next);
      return copy(next);
    },
    async listExternalCopilots() {
      return [...state.externals.values()].sort((a, b) => a.externalId.localeCompare(b.externalId)).map(copy);
    },
    async getExternalCopilot(externalId) {
      return copy(state.externals.get(externalId) || null);
    },
    async patchExternal(externalId, patch, now) {
      const current = state.externals.get(externalId);
      if (!current) return null;
      if (patch.remoteStatus) current.remoteStatus = patch.remoteStatus;
      if (patch.announceRunning) current.runningAnnouncedAt = now;
      if (patch.announceComplete) current.completedAnnouncedAt = now;
      if (patch.stop) current.remoteStoppedAt = now;
      if (patch.clearStop) current.remoteStoppedAt = null;
      if (patch.quotaExhausted) current.quotaExhaustedAt = now;
      if (patch.clearQuotaExhausted) current.quotaExhaustedAt = null;
      if (Number.isInteger(patch.quotaLimit)) current.quotaLimit = patch.quotaLimit;
      if (Number.isInteger(patch.quotaImported)) current.quotaImported = patch.quotaImported;
      if (Number.isInteger(patch.quotaRemaining)) current.quotaRemaining = patch.quotaRemaining;
      if (patch.polled) current.lastStatusPollAt = now;
      if (patch.lastError) current.lastError = copy(patch.lastError);
      current.updatedAt = now;
      return copy(current);
    },
    async upsertSubscription(subscription, now) {
      const id = String(subscription.id);
      state.subscriptions.set(id, {
        subscriptionId: id,
        planId: subscription.planId || null,
        limits: copy(subscription.limits || {}),
        usage: copy(subscription.usage || {}),
        payload: copy(subscription),
        updatedAt: now
      });
      return copy(state.subscriptions.get(id));
    },
    async listSubscriptions() {
      return [...state.subscriptions.values()].map((item) => ({
        ...copy(item),
        externalIds: [...state.externals.values()]
          .filter((external) => external.subscriptionId === item.subscriptionId)
          .map((external) => external.externalId)
      }));
    },
    async upsertChild(scope, now) {
      const existing = [...state.children.values()].find((child) =>
        child.externalId === scope.externalId && child.scopeKey === scope.scopeKey
      );
      const child = existing || {
        childId: scope.childId,
        externalId: scope.externalId,
        scopeKey: scope.scopeKey,
        countryCode: scope.countryCode,
        countryInput: scope.countryInput,
        city: scope.city,
        cityKey: scope.cityKey,
        status: 'pending',
        remotePaused: false,
        leadCursor: {},
        createdAt: now
      };
      child.keyword = scope.keyword;
      child.sourceQuery = scope.sourceQuery;
      child.schedulingGroup = scope.schedulingGroup;
      child.updatedAt = now;
      state.children.set(child.childId, child);
      return copy(child);
    },
    async listChildren(externalId = null) {
      return [...state.children.values()]
        .filter((child) => !externalId || child.externalId === externalId)
        .sort((a, b) => a.scopeKey.localeCompare(b.scopeKey))
        .map(copy);
    },
    async updateChild(childId, patch, now) {
      const child = state.children.get(childId);
      if (!child) return null;
      if (patch.m08CopilotId) child.m08CopilotId = patch.m08CopilotId;
      if (patch.status) child.status = patch.status;
      if (patch.remotePaused !== undefined && patch.remotePaused !== null) child.remotePaused = patch.remotePaused;
      if (patch.leadCursor) child.leadCursor = copy(patch.leadCursor);
      child.updatedAt = now;
      return copy(child);
    },
    async insertCandidate(record) {
      const existing = [...state.candidates.values()].find((item) =>
        item.externalId === record.externalId && item.dedupeKey === record.dedupeKey
      );
      if (existing) return { inserted: false, candidate: null };
      const candidate = {
        candidateId: record.candidateId || randomUUID(),
        externalId: record.externalId,
        childId: record.childId,
        businessId: record.businessId || null,
        emailId: record.emailId || null,
        dedupeKey: record.dedupeKey,
        companyName: record.companyName,
        email: record.email,
        payload: copy(record.payload),
        status: 'pending',
        batchId: null,
        createdAt: new Date(record.now || Date.now()).toISOString()
      };
      state.candidates.set(candidate.candidateId, candidate);
      return { inserted: true, candidate: copy(candidate) };
    },
    async listPendingCandidates(externalId, limit = 100) {
      return [...state.candidates.values()]
        .filter((item) => item.externalId === externalId && item.status === 'pending')
        .sort((a, b) => a.createdAt.localeCompare(b.createdAt) || a.candidateId.localeCompare(b.candidateId))
        .slice(0, limit)
        .map(copy);
    },
    async createBatch({ batchId = randomUUID(), externalId, candidates, now }) {
      const batch = {
        batchId,
        externalId,
        attempt: 0,
        status: 'pending',
        requestBody: { leads: candidates.map((item) => item.payload) },
        responseBody: null,
        imported: null,
        duplicates: null,
        quotaRejected: null,
        error: null,
        nextAttemptAt: now,
        createdAt: now,
        updatedAt: now,
        acknowledgedAt: null
      };
      state.batches.set(batchId, batch);
      for (const candidate of candidates) {
        const stored = state.candidates.get(candidate.candidateId);
        if (stored && stored.status === 'pending') {
          stored.status = 'batched';
          stored.batchId = batchId;
        }
      }
      return copy(batch);
    },
    async listDueBatches(now) {
      const time = new Date(now).getTime();
      return [...state.batches.values()]
        .filter((batch) => ['pending', 'retry'].includes(batch.status) &&
          (!batch.nextAttemptAt || new Date(batch.nextAttemptAt).getTime() <= time))
        .map(copy);
    },
    async saveBatchResult(batchId, patch, now) {
      const batch = state.batches.get(batchId);
      if (!batch) return null;
      if (patch.countAttempt) batch.attempt += 1;
      batch.status = patch.status;
      batch.responseBody = patch.responseBody ? copy(patch.responseBody) : batch.responseBody;
      batch.imported = patch.imported ?? batch.imported;
      batch.duplicates = patch.duplicates ?? batch.duplicates;
      batch.quotaRejected = patch.quotaRejected ?? batch.quotaRejected;
      batch.error = patch.error ? copy(patch.error) : batch.error;
      batch.nextAttemptAt = patch.nextAttemptAt || null;
      if (patch.status === 'acknowledged') batch.acknowledgedAt = now;
      batch.updatedAt = now;
      if (patch.externalQuota) {
        const current = state.externals.get(batch.externalId);
        if (current) {
          if (patch.externalQuota.quotaExhausted) current.quotaExhaustedAt = now;
          if (patch.externalQuota.clearQuotaExhausted) current.quotaExhaustedAt = null;
          if (Number.isInteger(patch.externalQuota.quotaLimit)) current.quotaLimit = patch.externalQuota.quotaLimit;
          if (Number.isInteger(patch.externalQuota.quotaImported)) current.quotaImported = patch.externalQuota.quotaImported;
          if (Number.isInteger(patch.externalQuota.quotaRemaining)) current.quotaRemaining = patch.externalQuota.quotaRemaining;
          current.updatedAt = now;
        }
        if (patch.externalQuota.quotaExhausted) {
          for (const other of state.batches.values()) {
            if (other.externalId !== batch.externalId ||
                !['pending', 'retry'].includes(other.status) || other.error?.ambiguous) continue;
            other.status = 'partial';
            other.error = { reason: 'quota_exhausted_before_delivery', category: 'quota' };
            other.nextAttemptAt = null;
            other.updatedAt = now;
          }
          for (const candidate of state.candidates.values()) {
            if (candidate.externalId !== batch.externalId ||
                !['pending', 'batched'].includes(candidate.status)) continue;
            const other = candidate.batchId ? state.batches.get(candidate.batchId) : null;
            if (!other || other.error?.reason === 'quota_exhausted_before_delivery') {
              candidate.status = 'held_partial';
            }
          }
        }
      }
      if (patch.candidateStatus) {
        for (const candidate of state.candidates.values()) {
          if (candidate.batchId === batchId) candidate.status = patch.candidateStatus;
        }
      }
      return copy(batch);
    },
    async countBlockingDeliveries(externalId) {
      const candidates = [...state.candidates.values()]
        .filter((item) => item.externalId === externalId && item.status !== 'acknowledged').length;
      const batches = [...state.batches.values()]
        .filter((item) => item.externalId === externalId && item.status !== 'acknowledged').length;
      return { candidates, batches };
    },
    async countAmbiguousQuotaBatches(externalId) {
      return [...state.batches.values()].filter((item) => item.externalId === externalId &&
        item.status === 'retry' && item.error?.ambiguous).length;
    },
    async listBatches(externalId) {
      return [...state.batches.values()].filter((item) => item.externalId === externalId).map(copy);
    },
    async listCandidates(externalId) {
      return [...state.candidates.values()].filter((item) => item.externalId === externalId).map(copy);
    },
    async insertAnomaly(record) {
      const anomaly = { anomalyId: state.anomalies.length + 1, ...copy(record) };
      state.anomalies.push(anomaly);
      return anomaly;
    },
    async listAnomalies({ externalId = null, limit = 100, offset = 0 } = {}) {
      return state.anomalies
        .filter((item) => !externalId || item.externalId === externalId)
        .slice(offset, offset + limit);
    },
    async setCheckpoint(key, cursor) {
      state.checkpoints.set(key, copy(cursor));
    },
    async getCheckpoint(key) {
      const cursor = state.checkpoints.get(key);
      return cursor ? { checkpointKey: key, cursor: copy(cursor) } : null;
    },
    async metrics() {
      return {
        parents: state.externals.size,
        children: state.children.size,
        pending_candidates: [...state.candidates.values()].filter((item) => item.status === 'pending').length,
        acknowledged_candidates: [...state.candidates.values()].filter((item) => item.status === 'acknowledged').length,
        partial_batches: [...state.batches.values()].filter((item) => item.status === 'partial').length,
        retryable_batches: [...state.batches.values()].filter((item) => ['pending', 'retry'].includes(item.status)).length,
        remote_stops: [...state.externals.values()].filter((item) => item.remoteStoppedAt).length,
        running_announced: [...state.externals.values()].filter((item) => item.runningAnnouncedAt).length,
        completed_announced: [...state.externals.values()].filter((item) => item.completedAnnouncedAt).length,
        subscriptions: state.subscriptions.size
      };
    }
  };
}

module.exports = { createMemoryRepository };
