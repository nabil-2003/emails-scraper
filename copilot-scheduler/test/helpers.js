'use strict';

const { randomUUID } = require('node:crypto');
const { createFixedClock } = require('../src/clock');
const { loadConfig } = require('../src/config');
const { createService } = require('../src/service');
const { createMessaging } = require('../src/messaging');

function clone(value) {
  if (value === undefined) return undefined;
  return JSON.parse(JSON.stringify(value));
}

function testConfig(overrides = {}) {
  const config = loadConfig({});
  return {
    ...config,
    ownerId: 'test-owner',
    extractionBatchSize: 1, // Legacy deterministic pipeline fixtures; batch tests override this.
    quantumMs: 600000,
    leaseMs: 30000,
    pollIntervalMs: 50,
    preemptionConfirmationTimeoutMs: 5000,
    maxRetries: 3,
    retryBaseMs: 1000,
    retryMaxDelayMs: 10000,
    ...overrides
  };
}

function createMemoryRepository({ clock = createFixedClock('2026-01-01T00:00:00.000Z') } = {}) {
  const state = {
    copilots: new Map(),
    queue: [],
    leases: new Map(),
    leader: null,
    operationLeases: new Map(),
    stages: new Map(),
    externalJobs: new Map(),
    nextExternalJobId: 1,
    checkpoints: new Map(),
    dependencyBackoff: new Map(),
    retries: new Map(),
    blocking: [],
    nextBlockingId: 1,
    businessMembers: new Map(),
    leadMembers: new Map(),
    transitions: [],
    nextTransitionId: 1,
    events: [],
    nextEventId: 1,
    anomalies: [],
    nextAnomalyId: 1,
    outbox: [],
    processed: new Set(),
    counters: new Map()
  };

  function nowDate(value) {
    return value instanceof Date ? value : new Date(value || clock.now());
  }

  function stageKey(copilotId, stage) {
    return `${copilotId}:${stage}`;
  }

  function checkpointKey(copilotId, key) {
    return `${copilotId}:${key}`;
  }

  function pushTransition(copilotId, fromState, toState, reason = null, details = {}, now) {
    const row = {
      transitionId: state.nextTransitionId++,
      copilotId,
      fromState,
      toState,
      reason,
      details: clone(details || {}),
      createdAt: nowDate(now)
    };
    state.transitions.push(row);
    return clone(row);
  }

  function pushEvent(copilotId, eventType, { stage = null, message = null, details = {}, now } = {}) {
    const row = {
      eventId: state.nextEventId++,
      copilotId,
      eventType,
      stage,
      message,
      details: clone(details || {}),
      createdAt: nowDate(now)
    };
    state.events.push(row);
    return clone(row);
  }

  function pushOutbox({ eventType, routingKey, aggregateId = null, copilotId = null, stage = null, correlationId = null, payload = {}, eventId = null, schemaVersion = 1, now }) {
    const row = {
      eventId: eventId || randomUUID(),
      eventType,
      routingKey,
      aggregateId,
      copilotId,
      stage,
      correlationId,
      schemaVersion,
      payload: clone(payload || {}),
      attempts: 0,
      lastError: null,
      createdAt: nowDate(now),
      publishedAt: null
    };
    state.outbox.push(row);
    return clone(row);
  }

  function removeQueue(copilotId) {
    state.queue = state.queue.filter((entry) => entry.copilotId !== copilotId);
  }

  function enqueue(copilotId, now) {
    const existing = state.queue.find((entry) => entry.copilotId === copilotId);
    if (existing) return clone(existing);
    const max = state.queue.reduce((value, entry) => Math.max(value, entry.position), 0);
    const entry = {
      copilotId,
      position: max + 1,
      enqueuedAt: nowDate(now),
      updatedAt: nowDate(now)
    };
    state.queue.push(entry);
    return clone(entry);
  }

  function stageJson(row) {
    return row ? clone(row) : null;
  }

  function enumerate(iterable) {
    return [...iterable];
  }

  const repository = {
    state,

    async ping() { return true; },

    async createCopilot({ copilotId, idempotencyKey = null, name = null, country, city, keyword, completionConditions = {}, now }) {
      const at = nowDate(now);
      if (idempotencyKey) {
        for (const row of state.copilots.values()) {
          if (row.idempotencyKey === idempotencyKey) return { copilot: clone(row), created: false, matchedBy: 'idempotencyKey' };
        }
      }
      if (state.copilots.has(copilotId)) {
        return { copilot: clone(state.copilots.get(copilotId)), created: false, matchedBy: 'copilotId' };
      }
      const copilot = {
        copilotId, idempotencyKey, name, country, city: city || null, keyword,
        completionConditions: clone(completionConditions || {}),
        status: 'queued', userPaused: false, pauseReason: null, cancelRequested: false,
        externalCompletionRequested: false, externalCompletionRequestedAt: null,
        completionType: null, completionReason: null, cumulativeDiscoveryMs: 0,
        currentWindowStartedAt: null, retryAfter: null, lastError: null, blockingReason: null,
        createdAt: at, updatedAt: at, startedAt: null, finishedAt: null
      };
      state.copilots.set(copilotId, copilot);
      for (const stage of ['geographic', 'search_plan', 'coverage', 'deduplication', 'extraction']) {
        state.stages.set(stageKey(copilotId, stage), {
          copilotId, stage, status: 'pending', externalId: null, checkpoint: {}, metrics: {},
          attemptCount: 0, lastError: null, startedAt: null, completedAt: null, updatedAt: at
        });
      }
      enqueue(copilotId, at);
      pushTransition(copilotId, null, 'queued', 'registered', { idempotencyKey }, at);
      pushEvent(copilotId, 'copilot.registered', {
        message: 'Copilot registered and appended to the scheduling queue',
        details: { country, city, keyword }, now: at
      });
      pushOutbox({ eventType: 'copilot.registered', routingKey: 'copilot.schedule', aggregateId: copilotId, copilotId, payload: { copilotId, status: 'queued' }, now: at });
      return { copilot: clone(copilot), created: true, matchedBy: null };
    },

    async getCopilot(copilotId) {
      const row = state.copilots.get(copilotId);
      return row ? clone(row) : null;
    },

    async getCopilotByIdempotencyKey(key) {
      for (const row of state.copilots.values()) {
        if (row.idempotencyKey === key) return clone(row);
      }
      return null;
    },

    async listCopilots({ status = null, country = null, city = null, keyword = null, limit = 100, offset = 0 } = {}) {
      let items = enumerate(state.copilots.values());
      if (status) items = items.filter((item) => item.status === status);
      if (country) items = items.filter((item) => item.country.toLowerCase() === country.toLowerCase());
      if (city) items = items.filter((item) => (item.city || '').toLowerCase() === city.toLowerCase());
      if (keyword) items = items.filter((item) => item.keyword.toLowerCase() === keyword.toLowerCase());
      items.sort((a, b) => a.createdAt - b.createdAt || a.copilotId.localeCompare(b.copilotId));
      return { total: items.length, items: clone(items.slice(offset, offset + limit)) };
    },

    async updateCopilot(copilotId, patch, { now } = {}) {
      const row = state.copilots.get(copilotId);
      if (!row) return null;
      Object.assign(row, clone(patch), { updatedAt: nowDate(now) });
      return clone(row);
    },

    async addCumulativeDiscoveryMs(copilotId, deltaMs, { now } = {}) {
      const row = state.copilots.get(copilotId);
      if (!row) return null;
      row.cumulativeDiscoveryMs = Number(row.cumulativeDiscoveryMs || 0) + Math.max(0, Number(deltaMs) || 0);
      row.updatedAt = nowDate(now);
      return clone(row);
    },

    async deleteCopilot(copilotId) {
      if (!state.copilots.has(copilotId)) return false;
      state.copilots.delete(copilotId);
      removeQueue(copilotId);
      for (const key of [...state.stages.keys()]) {
        if (key.startsWith(`${copilotId}:`)) state.stages.delete(key);
      }
      return true;
    },

    async transitionCopilot(copilotId, toState, { reason = null, details = {}, patch = {}, eventType = null, eventMessage = null, outboxType = null, routingKey = null, now } = {}) {
      const row = state.copilots.get(copilotId);
      if (!row) return null;
      const at = nowDate(now);
      const previous = row.status;
      Object.assign(row, clone(patch), { status: toState, updatedAt: at });
      if (previous !== toState) pushTransition(copilotId, previous, toState, reason, details, at);
      if (eventType) {
        pushEvent(copilotId, eventType, { message: eventMessage, details, now: at });
      } else {
        pushEvent(copilotId, 'copilot.state_changed', {
          message: reason || `${previous} -> ${toState}`,
          details: { from: previous, to: toState, ...details }, now: at
        });
      }
      if (outboxType && routingKey) {
        pushOutbox({ eventType: outboxType, routingKey, aggregateId: copilotId, copilotId, payload: { copilotId, status: toState, ...details }, now: at });
      }
      return clone(row);
    },

    async recordOutboxEvent(options) {
      return pushOutbox({ ...options, now: options.now });
    },

    async recordEvent(copilotId, eventType, options = {}) {
      return pushEvent(copilotId, eventType, options);
    },

    async addAnomaly(copilotId, { stage = null, code, message, details = {}, now } = {}) {
      const row = {
        anomalyId: state.nextAnomalyId++, copilotId, stage, code, message,
        details: clone(details || {}), createdAt: nowDate(now), resolvedAt: null
      };
      state.anomalies.push(row);
      return clone(row);
    },

    async listEvents(copilotId, { limit = 100, offset = 0 } = {}) {
      const items = state.events.filter((item) => item.copilotId === copilotId).reverse();
      return { total: items.length, items: clone(items.slice(offset, offset + limit)) };
    },

    async listAnomalies(copilotId, { limit = 100, offset = 0 } = {}) {
      const items = state.anomalies.filter((item) => item.copilotId === copilotId).reverse();
      return { total: items.length, items: clone(items.slice(offset, offset + limit)) };
    },

    async listTransitions(copilotId, { limit = 100, offset = 0 } = {}) {
      const items = state.transitions.filter((item) => item.copilotId === copilotId).reverse();
      return { total: items.length, items: clone(items.slice(offset, offset + limit)) };
    },

    async getQueue() {
      const sorted = [...state.queue].sort((a, b) => a.position - b.position);
      return sorted.map((entry) => ({
        ...clone(entry),
        copilot: clone(state.copilots.get(entry.copilotId) || null)
      }));
    },

    async getQueuePage({ limit = 100, offset = 0 } = {}) {
      const all = await this.getQueue();
      return {
        total: all.length,
        items: all.slice(offset, offset + limit),
        nextOffset: offset + Math.min(limit, Math.max(0, all.length - offset)) < all.length
          ? offset + Math.min(limit, Math.max(0, all.length - offset))
          : null
      };
    },

    async enqueueCopilot(copilotId, { now } = {}) {
      return enqueue(copilotId, now);
    },

    async removeFromQueue(copilotId) {
      removeQueue(copilotId);
    },

    async listActiveLeases() {
      return enumerate(state.leases.values())
        .filter((lease) => ['active', 'releasing'].includes(lease.state))
        .sort((a, b) => a.acquiredAt - b.acquiredAt || a.leaseId.localeCompare(b.leaseId))
        .map(clone);
    },

    async getLastServedByGroup() {
      const map = new Map();
      for (const lease of state.leases.values()) {
        if (!lease.resources?.executionStartedAt) continue;
        const copilot = state.copilots.get(lease.copilotId);
        const raw = copilot?.completionConditions?.schedulingGroup;
        const group = (typeof raw === 'string' && raw.trim()) ? raw.trim().slice(0, 200) : lease.copilotId;
        const acquiredMs = new Date(lease.acquiredAt).getTime();
        const releasedMs = lease.releasedAt ? new Date(lease.releasedAt).getTime() : acquiredMs;
        const ts = Math.max(acquiredMs, releasedMs);
        if (Number.isFinite(ts) && ts > (map.get(group) || 0)) {
          map.set(group, ts);
        }
      }
      return map;
    },

    async getActiveQuantumGroups(now) {
      const atMs = nowDate(now).getTime();
      const set = new Set();
      for (const lease of state.leases.values()) {
        if (lease.state !== 'released' || lease.releaseReason !== 'discovery_completed') continue;
        if (new Date(lease.quantumExpiresAt).getTime() <= atMs) continue;
        const copilot = state.copilots.get(lease.copilotId);
        const raw = copilot?.completionConditions?.schedulingGroup;
        const group = (typeof raw === 'string' && raw.trim()) ? raw.trim().slice(0, 200) : lease.copilotId;
        set.add(group);
      }
      return set;
    },

    async getLease(leaseId) {
      const row = state.leases.get(leaseId);
      return row ? clone(row) : null;
    },

    async getActiveLeaseForCopilot(copilotId) {
      const rows = enumerate(state.leases.values()).filter((lease) => lease.copilotId === copilotId && ['active', 'releasing'].includes(lease.state));
      rows.sort((a, b) => b.acquiredAt - a.acquiredAt);
      return rows[0] ? clone(rows[0]) : null;
    },

    async beginQuotaCompletion(copilotId, { now }) {
      const copilot = state.copilots.get(copilotId);
      if (!copilot) return null;
      const owned = enumerate(state.leases.values()).find(lease =>
        lease.copilotId === copilotId && ['active', 'releasing'].includes(lease.state));
      if (owned || copilot.status === 'completed') {
        return { copilot: clone(copilot), lease: owned ? clone(owned) : null };
      }
      const previous = copilot.status;
      Object.assign(copilot, {
        status: 'pausing', userPaused: true,
        externalCompletionRequested: true,
        externalCompletionRequestedAt: copilot.externalCompletionRequestedAt || nowDate(now),
        completionType: 'external', completionReason: 'quota_reached',
        blockingReason: null, retryAfter: null, updatedAt: nowDate(now)
      });
      removeQueue(copilotId);
      if (previous !== 'pausing') pushTransition(copilotId, previous, 'pausing', 'quota_reached', {}, now);
      pushEvent(copilotId, 'copilot.quota_completion_requested', {
        message: 'Quota completion claimed; stopping external work before terminal transition', now
      });
      return { copilot: clone(copilot), lease: null };
    },

    async acquireLease({ leaseId, slotKey, copilotId, ownerId, resources = {}, leaseMs, quantumMs, reason = 'scheduled', now }) {
      const at = nowDate(now);
      const copilot = state.copilots.get(copilotId);
      if (!copilot) return null;
      if (copilot.userPaused || copilot.cancelRequested ||
          !['queued', 'paused', 'waiting_for_resources', 'waiting_for_dependencies',
            'retrying', 'draining'].includes(copilot.status) ||
          (copilot.status === 'waiting_for_dependencies' &&
           (!copilot.retryAfter || new Date(copilot.retryAfter).getTime() > at.getTime())) ||
          (copilot.status === 'retrying' && copilot.retryAfter &&
           new Date(copilot.retryAfter).getTime() > at.getTime())) return null;
      if (enumerate(state.leases.values()).some((lease) => lease.copilotId === copilotId && ['active', 'releasing'].includes(lease.state))) return null;
      if (enumerate(state.leases.values()).some((lease) => lease.slotKey === slotKey && ['active', 'releasing'].includes(lease.state))) return null;
      const group = copilot.completionConditions?.schedulingGroup;
      const prior = group && enumerate(state.leases.values()).filter(lease => {
        if (state.copilots.get(lease.copilotId)?.completionConditions?.schedulingGroup !== group) return false;
        const unexpired = new Date(lease.quantumExpiresAt).getTime() > at.getTime();
        const savedRemaining = lease.state === 'released' &&
          lease.releaseReason !== 'round_robin_quantum_expired' &&
          Number(lease.resources?.remainingQuantumMs) > 0;
        return unexpired || savedRemaining;
      })
        .sort((left, right) =>
          (new Date(right.updatedAt) - new Date(left.updatedAt)) ||
          (new Date(right.quantumExpiresAt) - new Date(left.quantumExpiresAt)))[0];
      const priorResources = prior?.resources || {};
      const priorRemaining = Number(priorResources.remainingQuantumMs);
      const hasSavedRemaining = Number.isFinite(priorRemaining) && priorRemaining > 0 &&
        prior?.state === 'released' && prior?.releaseReason !== 'round_robin_quantum_expired';
      const leaseResources = { ...clone(resources), preparationStartedAt: at.toISOString() };
      let quantumStartedAt = at;
      let quantumExpiresAt = new Date(at.getTime() + quantumMs);
      if (hasSavedRemaining) {
        const budgetMs = Math.min(quantumMs, Math.max(0, priorRemaining));
        leaseResources.remainingQuantumMs = budgetMs;
        leaseResources.quantumBudgetMs = budgetMs;
        quantumStartedAt = at;
        quantumExpiresAt = new Date(at.getTime() + budgetMs);
      } else if (prior && new Date(prior.quantumExpiresAt).getTime() > at.getTime()) {
        quantumStartedAt = prior.quantumStartedAt || at;
        quantumExpiresAt = prior.quantumExpiresAt;
        leaseResources.quantumInherited = true;
        if (priorResources.executionStartedAt) {
          leaseResources.executionStartedAt = priorResources.executionStartedAt;
        }
      }
      const lease = {
        leaseId, slotKey, copilotId, ownerId, state: 'active',
        resources: leaseResources,
        leaseExpiresAt: new Date(at.getTime() + leaseMs),
        quantumStartedAt,
        quantumExpiresAt,
        acquiredAt: at, renewedAt: at, pausingStartedAt: null, releasedAt: null,
        releaseReason: null, createdAt: at, updatedAt: at
      };
      state.leases.set(leaseId, lease);
      removeQueue(copilotId);
      const previous = copilot.status;
      Object.assign(copilot, {
        status: 'running', pauseReason: null, retryAfter: null, blockingReason: null,
        startedAt: copilot.startedAt || at,
        currentWindowStartedAt: copilot.currentWindowStartedAt || at,
        finishedAt: null, updatedAt: at
      });
      pushTransition(copilotId, previous, 'running', reason, { leaseId, slotKey }, at);
      pushEvent(copilotId, 'copilot.lease_acquired', { message: 'Scheduling lease acquired; pipeline running', details: { leaseId, slotKey, quantumMs }, now: at });
      pushOutbox({ eventType: 'copilot.started', routingKey: 'copilot.schedule', aggregateId: copilotId, copilotId, payload: { copilotId, leaseId, slotKey }, now: at });
      return { lease: clone(lease), copilot: clone(copilot) };
    },

    async renewLease({ leaseId, ownerId, leaseMs, now }) {
      const lease = state.leases.get(leaseId);
      if (!lease || lease.ownerId !== ownerId || !['active', 'releasing'].includes(lease.state)) return null;
      const at = nowDate(now);
      if (new Date(lease.leaseExpiresAt).getTime() <= at.getTime()) return null;
      lease.leaseExpiresAt = new Date(at.getTime() + leaseMs);
      lease.renewedAt = at;
      lease.updatedAt = at;
      return clone(lease);
    },

    async markLeasePreparing({ leaseId, stage = 'preparation', now }) {
      const lease = state.leases.get(leaseId);
      if (!lease || lease.state !== 'active' || lease.resources.executionStartedAt) return null;
      if (lease.resources.phase === 'preparation' && lease.resources.preparationStage === stage) {
        return clone(lease);
      }
      const at = nowDate(now);
      lease.resources.phase = 'preparation';
      lease.resources.preparationStage = stage;
      lease.resources.preparationStartedAt = lease.resources.preparationStartedAt ||
        new Date(lease.acquiredAt).toISOString();
      lease.updatedAt = at;
      return clone(lease);
    },

    async markLeaseExecutionStarted({ leaseId, quantumMs, now }) {
      const lease = state.leases.get(leaseId);
      if (!lease || lease.state !== 'active' || lease.resources.executionStartedAt) return null;
      const at = nowDate(now);
      const savedRemaining = Number(lease.resources.remainingQuantumMs);
      const budgetMs = Number.isFinite(savedRemaining) && savedRemaining > 0
        ? Math.min(quantumMs, Math.max(0, savedRemaining))
        : quantumMs;
      lease.resources.phase = 'executing';
      lease.resources.executionStartedAt = at.toISOString();
      lease.resources.quantumBudgetMs = budgetMs;
      lease.resources.remainingQuantumMs = budgetMs;
      lease.resources.preparationDurationMs = Math.max(0, at.getTime() - new Date(lease.acquiredAt).getTime());
      lease.quantumStartedAt = at;
      lease.quantumExpiresAt = new Date(at.getTime() + budgetMs);
      lease.updatedAt = at;
      return clone(lease);
    },

    async extendQuantum({ leaseId, quantumMs, now }) {
      const lease = state.leases.get(leaseId);
      if (!lease || !['active', 'releasing'].includes(lease.state)) return null;
      const at = nowDate(now);
      lease.quantumStartedAt = at;
      lease.quantumExpiresAt = new Date(at.getTime() + quantumMs);
      lease.updatedAt = at;
      return clone(lease);
    },

    async markLeaseReleasing({ leaseId, ownerId = null, reason, patch = {}, details = {}, now }) {
      const lease = state.leases.get(leaseId);
      if (!lease || lease.state !== 'active') return null;
      if (ownerId && lease.ownerId !== ownerId) return null;
      const at = nowDate(now);
      lease.state = 'releasing';
      lease.pausingStartedAt = lease.pausingStartedAt || at;
      lease.releaseReason = lease.releaseReason || reason;
      lease.updatedAt = at;
      const copilot = state.copilots.get(lease.copilotId);
      if (!copilot) return { lease: clone(lease), copilot: null };
      const previous = copilot.status;
      Object.assign(copilot, clone(patch), { status: 'pausing', pauseReason: reason, updatedAt: at });
      pushTransition(lease.copilotId, previous, 'pausing', reason, { leaseId, ...details }, at);
      pushEvent(lease.copilotId, 'copilot.pausing', { message: reason, details: { leaseId, ...details }, now: at });
      pushOutbox({ eventType: 'copilot.pausing', routingKey: 'copilot.schedule', aggregateId: lease.copilotId, copilotId: lease.copilotId, payload: { copilotId: lease.copilotId, leaseId, reason }, now: at });
      return { lease: clone(lease), copilot: clone(copilot) };
    },

    async finalizeLease({ leaseId, state: leaseState = 'released', copilotStatus, reason = null, completionType = null, completionReason = null, enqueue: shouldEnqueue = false, patch = {}, details = {}, eventType = 'copilot.released', outboxType = 'copilot.schedule', now }) {
      const lease = state.leases.get(leaseId);
      if (!lease || !['active', 'releasing'].includes(lease.state)) {
        return lease ? { lease: clone(lease), copilot: null, alreadyFinalized: true } : null;
      }
      const at = nowDate(now);
      lease.state = leaseState;
      lease.releasedAt = at;
      lease.releaseReason = reason;
      lease.updatedAt = at;
      const copilot = state.copilots.get(lease.copilotId);
      if (!copilot) return { lease: clone(lease), copilot: null, alreadyFinalized: false };
      const previous = copilot.status;
      const executionMs = lease.resources.executionStartedAt ?
        new Date(lease.resources.executionStartedAt).getTime() : NaN;
      const activeDeltaMs = Number.isFinite(executionMs) ?
        Math.max(0, at.getTime() - Math.max(lease.acquiredAt.getTime(), executionMs)) : 0;
      const quantumExpiresMs = new Date(lease.quantumExpiresAt).getTime();
      let remainingQuantumMs = 0;
      if (reason === 'round_robin_quantum_expired') {
        remainingQuantumMs = 0;
      } else if (Number.isFinite(executionMs) && Number.isFinite(quantumExpiresMs)) {
        remainingQuantumMs = Math.max(0, quantumExpiresMs - at.getTime());
      } else if (Number.isFinite(Number(lease.resources.remainingQuantumMs))) {
        remainingQuantumMs = Math.max(0, Number(lease.resources.remainingQuantumMs));
      } else if (Number.isFinite(Number(lease.resources.quantumBudgetMs))) {
        remainingQuantumMs = Math.max(0, Number(lease.resources.quantumBudgetMs));
      } else if (reason === 'preparation_yield') {
        remainingQuantumMs = Math.max(0, quantumExpiresMs - new Date(lease.acquiredAt).getTime());
      }
      lease.resources.executionElapsedMs = activeDeltaMs;
      lease.resources.remainingQuantumMs = remainingQuantumMs;
      const terminal = ['completed', 'failed', 'cancelled'].includes(copilotStatus);
      Object.assign(copilot, clone(patch), {
        status: copilotStatus,
        pauseReason: terminal ? null : (
          patch.pauseReason === undefined
            ? (reason || copilot.pauseReason)
            : patch.pauseReason
        ),
        cumulativeDiscoveryMs: Number(copilot.cumulativeDiscoveryMs || 0) + activeDeltaMs,
        updatedAt: at
      });
      if (completionType !== null) copilot.completionType = completionType;
      if (completionReason !== null) copilot.completionReason = completionReason;
      if (terminal) {
        copilot.finishedAt = at;
        copilot.retryAfter = null;
      }
      if (terminal || copilotStatus === 'paused' || copilotStatus === 'blocked') removeQueue(lease.copilotId);
      if (shouldEnqueue && !terminal) enqueue(lease.copilotId, at);
      if (previous !== copilotStatus) {
        pushTransition(lease.copilotId, previous, copilotStatus, reason, { leaseId, ...details }, at);
      }
      pushEvent(lease.copilotId, eventType, { message: completionReason || reason || `lease ${leaseState}`, details: { leaseId, target: copilotStatus, ...details }, now: at });
      if (outboxType) {
        pushOutbox({ eventType: outboxType, routingKey: 'copilot.schedule', aggregateId: lease.copilotId, copilotId: lease.copilotId, payload: { copilotId: lease.copilotId, status: copilotStatus, reason }, now: at });
      }
      return { lease: clone(lease), copilot: clone(copilot), alreadyFinalized: false };
    },

    async acquireLeadership({ name = 'copilot-scheduler', ownerId, token, leaseMs, now }) {
      const at = nowDate(now);
      const existing = state.leader && state.leader.name === name ? state.leader : null;
      if (existing && existing.ownerId !== ownerId && new Date(existing.expiresAt).getTime() > at.getTime()) {
        return { acquired: false, leader: clone(existing) };
      }
      state.leader = {
        name, ownerId, leaseToken: token,
        expiresAt: new Date(at.getTime() + leaseMs), updatedAt: at
      };
      return { acquired: true, leader: clone(state.leader) };
    },

    async renewHeartbeat({ name = 'copilot-scheduler', ownerId, token, leaderLeaseMs, leaseMs, now }) {
      const at = nowDate(now);
      const leader = state.leader;
      if (!leader || leader.name !== name || leader.ownerId !== ownerId ||
          leader.leaseToken !== token || new Date(leader.expiresAt).getTime() <= at.getTime()) {
        return { leadershipRenewed: false, leader: null, renewedLeases: [] };
      }
      leader.expiresAt = new Date(at.getTime() + leaderLeaseMs);
      leader.updatedAt = at;
      const renewedLeases = [];
      for (const lease of state.leases.values()) {
        if (lease.ownerId !== ownerId) continue;
        if (!['active', 'releasing'].includes(lease.state)) continue;
        if (new Date(lease.leaseExpiresAt).getTime() <= at.getTime()) continue;
        lease.leaseExpiresAt = new Date(at.getTime() + leaseMs);
        lease.renewedAt = at;
        lease.updatedAt = at;
        renewedLeases.push(clone(lease));
      }
      return { leadershipRenewed: true, leader: clone(leader), renewedLeases };
    },

    async getLeadership(name = 'copilot-scheduler') {
      return state.leader && state.leader.name === name ? clone(state.leader) : null;
    },

    async releaseLeadership(name = 'copilot-scheduler', ownerId) {
      if (state.leader && state.leader.name === name && state.leader.ownerId === ownerId) {
        state.leader.expiresAt = new Date(0);
      }
    },

    async recoverExpiredLeases(now) {
      const at = nowDate(now);
      const expired = enumerate(state.leases.values()).filter((lease) =>
        lease.state === 'active' && lease.leaseExpiresAt.getTime() <= at.getTime()
      );
      const recovered = [];
      for (const lease of expired) {
        lease.state = 'releasing';
        lease.pausingStartedAt = lease.pausingStartedAt || at;
        lease.releaseReason = lease.releaseReason || 'lease_expired';
        lease.updatedAt = at;
        const copilot = state.copilots.get(lease.copilotId);
        if (!copilot || ['completed', 'failed', 'cancelled'].includes(copilot.status)) {
          recovered.push({
            lease: clone(lease), copilot: copilot ? clone(copilot) : null,
            target: copilot ? copilot.status : 'pausing', enqueue: false, quarantined: true
          });
          continue;
        }
        let reason = 'lease_expired';
        if (copilot.cancelRequested) reason = 'cancel_requested_lease_expired';
        else if (copilot.userPaused) reason = 'user_paused_lease_expired';
        const previous = copilot.status;
        Object.assign(copilot, {
          status: 'pausing',
          pauseReason: reason,
          updatedAt: at
        });
        removeQueue(lease.copilotId);
        pushTransition(lease.copilotId, previous, 'pausing', reason, { leaseId: lease.leaseId, recovered: true, quarantined: true }, at);
        pushEvent(lease.copilotId, 'copilot.lease_expired_recovered', { message: 'Expired scheduling lease quarantined in releasing state pending Maps Worker reconciliation', details: { leaseId: lease.leaseId, target: 'pausing', enqueue: false, quarantined: true }, now: at });
        state.anomalies.push({
          anomalyId: state.nextAnomalyId++, copilotId: lease.copilotId, stage: null,
          code: 'LEASE_EXPIRED', message: 'Scheduling lease expired and was quarantined pending worker ownership reconciliation',
          details: { leaseId: lease.leaseId, target: 'pausing', quarantined: true }, createdAt: at, resolvedAt: null
        });
        pushOutbox({ eventType: 'copilot.recovered', routingKey: 'reconcile.run', aggregateId: lease.copilotId, copilotId: lease.copilotId, payload: { copilotId: lease.copilotId, reason, quarantined: true }, now: at });
        recovered.push({ lease: clone(lease), copilot: clone(copilot), target: 'pausing', enqueue: false, quarantined: true });
      }
      return recovered;
    },

    async getStage(copilotId, stage) {
      return stageJson(state.stages.get(stageKey(copilotId, stage)));
    },

    async getStages(copilotId) {
      return enumerate(state.stages.values())
        .filter((stage) => stage.copilotId === copilotId)
        .map(clone);
    },

    async updateStage(copilotId, stage, patch, { now } = {}) {
      const row = state.stages.get(stageKey(copilotId, stage));
      if (!row) return null;
      const at = nowDate(now);
      if (patch.status !== undefined) row.status = patch.status;
      if (patch.externalId !== undefined) row.externalId = patch.externalId;
      if (patch.checkpoint !== undefined) row.checkpoint = clone(patch.checkpoint || {});
      if (patch.metrics !== undefined) row.metrics = clone(patch.metrics || {});
      if (patch.attemptCount !== undefined) row.attemptCount = patch.attemptCount;
      else if (patch.incrementAttempt) row.attemptCount += 1;
      if (patch.lastError !== undefined) row.lastError = clone(patch.lastError);
      if (patch.started) row.startedAt = row.startedAt || at;
      else if (patch.startedAt !== undefined) row.startedAt = patch.startedAt;
      if (patch.completed) row.completedAt = at;
      else if (patch.completedAt !== undefined) row.completedAt = patch.completedAt;
      if (patch.clearCompleted) row.completedAt = null;
      row.updatedAt = at;
      return clone(row);
    },

    async getExternalJobByRequestKey(copilotId, requestKey) {
      for (const job of state.externalJobs.values()) {
        if (job.copilotId === copilotId && job.requestKey === requestKey) return clone(job);
      }
      return null;
    },

    async insertExternalJob({ copilotId, stage, kind, externalId = null, requestKey, status = 'requested', requestPayload = {}, result = {}, lastError = null, correlationId = null, now }) {
      const at = nowDate(now);
      const job = {
        externalJobId: state.nextExternalJobId++, copilotId, stage, kind, externalId, requestKey,
        status, requestPayload: clone(requestPayload), result: clone(result),
        attemptCount: 0, lastError: clone(lastError), correlationId,
        lastPolledAt: at, createdAt: at, updatedAt: at, finishedAt: null
      };
      state.externalJobs.set(job.externalJobId, job);
      return { job: clone(job) };
    },

    async updateExternalJob(externalJobId, patch, { now } = {}) {
      const job = state.externalJobs.get(Number(externalJobId));
      if (!job) return null;
      const at = nowDate(now);
      for (const key of ['externalId', 'status', 'requestPayload', 'result', 'lastError', 'attemptCount', 'correlationId', 'lastPolledAt']) {
        if (patch[key] !== undefined) job[key] = clone(patch[key]);
      }
      if (patch.finishedAt !== undefined) job.finishedAt = patch.finishedAt;
      if (['completed', 'failed', 'cancelled'].includes(job.status) && !job.finishedAt) job.finishedAt = at;
      job.updatedAt = at;
      return clone(job);
    },

    async getExternalJob(externalJobId) {
      const job = state.externalJobs.get(Number(externalJobId));
      return job ? clone(job) : null;
    },

    async listExternalJobs(copilotId, { stage = null, limit = 100, offset = 0 } = {}) {
      const items = enumerate(state.externalJobs.values())
        .filter(job => job.copilotId === copilotId && (!stage || job.stage === stage))
        .sort((a, b) => b.externalJobId - a.externalJobId);
      return { total: items.length, items: clone(items.slice(offset, offset + limit)) };
    },
    async hasActiveExternalJob(copilotId, stage) {
      return enumerate(state.externalJobs.values()).some(job => job.copilotId === copilotId &&
        job.stage === stage && ['requested', 'ambiguous', 'running', 'paused', 'queued', 'pending'].includes(job.status));
    },

    async countNonTerminalExternalJobs(copilotId) {
      return enumerate(state.externalJobs.values()).filter((job) =>
        job.copilotId === copilotId && ['requested', 'running', 'paused', 'ambiguous'].includes(job.status)
      ).length;
    },

    async markStageExternalJobsTerminal(copilotId, stage, status = 'cancelled', { now } = {}) {
      const at = nowDate(now);
      const updated = [];
      for (const job of state.externalJobs.values()) {
        if (job.copilotId !== copilotId || job.stage !== stage) continue;
        if (!['requested', 'running', 'paused', 'ambiguous'].includes(job.status)) continue;
        job.status = status;
        job.finishedAt = job.finishedAt || at;
        job.updatedAt = at;
        updated.push(clone(job));
      }
      return updated;
    },

    async getCheckpoint(copilotId, key) {
      const row = state.checkpoints.get(checkpointKey(copilotId, key));
      return row ? clone(row) : null;
    },
    async getDependencyBackoff(service) { return clone(state.dependencyBackoff.get(service) || null); },
    async deferDependency(service, nextProbeAt, error, now) {
      const previous = state.dependencyBackoff.get(service);
      const row = { service, next_probe_at: new Date(Math.max(new Date(nextProbeAt).getTime(),
        previous ? new Date(previous.next_probe_at).getTime() : 0)),
      probe_until: null, last_error: clone(error), updated_at: nowDate(now) };
      state.dependencyBackoff.set(service, row);
      return clone(row);
    },
    async claimDependencyProbe(service, now, probeMs) {
      const row = state.dependencyBackoff.get(service);
      const at = nowDate(now);
      if (!row || new Date(row.next_probe_at) > at || (row.probe_until && new Date(row.probe_until) > at)) return null;
      row.probe_until = new Date(at.getTime() + probeMs);
      return clone(row);
    },
    async clearDependencyBackoff(service) { state.dependencyBackoff.delete(service); },

    async getCheckpoints(copilotId) {
      return enumerate(state.checkpoints.values()).filter((row) => row.copilotId === copilotId).map(clone);
    },

    async setCheckpoint(copilotId, key, cursor, { now } = {}) {
      const row = { copilotId, checkpointKey: key, cursor: clone(cursor || {}), updatedAt: nowDate(now) };
      state.checkpoints.set(checkpointKey(copilotId, key), row);
      return clone(row);
    },

    async getRetryState(operationKey) {
      const row = state.retries.get(operationKey);
      return row ? clone(row) : null;
    },

    async scheduleRetry({ operationKey, copilotId = null, stage = null, maxAttempts, baseMs, maxDelayMs, error = null, now }) {
      const existing = state.retries.get(operationKey);
      const attemptCount = existing ? existing.attemptCount + 1 : 1;
      const exhausted = attemptCount >= maxAttempts;
      const delayMs = Math.min(maxDelayMs, baseMs * (2 ** (attemptCount - 1)));
      const at = nowDate(now);
      const row = {
        operationKey, copilotId, stage, attemptCount, maxAttempts,
        nextAttemptAt: new Date(at.getTime() + delayMs),
        status: exhausted ? 'exhausted' : 'retrying',
        lastError: clone(error), createdAt: existing?.createdAt || at, updatedAt: at
      };
      state.retries.set(operationKey, row);
      return clone(row);
    },

    async clearRetry(operationKey, { now } = {}) {
      const row = state.retries.get(operationKey);
      if (!row) return null;
      row.status = 'resolved';
      row.nextAttemptAt = null;
      row.updatedAt = nowDate(now);
      return clone(row);
    },

    async listActiveRetries(copilotId) {
      return enumerate(state.retries.values())
        .filter((row) => row.copilotId === copilotId && ['pending', 'retrying', 'exhausted'].includes(row.status))
        .map(clone);
    },

    async listDueRetries(now) {
      const at = nowDate(now);
      return enumerate(state.retries.values())
        .filter((row) => row.status === 'retrying' && row.nextAttemptAt && row.nextAttemptAt.getTime() <= at.getTime())
        .map(clone);
    },

    async setBlockingCondition(copilotId, { code, message, details = {} }, { now } = {}) {
      const at = nowDate(now);
      for (const row of state.blocking) {
        if (row.copilotId === copilotId && row.active) {
          row.active = false;
          row.resolvedAt = at;
        }
      }
      const row = {
        conditionId: state.nextBlockingId++, copilotId, code, message,
        details: clone(details || {}), active: true, createdAt: at, resolvedAt: null
      };
      state.blocking.push(row);
      return clone(row);
    },

    async clearBlockingConditions(copilotId, { now } = {}) {
      const at = nowDate(now);
      const cleared = [];
      for (const row of state.blocking) {
        if (row.copilotId === copilotId && row.active) {
          row.active = false;
          row.resolvedAt = at;
          cleared.push(clone(row));
        }
      }
      return cleared;
    },

    async listActiveBlockingConditions(copilotId) {
      return state.blocking.filter((row) => row.copilotId === copilotId && row.active).map(clone);
    },

    async upsertBusinessMembers(copilotId, items, { now } = {}) {
      const at = nowDate(now);
      let count = 0;
      for (const item of items || []) {
        if (!item?.businessId) continue;
        const key = `${copilotId}:${item.businessId}`;
        const existing = state.businessMembers.get(key);
        state.businessMembers.set(key, {
          copilotId,
          businessId: item.businessId,
          status: 'active',
          sourcePlanId: item.sourcePlanId ?? existing?.sourcePlanId ?? null,
          sourceCoverageId: item.sourceCoverageId ?? existing?.sourceCoverageId ?? null,
          canonicalName: item.canonicalName ?? existing?.canonicalName ?? null,
          countryCode: item.countryCode ?? existing?.countryCode ?? null,
          city: item.city ?? existing?.city ?? null,
          websiteUrl: item.websiteUrl ?? existing?.websiteUrl ?? null,
          firstSeenAt: existing?.firstSeenAt || at,
          lastSeenAt: at
        });
        count += 1;
      }
      return count;
    },

    async countBusinessMembers(copilotId) {
      return enumerate(state.businessMembers.values()).filter((row) => row.copilotId === copilotId && row.status === 'active').length;
    },

    async countPendingBusinessMembers(copilotId, completedIds = []) {
      return (await this.listPendingBusinessMembers(copilotId, { completedIds, limit: Number.MAX_SAFE_INTEGER })).length;
    },

    async listPendingBusinessMembers(copilotId, { completedIds = [], limit = 100 } = {}) {
      const page = await this.listBusinessMembers(copilotId, { limit: Number.MAX_SAFE_INTEGER, offset: 0 });
      return page.items.filter(b => !completedIds.includes(b.businessId)).slice(0, limit);
    },

    async listBusinessMembers(copilotId, { limit = 100, offset = 0 } = {}) {
      const items = enumerate(state.businessMembers.values())
        .filter((row) => row.copilotId === copilotId && row.status === 'active')
        .sort((a, b) => a.firstSeenAt - b.firstSeenAt || a.businessId.localeCompare(b.businessId));
      return { total: items.length, items: clone(items.slice(offset, offset + limit)) };
    },

    async upsertLeadMembers(copilotId, items, { now } = {}) {
      const at = nowDate(now);
      let count = 0;
      for (const item of items || []) {
        if (!item?.businessId || !item?.emailId) continue;
        const key = `${copilotId}:${item.businessId}:${item.emailId}`;
        const existing = state.leadMembers.get(key);
        state.leadMembers.set(key, {
          copilotId, businessId: item.businessId, emailId: item.emailId,
          email: item.email || '', companyName: item.companyName ?? existing?.companyName ?? null,
          websiteUrl: item.websiteUrl ?? existing?.websiteUrl ?? null,
          sourceUrl: item.sourceUrl ?? existing?.sourceUrl ?? null,
          validationStatus: item.validationStatus ?? existing?.validationStatus ?? null,
          associationStatus: item.associationStatus ?? existing?.associationStatus ?? null,
          qualityScore: Number(item.qualityScore ?? existing?.qualityScore ?? 0),
          isPreferred: true,
          firstSeenAt: existing?.firstSeenAt || at,
          lastSeenAt: at
        });
        count += 1;
      }
      return count;
    },

    async countLeadMembers(copilotId) {
      return enumerate(state.leadMembers.values()).filter((row) => row.copilotId === copilotId).length;
    },

    async listLeadMembers(copilotId, { limit = 100, offset = 0, afterEmailId = null, order = null } = {}) {
      const items = enumerate(state.leadMembers.values())
        .filter((row) => row.copilotId === copilotId);
      if (order === 'email_id') {
        const keyed = items
          .filter((row) => !afterEmailId || row.emailId > afterEmailId)
          .sort((a, b) => a.emailId.localeCompare(b.emailId));
        return { total: items.length, items: clone(keyed.slice(0, limit)) };
      }
      items.sort((a, b) => b.qualityScore - a.qualityScore || a.businessId.localeCompare(b.businessId) || a.emailId.localeCompare(b.emailId));
      return { total: items.length, items: clone(items.slice(offset, offset + limit)) };
    },

    async listUnpublishedOutbox(limit = 100) {
      return state.outbox.filter((event) => !event.publishedAt).slice(0, limit).map(clone);
    },

    async markOutboxPublished(eventId, { now } = {}) {
      const event = state.outbox.find((item) => item.eventId === eventId);
      if (!event) return null;
      event.attempts += 1;
      event.lastError = null;
      event.publishedAt = nowDate(now);
      return clone(event);
    },

    async markOutboxFailed(eventId, error) {
      const event = state.outbox.find((item) => item.eventId === eventId);
      if (!event) return null;
      event.attempts += 1;
      event.lastError = error instanceof Error ? error.message : String(error);
      return clone(event);
    },

    async hasProcessedMessage(messageId) {
      return state.processed.has(messageId);
    },

    async markProcessedMessage({ messageId, routingKey = null, copilotId = null, handler = 'm08', outcome = 'processed', now }) {
      if (state.processed.has(messageId)) return false;
      state.processed.add(messageId);
      return true;
    },

    async incrementCounter(name, delta = 1, { now } = {}) {
      const value = Number(state.counters.get(name) || 0) + Number(delta || 0);
      state.counters.set(name, value);
      return { name, value, updatedAt: nowDate(now) };
    },

    async getCounters() {
      const map = {};
      for (const [name, value] of state.counters.entries()) map[name] = value;
      return map;
    },

    async getSchedulerCounts() {
      const copilots = enumerate(state.copilots.values());
      const byStatus = (status) => copilots.filter((item) => item.status === status).length;
      return {
        copilots: copilots.length,
        running: byStatus('running'),
        pausing: byStatus('pausing'),
        paused: byStatus('paused'),
        queued: byStatus('queued'),
        blocked: byStatus('blocked'),
        retrying: byStatus('retrying'),
        completed: byStatus('completed'),
        failed: byStatus('failed'),
        cancelled: byStatus('cancelled'),
        queue_length: state.queue.length,
        active_leases: enumerate(state.leases.values()).filter((lease) => lease.state === 'active').length,
        releasing_leases: enumerate(state.leases.values()).filter((lease) => lease.state === 'releasing').length,
        outbox_pending: state.outbox.filter((event) => !event.publishedAt).length,
        outbox_published: state.outbox.filter((event) => event.publishedAt).length,
        active_retries: enumerate(state.retries.values()).filter((row) => ['pending', 'retrying'].includes(row.status)).length,
        exhausted_retries: enumerate(state.retries.values()).filter((row) => row.status === 'exhausted').length,
        anomalies: state.anomalies.length
      };
    },

    async getCopilotStatusCounts(copilotId) {
      return {
        stages: enumerate(state.stages.values()).filter((row) => row.copilotId === copilotId).length,
        external_jobs: enumerate(state.externalJobs.values()).filter((row) => row.copilotId === copilotId).length
      };
    },

    async countCopilotAnomalies(copilotId) {
      return state.anomalies.filter((row) => row.copilotId === copilotId).length;
    },

    async countCopilotEvents(copilotId) {
      return state.events.filter((row) => row.copilotId === copilotId).length;
    }
  };

  return repository;
}

function createFakeClients() {
  const ids = {
    plan: '11111111-1111-4111-8111-111111111111',
    job: '22222222-2222-4222-8222-222222222222',
    coverage: '33333333-3333-4333-8333-333333333333',
    execution: '44444444-4444-4444-8444-444444444444',
    dedupJob: '55555555-5555-4555-8555-555555555555',
    extractionJob: '66666666-6666-4666-8666-666666666666',
    business1: '77777777-7777-4777-8777-777777777777',
    business2: '88888888-8888-4888-8888-888888888888',
    email1: '99999999-9999-4999-8999-999999999999'
  };
  const calls = [];
  const state = {
    geographicStatus: 'complete',
    cityResult: {
      status: 'resolved',
      resolvedCity: { name: 'Casablanca', geonameId: 2553604, boundary: { available: true } },
      candidateCount: 1,
      neighborhoods: [{ geonameId: 1 }]
    },
    plan: { planId: ids.plan, status: 'complete', phase: 'complete', pendingJobs: 0, runningJobs: 0, succeededJobs: 2, failedJobs: 0, searchJobsGenerated: 2 },
    worker: { status: 'idle', active: false, planId: null, currentExecutionId: null, lastError: null },
    coverage: { coverageId: ids.coverage, status: 'running', error: null, convergenceReason: null, city_data: { plans: { fixture: ids.plan } } },
    coverageMetrics: { businesses: 0, websites: 0, groups: [] },
    dedupJobs: new Map(),
    extractionJobs: new Map(),
    businesses: [],
    leads: [],
    nextJob: 1
  };

  function record(name, args) {
    calls.push({ name, args: clone(args) });
  }

  const clients = {
    geographic: {
      health: async () => ({ status: 'ok' }),
      discover: async (body) => {
        record('geographic.discover', [body]);
        return { jobId: ids.job, status: 'queued' };
      },
      getJobStatus: async (jobId) => {
        record('geographic.getJobStatus', [jobId]);
        return {
          jobId, status: state.geographicStatus,
          completedPartitions: 1, pendingPartitions: 0, failedPartitions: 0,
          anomalyCount: state.geographicStatus === 'complete_with_anomalies' ? 1 : 0,
          retrievedValidLocations: 5, error: null
        };
      },
      discoverCity: async (body) => {
        record('geographic.discoverCity', [body]);
        return clone(state.cityResult);
      },
      getCityStatus: async (jobId) => {
        record('geographic.getCityStatus', [jobId]);
        return { jobId, ...clone(state.cityResult) };
      },
      getAnomalies: async () => ({ total: 0, items: [] })
    },
    planner: {
      health: async () => ({ status: 'ok' }),
      createPlan: async (body) => {
        record('planner.createPlan', [body]);
        const status = state.plan.status === 'pending' ? 'processing' : state.plan.status;
        return { planId: ids.plan, status, phase: state.plan.phase };
      },
      getPlan: async (planId) => {
        record('planner.getPlan', [planId]);
        return { planId, ...clone(state.plan) };
      },
      pausePlan: async (planId) => {
        record('planner.pausePlan', [planId]);
        if (state.plan.status === 'paused') return { planId, status: 'paused' };
        state.plan.status = 'paused';
        return { planId, status: 'paused' };
      },
      resumePlan: async (planId) => {
        record('planner.resumePlan', [planId]);
        if (!['paused', 'failed'].includes(state.plan.status)) {
          const { DependencyError } = require('../src/errors');
          throw new DependencyError('Only paused or failed plans can be resumed.', {
            code: 'DEPENDENCY_HTTP_409', statusCode: 409, service: 'search-planner',
            dependsOnCode: 'PLAN_NOT_RESUMABLE', retryable: true
          });
        }
        state.plan.status = 'processing';
        return { planId, status: 'processing' };
      },
      getJobs: async () => ({ total: 0, items: [] }),
      getAnomalies: async () => ({ total: 0, items: [] })
    },
    mapsWorker: {
      health: async () => ({ status: 'ok' }),
      detailMetrics: async () => ({ pending: 0, running: 0, retrying: 0, completed: 0, blocked: 0, failed: 0 }),
      status: async () => {
        record('mapsWorker.status', []);
        return clone(state.worker);
      },
      start: async (planId) => {
        record('mapsWorker.start', [planId]);
        state.worker = {
          status: 'running', active: true, planId,
          currentExecutionId: ids.execution, lastError: null
        };
        return {
          ...clone(state.worker),
          currentExecution: { executionId: ids.execution, status: 'running' }
        };
      },
      pause: async () => {
        record('mapsWorker.pause', []);
        state.worker.status = 'paused';
        return clone(state.worker);
      },
      resume: async () => {
        record('mapsWorker.resume', []);
        state.worker.status = 'running';
        return clone(state.worker);
      },
      release: async (planId) => {
        record('mapsWorker.release', [planId]);
        state.worker = { status: 'idle', active: false, planId: null, currentExecutionId: null, lastError: null };
        return clone(state.worker);
      },
      getExecution: async () => null,
      getBusinesses: async () => ({ total: 0, items: [] })
    },
    coverage: {
      health: async () => ({ status: 'ok' }),
      create: async (body) => {
        record('coverage.create', [body]);
        return { coverageId: ids.coverage, status: state.coverage.status };
      },
      get: async (coverageId) => {
        record('coverage.get', [coverageId]);
        return { ...clone(state.coverage), coverageId };
      },
      metrics: async (coverageId) => {
        record('coverage.metrics', [coverageId]);
        return { coverageId, ...clone(state.coverageMetrics), groups: [] };
      },
      pause: async (coverageId) => {
        record('coverage.pause', [coverageId]);
        state.coverage.status = 'paused';
        return { coverageId, status: 'paused' };
      },
      resume: async (coverageId) => {
        record('coverage.resume', [coverageId]);
        state.coverage.status = 'running';
        return { coverageId, status: 'running' };
      },
      anomalies: async () => ({ total: 0, items: [] })
    },
    deduplication: {
      health: async () => ({ status: 'ok' }),
      createJob: async (body) => {
        record('deduplication.createJob', [body]);
        const jobId = `00000000-0000-4000-8000-${String(state.nextJob++).padStart(12, '0')}`;
        const job = { jobId, status: 'running', metrics: {}, error: null, createdAt: new Date().toISOString() };
        state.dedupJobs.set(jobId, job);
        return clone(job);
      },
      getJob: async (jobId) => {
        record('deduplication.getJob', [jobId]);
        return clone(state.dedupJobs.get(jobId) || { jobId, status: 'failed', error: { message: 'missing' } });
      },
      pauseJob: async (jobId) => {
        record('deduplication.pauseJob', [jobId]);
        const job = state.dedupJobs.get(jobId);
        if (job) job.status = 'paused';
        return { jobId, status: 'paused' };
      },
      resumeJob: async (jobId) => {
        record('deduplication.resumeJob', [jobId]);
        const job = state.dedupJobs.get(jobId);
        if (job) job.status = 'running';
        return { jobId, status: 'running' };
      },
      getMetrics: async (jobId) => ({ jobId }),
      listBusinesses: async (params) => {
        record('deduplication.listBusinesses', [params]);
        const offset = Number(params.offset || 0);
        const limit = Number(params.limit || 100);
        return { total: state.businesses.length, items: clone(state.businesses.slice(offset, offset + limit)) };
      }
    },
    extractor: {
      health: async () => ({ status: 'ok' }),
      createJob: async (body) => {
        record('extractor.createJob', [body]);
        const jobId = `10000000-0000-4000-8000-${String(state.nextJob++).padStart(12, '0')}`;
        const job = { jobId, status: 'running', metrics: {}, error: null };
        state.extractionJobs.set(jobId, job);
        return clone(job);
      },
      getJob: async (jobId) => {
        record('extractor.getJob', [jobId]);
        return clone(state.extractionJobs.get(jobId) || { jobId, status: 'failed', error: { message: 'missing' } });
      },
      pauseJob: async (jobId) => {
        record('extractor.pauseJob', [jobId]);
        const job = state.extractionJobs.get(jobId);
        if (job) job.status = 'paused';
        return { jobId, status: 'paused' };
      },
      resumeJob: async (jobId) => {
        record('extractor.resumeJob', [jobId]);
        const job = state.extractionJobs.get(jobId);
        if (job) job.status = 'running';
        return { jobId, status: 'running' };
      },
      getMetrics: async (jobId) => ({ jobId }),
      listLeads: async (params) => {
        record('extractor.listLeads', [params]);
        const offset = Number(params.offset || 0);
        const limit = Number(params.limit || 100);
        return { total: state.leads.length, items: clone(state.leads.slice(offset, offset + limit)) };
      },
      listAnomalies: async () => ({ total: 0, items: [] })
    }
  };

  return { clients, state, calls, ids };
}

function createFakeMessaging({ enabled = true } = {}) {
  const published = [];
  const status = { enabled, connected: false, consuming: false };
  let handler = null;
  return {
    published,
    status: () => clone(status),
    isEnabled: () => status.enabled,
    connect: async () => { status.connected = true; return clone(status); },
    startConsumer: async (fn) => { handler = fn; status.consuming = true; return clone(status); },
    relayOutbox: async () => ({ skipped: false, published: 0, failed: 0 }),
    close: async () => { status.connected = false; status.consuming = false; },
    simulateMessage: async (envelope) => {
      if (!handler) throw new Error('consumer not registered');
      return handler(envelope);
    }
  };
}

function createTestService(options = {}) {
  const clock = options.clock || createFixedClock('2026-01-01T00:00:00.000Z');
  const repository = options.repository || createMemoryRepository({ clock });
  const fake = options.clients ? { clients: options.clients, state: null, calls: [], ids: null } : createFakeClients();
  const config = options.config || testConfig();
  const messaging = options.messaging || createFakeMessaging({ enabled: options.messaging !== null });
  const service = createService({
    repository,
    clients: fake.clients,
    config,
    clock,
    logger: options.logger || null,
    resourceProvider: options.resourceProvider,
    messaging
  });
  return { service, repository, clock, clients: fake.clients, clientState: fake.state, calls: fake.calls, ids: fake.ids, messaging };
}

async function cleanupPostgresTestFixtures({ repository, copilotIds, ownerIds, now = new Date() }) {
  const errors = [];
  for (const copilotId of new Set(copilotIds)) {
    try {
      const lease = await repository.getActiveLeaseForCopilot(copilotId);
      if (lease) {
        await repository.finalizeLease({
          leaseId: lease.leaseId,
          state: 'released',
          copilotStatus: 'cancelled',
          reason: 'postgres_test_cleanup',
          now
        });
      }
      await repository.deleteCopilot(copilotId);
    } catch (error) {
      errors.push(error);
    }
  }
  for (const ownerId of new Set(ownerIds)) {
    try {
      await repository.pool.query(
        `DELETE FROM copilot_scheduler.scheduler_leader
         WHERE name = $1 AND owner_id = $2`,
        ['copilot-scheduler', ownerId]
      );
    } catch (error) {
      errors.push(error);
    }
  }
  if (errors.length) {
    throw new AggregateError(errors, 'Failed to clean up PostgreSQL test fixtures');
  }
}

function createFakeAmqp() {
  const exchanges = [];
  const queues = [];
  const bindings = [];
  const published = [];
  const acked = [];
  const nacked = [];
  const consumers = new Map();
  let confirmCallback = null;

  const channel = {
    async assertExchange(name, type, options) {
      exchanges.push({ name, type, options });
    },
    async assertQueue(name, options) {
      queues.push({ name, options });
    },
    async bindQueue(queue, exchange, key) {
      bindings.push({ queue, exchange, key });
    },
    async prefetch(value) {
      this.prefetchValue = value;
    },
    async consume(queue, callback) {
      consumers.set(queue, callback);
      return { consumerTag: `ctag-${queue}` };
    },
    publish(exchange, routingKey, content, properties, callback) {
      published.push({ exchange, routingKey, content, properties });
      if (callback) confirmCallback = callback;
      if (confirmCallback) {
        const cb = confirmCallback;
        confirmCallback = null;
        cb(null);
      }
      return true;
    },
    ack(msg) { acked.push(msg); },
    nack(msg, allUpTo, requeue) { nacked.push({ msg, allUpTo, requeue }); },
    async close() {}
  };

  const connection = {
    async createConfirmChannel() { return channel; },
    async createChannel() { return channel; },
    async close() {},
    on() {}
  };

  return {
    exchanges, queues, bindings, published, acked, nacked, consumers,
    channel, connection,
    lib: { async connect() { return connection; } }
  };
}

module.exports = {
  createFixedClock,
  testConfig,
  createMemoryRepository,
  createFakeClients,
  createFakeMessaging,
  createTestService,
  cleanupPostgresTestFixtures,
  createFakeAmqp,
  createMessaging,
  clone
};
