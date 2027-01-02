'use strict';

const { randomUUID } = require('node:crypto');
const { ROUTING_KEYS } = require('./constants');

function schedulingGroupOf(copilot) {
  const raw = copilot?.completionConditions?.schedulingGroup;
  if (typeof raw === 'string' && raw.trim()) return raw.trim().slice(0, 200);
  return copilot?.copilotId || '';
}

const YIELDING_PAUSE_REASONS = new Set(['round_robin_quantum_expired', 'preparation_yield']);

function pickFairEligible(eligible, groupById, occupiedGroups, { lastServedAtByGroup = new Map(), activeQuantumGroups = new Set() } = {}) {
  if (!eligible.length) return null;
  const waitingGroups = new Set(eligible.map((entry) => groupById.get(entry.copilotId)));
  const yielded = new Set();
  if (waitingGroups.size > 1) {
    for (const group of occupiedGroups) {
      if (waitingGroups.has(group)) yielded.add(group);
    }
    for (const entry of eligible) {
      const group = groupById.get(entry.copilotId);
      if (entry.copilot?.status === 'paused' && YIELDING_PAUSE_REASONS.has(entry.copilot?.pauseReason)) {
        const groupServed = lastServedAtByGroup.get(group) || 0;
        const foreignDue = [...waitingGroups].some((other) => {
          if (other === group) return false;
          const otherServed = lastServedAtByGroup.get(other) || 0;
          return otherServed <= groupServed;
        });
        if (foreignDue) yielded.add(group);
      }
    }
  }
  const notYielded = eligible.filter((entry) => !yielded.has(groupById.get(entry.copilotId)));
  const pool = notYielded.length ? notYielded : eligible;
  // If a non-yielded scheduling group is mid-quantum after a sibling finished
  // discovery early, allow its next sibling to finish the remaining parent turn.
  const continuing = pool.filter((entry) => activeQuantumGroups.has(groupById.get(entry.copilotId)));
  if (continuing.length) {
    return continuing.sort((a, b) =>
      (Number.isFinite(a.position) ? a.position : Number.MAX_SAFE_INTEGER) -
      (Number.isFinite(b.position) ? b.position : Number.MAX_SAFE_INTEGER))[0];
  }
  if (pool.length === 1) return pool[0];
  // Choose the least-recently-served scheduling group first (never-served = 0)
  // so neither a parent with many children nor continuous healthy arrivals can
  // starve an eligible retrying Copilot or another parent. At equal recency,
  // prefer non-retrying work before retrying work, then FIFO queue position.
  let best = pool[0];
  let bestServed = lastServedAtByGroup.get(groupById.get(best.copilotId)) || 0;
  let bestRetrying = best.copilot?.status === 'retrying' ? 1 : 0;
  let bestPos = Number.isFinite(best.position) ? best.position : Number.MAX_SAFE_INTEGER;
  for (let i = 1; i < pool.length; i += 1) {
    const candidate = pool[i];
    const served = lastServedAtByGroup.get(groupById.get(candidate.copilotId)) || 0;
    const retrying = candidate.copilot?.status === 'retrying' ? 1 : 0;
    const pos = Number.isFinite(candidate.position) ? candidate.position : Number.MAX_SAFE_INTEGER;
    if (served < bestServed ||
        (served === bestServed && retrying < bestRetrying) ||
        (served === bestServed && retrying === bestRetrying && pos < bestPos)) {
      best = candidate;
      bestServed = served;
      bestRetrying = retrying;
      bestPos = pos;
    }
  }
  return best;
}

function ms(value) {
  if (!value) return 0;
  const time = new Date(value).getTime();
  return Number.isFinite(time) ? time : 0;
}

function createScheduler({
  repository, resourceManager, config, clock, ownerId, logger = null,
  isCopilotBusy = () => false, reserveCopilot = () => true, releaseCopilot = () => {}
}) {
  const leaderToken = randomUUID();
  const leaderLeaseMs = config.leaderLeaseMs || Math.max(30000, config.leaseMs * 2);

  function isEligibleWaiting(copilot, now) {
    if (!copilot) return false;
    if (copilot.cancelRequested) return false;
    if (['completed', 'failed', 'cancelled', 'blocked', 'pausing'].includes(copilot.status)) return false;
    if (copilot.userPaused) return false;
    if (copilot.status === 'paused') return true; // scheduler-preempted copilot awaiting its next turn
    if (['queued', 'waiting_for_resources', 'draining'].includes(copilot.status)) return true;
    if (copilot.status === 'waiting_for_dependencies') {
      return Boolean(copilot.retryAfter && ms(copilot.retryAfter) <= now.getTime());
    }
    if (copilot.status === 'retrying') {
      return !copilot.retryAfter || ms(copilot.retryAfter) <= now.getTime();
    }
    return false;
  }

  async function acquireSlotFor(copilot, slotKey, now, reason) {
    if (!reserveCopilot(copilot.copilotId)) return null;
    try {
      const leaseId = randomUUID();
      const acquired = await repository.acquireLease({
        leaseId,
        slotKey,
        copilotId: copilot.copilotId,
        ownerId,
        resources: resourceManager.resourcesPerPipeline,
        leaseMs: config.leaseMs,
        quantumMs: config.quantumMs,
        reason,
        now
      });
      if (!acquired) return null;
      await repository.incrementCounter('leases_acquired', 1, { now });
      return { type: 'lease_acquired', copilotId: copilot.copilotId, leaseId, slotKey, reason };
    } finally {
      releaseCopilot(copilot.copilotId);
    }
  }

  async function heartbeat(nowInput = clock.now()) {
    const nowDate = nowInput instanceof Date ? nowInput : new Date(nowInput);
    const result = await repository.renewHeartbeat({
      name: 'copilot-scheduler',
      ownerId,
      token: leaderToken,
      leaderLeaseMs,
      leaseMs: config.leaseMs,
      now: nowDate
    });
    return {
      leader: Boolean(result?.leadershipRenewed),
      leaderInfo: result?.leader || null,
      renewedLeases: result?.renewedLeases || []
    };
  }

  async function tick(now = clock.now()) {
    const nowDate = now instanceof Date ? now : new Date(now);
    const actions = [];
    const leadership = await repository.acquireLeadership({
      name: 'copilot-scheduler',
      ownerId,
      token: leaderToken,
      leaseMs: leaderLeaseMs,
      now: nowDate
    });
    if (!leadership.acquired) {
      return { leader: false, actions, leaderInfo: leadership.leader };
    }

    const expired = await repository.recoverExpiredLeases(nowDate);
    for (const recovered of expired) {
      actions.push({
        type: 'lease_expired_recovered',
        copilotId: recovered.lease.copilotId,
        leaseId: recovered.lease.leaseId,
        target: recovered.target,
        quarantined: Boolean(recovered.quarantined)
      });
    }
    if (expired.length) {
      await repository.incrementCounter('leases_expired', expired.length, { now: nowDate });
    }

    let leases = await repository.listActiveLeases();

    // Renew the heartbeat of leases owned by this scheduler instance.
    for (const lease of leases) {
      if (!['active', 'releasing'].includes(lease.state) || lease.ownerId !== ownerId) continue;
      if (ms(lease.leaseExpiresAt) <= nowDate.getTime()) continue;
      if (lease.state === 'active') {
        const coverage = await repository.getStage(lease.copilotId, 'coverage');
        const blocker = coverage?.metrics?.runtimeBlocker;
        if (blocker?.code === 'WORKER_OWNED_BY_OTHER_PLAN' || blocker?.code === 'WORKER_START_CONFLICT') {
          await repository.markLeaseReleasing({ leaseId: lease.leaseId,
            reason: 'runtime_inconsistent', details: { blocker }, now: nowDate });
          await repository.addAnomaly(lease.copilotId, { stage: 'coverage',
            code: 'RUNTIME_STATE_INCONSISTENT', message: 'Maps ownership is inconsistent; cooperative reconciliation is required',
            details: { blocker, leaseId: lease.leaseId }, now: nowDate });
          actions.push({ type: 'runtime_reconciliation_required', leaseId: lease.leaseId, copilotId: lease.copilotId });
          continue;
        }
      }
      const renewed = await repository.renewLease({
        leaseId: lease.leaseId,
        ownerId,
        leaseMs: config.leaseMs,
        now: nowDate
      });
      if (!renewed) {
        actions.push({ type: 'lease_renew_failed', leaseId: lease.leaseId, copilotId: lease.copilotId });
      }
    }
    leases = await repository.listActiveLeases();

    // Record cooperative pauses that never confirmed within the configured
    // timeout. A timeout is NOT confirmation that the worker released its slot:
    // keep the releasing lease (and its slot ownership/quarantine) in place
    // until the worker confirms release or reconciliation resolves it safely.
    for (const lease of leases) {
      if (lease.state !== 'releasing') continue;
      const pausingStartedMs = ms(lease.pausingStartedAt);
      if (!pausingStartedMs || nowDate.getTime() - pausingStartedMs < config.preemptionConfirmationTimeoutMs) {
        continue;
      }
      const copilot = await repository.getCopilot(lease.copilotId);
      if (!copilot) continue;
      const timeoutCheckpointKey = `preemption-timeout:${lease.leaseId}`;
      const existingTimeout = await repository.getCheckpoint(copilot.copilotId, timeoutCheckpointKey);
      if (existingTimeout) continue;

      const originalPauseReason = copilot.pauseReason || lease.releaseReason || null;
      const timeoutReason = 'preemption_confirmation_timeout';
      const details = {
        leaseId: lease.leaseId,
        slotKey: lease.slotKey,
        pausingStartedAt: lease.pausingStartedAt,
        timeoutMs: config.preemptionConfirmationTimeoutMs,
        originalPauseReason,
        timeoutReason,
        workerReleaseConfirmed: false,
        workerOwnershipPreserved: true
      };
      await repository.addAnomaly(copilot.copilotId, {
        code: 'PREEMPTION_TIMEOUT',
        message: 'Cooperative pause was not confirmed within the configured timeout; checkpoint state was preserved and worker ownership remains quarantined.',
        details,
        now: nowDate
      });
      await repository.setCheckpoint(copilot.copilotId, timeoutCheckpointKey, {
        recordedAt: nowDate,
        ...details
      }, { now: nowDate });
      await repository.recordEvent(copilot.copilotId, 'copilot.preemption_timeout', {
        message: 'Cooperative pause timed out; original pause reason preserved and worker slot remains owned until release is confirmed',
        details,
        now: nowDate
      });
      await repository.recordOutboxEvent({
        eventType: 'copilot.preemption_timeout',
        routingKey: ROUTING_KEYS.reconcile,
        aggregateId: copilot.copilotId,
        copilotId: copilot.copilotId,
        payload: {
          copilotId: copilot.copilotId,
          leaseId: lease.leaseId,
          slotKey: lease.slotKey,
          originalPauseReason,
          timeoutReason
        },
        now: nowDate
      });
      await repository.incrementCounter('preemption_timeouts', 1, { now: nowDate });
      actions.push({
        type: 'preemption_timeout_recovered',
        copilotId: copilot.copilotId,
        leaseId: lease.leaseId,
        slotKey: lease.slotKey,
        pauseReason: originalPauseReason,
        timeoutReason,
        quarantined: true
      });
    }
    leases = await repository.listActiveLeases();

    const queue = await repository.getQueue();
    const groupById = new Map(queue.map((entry) => [entry.copilotId, schedulingGroupOf(entry.copilot)]));
    for (const lease of leases) {
      if (groupById.has(lease.copilotId)) continue;
      const holder = await repository.getCopilot(lease.copilotId);
      groupById.set(lease.copilotId, schedulingGroupOf(holder));
    }
    const occupiedGroups = new Set(
      leases
        .filter((lease) => lease.state === 'active' || lease.state === 'releasing')
        .map((lease) => groupById.get(lease.copilotId))
        .filter(Boolean)
    );
    const activeCopilotIds = new Set(leases.map((lease) => lease.copilotId));
    let eligible = queue.filter((entry) =>
      !activeCopilotIds.has(entry.copilotId) && !isCopilotBusy(entry.copilotId) &&
      isEligibleWaiting(entry.copilot, nowDate)
    );

    const discoveryWaiting = [];
    for (const entry of eligible) {
      const coverage = await repository.getStage(entry.copilotId, 'coverage');
      if (!['completed', 'completed_with_anomalies'].includes(coverage?.status)) discoveryWaiting.push(entry);
    }
    eligible = discoveryWaiting;

    const availability = resourceManager.checkAvailability(
      leases,
      resourceManager.resourcesPerPipeline
    );

    const lastServedAtByGroup = typeof repository.getLastServedByGroup === 'function'
      ? await repository.getLastServedByGroup()
      : new Map();
    const activeQuantumGroups = typeof repository.getActiveQuantumGroups === 'function'
      ? await repository.getActiveQuantumGroups(nowDate)
      : new Set();
    const fairnessContext = { lastServedAtByGroup, activeQuantumGroups };

    if (eligible.length && availability.available) {
      const next = pickFairEligible(eligible, groupById, occupiedGroups, fairnessContext);
      const acquired = await acquireSlotFor(
        next.copilot,
        availability.slotKey,
        nowDate,
        next.copilot.status === 'paused' ? 'round_robin_resume' : 'scheduled_round_robin'
      );
      if (acquired) {
        logger?.info?.({
          service: 'copilot-scheduler',
          eventCategory: 'scheduling',
          operation: 'lease_acquired',
          copilotId: acquired.copilotId,
          parentSchedulingGroup: groupById.get(acquired.copilotId) || acquired.copilotId,
          leaseId: acquired.leaseId,
          slotKey: acquired.slotKey,
          previousStatus: next.copilot.status,
          newStatus: 'running',
          reason: acquired.reason,
          eligibleCount: eligible.length,
          lastServedAt: lastServedAtByGroup.get(groupById.get(acquired.copilotId)) || 0
        }, 'Scheduling lease acquired via fair selection');
        actions.push(acquired);
      }
      await repository.incrementCounter('scheduler_ticks', 1, { now: nowDate });
      return { leader: true, actions, availability, eligibleCount: eligible.length };
    }

    if (eligible.length && !availability.available && availability.reason === 'MEMORY_PRESSURE') {
      const head = pickFairEligible(eligible, groupById, occupiedGroups, fairnessContext);
      if (head.copilot.status === 'queued') {
        await repository.transitionCopilot(head.copilotId, 'waiting_for_resources', {
          reason: 'memory_pressure',
          details: { availability: availability.memory },
          patch: {
            blockingReason: {
              code: 'MEMORY_PRESSURE',
              message: 'Insufficient free memory for another Copilot pipeline',
              freeRatio: availability.memory.freeRatio,
              minRatio: availability.memory.minRatio
            }
          },
          eventType: 'copilot.waiting_for_resources',
          outboxType: 'copilot.schedule',
          routingKey: ROUTING_KEYS.scheduler,
          now: nowDate
        });
        await repository.incrementCounter('resource_waits', 1, { now: nowDate });
        actions.push({ type: 'waiting_for_resources', copilotId: head.copilotId, reason: availability.reason });
      }
    }

    // Conditional round-robin: preempt only when a quantum expired, slots are
    // saturated, and a different scheduling group is waiting. Siblings in the
    // same group do not count as another Copilot and do not end a quantum.
    for (const lease of leases) {
      if (lease.state !== 'active') continue;
      const executionStartedAt = lease.resources?.executionStartedAt || null;
      const isPreparing = lease.resources?.phase === 'preparation' && !executionStartedAt;
      const preparationStartedAt = lease.resources?.preparationStartedAt || lease.acquiredAt || null;
      const holderGroup = groupById.get(lease.copilotId);
      const waiter = eligible.find((entry) => groupById.get(entry.copilotId) !== holderGroup);
      if (isPreparing) {
        const preparationDurationMs = preparationStartedAt
          ? Math.max(0, nowDate.getTime() - ms(preparationStartedAt))
          : 0;
        const remainingQuantumMs = Number.isFinite(Number(lease.resources?.remainingQuantumMs))
          ? Math.max(0, Number(lease.resources.remainingQuantumMs))
          : config.quantumMs;
        // Preparation never consumes the scraping quantum. If another group is
        // waiting and preparation has lasted at least a full quantum without
        // starting M04 execution, cooperatively yield the Maps slot while
        // preserving the full remaining execution budget and checkpoints.
        if (waiter && preparationDurationMs >= config.quantumMs) {
          logger?.info?.({
            copilotId: lease.copilotId,
            leaseId: lease.leaseId,
            holderSchedulingGroup: holderGroup,
            waitingCopilotId: waiter.copilotId,
            preparationStartedAt,
            preparationDurationMs,
            preparationStage: lease.resources?.preparationStage || 'preparation',
            remainingQuantumMs,
            reason: 'preparation_yield'
          }, 'Preparation exceeded quantum duration while another group waits; yielding Maps slot without consuming execution quantum');
          const marked = await repository.markLeaseReleasing({
            leaseId: lease.leaseId,
            reason: 'preparation_yield',
            details: {
              waitingCopilotId: waiter.copilotId,
              waitingSchedulingGroup: groupById.get(waiter.copilotId),
              holderSchedulingGroup: holderGroup,
              preparationStartedAt,
              preparationDurationMs,
              preparationStage: lease.resources?.preparationStage || 'preparation',
              remainingQuantumMs
            },
            now: nowDate
          });
          if (marked) {
            await repository.incrementCounter('preemptions_requested', 1, { now: nowDate });
            actions.push({
              type: 'preparation_yield_requested',
              copilotId: lease.copilotId,
              leaseId: lease.leaseId,
              waitingCopilotId: waiter.copilotId
            });
          }
          break;
        }
        continue;
      }
      if (ms(lease.quantumExpiresAt) > nowDate.getTime()) continue;
      const executionElapsedMs = executionStartedAt
        ? Math.max(0, nowDate.getTime() - ms(executionStartedAt))
        : 0;
      const preparationDurationMs = Number.isFinite(Number(lease.resources?.preparationDurationMs))
        ? Number(lease.resources.preparationDurationMs)
        : (preparationStartedAt ? Math.max(0, nowDate.getTime() - ms(preparationStartedAt)) : 0);
      const remainingQuantumMs = Math.max(0, ms(lease.quantumExpiresAt) - nowDate.getTime());
      if (waiter) {
        const [stages, businesses, leadMembers] = await Promise.all([
          repository.getStages(lease.copilotId),
          repository.countBusinessMembers(lease.copilotId),
          repository.countLeadMembers(lease.copilotId)
        ]);
        const stageState = Object.fromEntries(stages.map(stage => [stage.stage, {
          status: stage.status, externalId: stage.externalId || null,
          metrics: stage.metrics || {}, lastError: stage.lastError || null
        }]));
        logger?.info?.({ copilotId: lease.copilotId, leaseId: lease.leaseId,
          holderSchedulingGroup: holderGroup, waitingCopilotId: waiter.copilotId,
          quantumStartedAt: lease.quantumStartedAt, quantumExpiresAt: lease.quantumExpiresAt,
          leaseAcquiredAt: lease.acquiredAt, preparationStartedAt, preparationDurationMs,
          executionStartedAt, executionElapsedMs, remainingQuantumMs,
          reason: 'round_robin_quantum_expired',
          businesses, leadMembers, stages: stageState },
        'Parent quantum expired; recording discovery and extraction progress before cooperative release');
        const marked = await repository.markLeaseReleasing({
          leaseId: lease.leaseId,
          reason: 'round_robin_quantum_expired',
          details: {
            quantumStartedAt: lease.quantumStartedAt,
            quantumExpiresAt: lease.quantumExpiresAt,
            waitingCopilotId: waiter.copilotId,
            waitingSchedulingGroup: groupById.get(waiter.copilotId),
            holderSchedulingGroup: holderGroup,
            preparationStartedAt, preparationDurationMs,
            executionStartedAt, executionElapsedMs, remainingQuantumMs,
            businesses, leadMembers, stages: stageState
          },
          now: nowDate
        });
        if (marked) {
          await repository.incrementCounter('preemptions_requested', 1, { now: nowDate });
          actions.push({
            type: 'preemption_requested',
            copilotId: lease.copilotId,
            leaseId: lease.leaseId,
            waitingCopilotId: waiter.copilotId
          });
        }
        break;
      }
      const extended = await repository.extendQuantum({
        leaseId: lease.leaseId,
        quantumMs: config.quantumMs,
        now: nowDate
      });
      if (extended) {
        await repository.incrementCounter('quantum_extensions', 1, { now: nowDate });
        await repository.recordEvent(lease.copilotId, 'copilot.quantum_extended', {
          message: 'Quantum expired with no other scheduling group waiting; running Copilot continues without pause',
          details: {
            leaseId: lease.leaseId,
            previousQuantumExpiresAt: lease.quantumExpiresAt,
            quantumExpiresAt: extended.quantumExpiresAt,
            schedulingGroup: holderGroup
          },
          now: nowDate
        });
        actions.push({
          type: 'quantum_extended',
          copilotId: lease.copilotId,
          leaseId: lease.leaseId
        });
      }
    }

    await repository.incrementCounter('scheduler_ticks', 1, { now: nowDate });
    return {
      leader: true,
      actions,
      availability,
      eligibleCount: eligible.length,
      leaderInfo: leadership.leader
    };
  }

  async function isLeader(now = clock.now()) {
    const leader = await repository.getLeadership();
    return leader?.ownerId === ownerId && leader.leaseToken === leaderToken &&
      new Date(leader.expiresAt).getTime() > new Date(now).getTime();
  }

  return { tick, heartbeat, isLeader, isEligibleWaiting };
}

module.exports = { createScheduler, schedulingGroupOf, pickFairEligible };
