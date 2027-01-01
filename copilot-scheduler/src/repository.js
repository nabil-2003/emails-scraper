'use strict';

const fs = require('node:fs/promises');
const path = require('node:path');
const { randomUUID } = require('node:crypto');

const SCHEMA = 'copilot_scheduler';

function checkpointNow(options) {
  if (!options || typeof options !== 'object' || options instanceof Date ||
      Array.isArray(options) || !(options.now instanceof Date) ||
      !Number.isFinite(options.now.getTime())) {
    throw new TypeError('setCheckpoint requires { now: valid Date }');
  }
  return options.now;
}

function json(value, fallback = {}) {
  if (value === null || value === undefined) return fallback;
  return value;
}

function copilotToJson(row) {
  if (!row) return null;
  return {
    copilotId: row.copilot_id,
    idempotencyKey: row.idempotency_key,
    name: row.name,
    country: row.country,
    city: row.city,
    keyword: row.keyword,
    completionConditions: json(row.completion_conditions, {}),
    status: row.status,
    userPaused: row.user_paused,
    pauseReason: row.pause_reason,
    cancelRequested: row.cancel_requested,
    externalCompletionRequested: row.external_completion_requested,
    externalCompletionRequestedAt: row.external_completion_requested_at,
    completionType: row.completion_type,
    completionReason: row.completion_reason,
    cumulativeDiscoveryMs: Number(row.cumulative_discovery_ms || 0),
    currentWindowStartedAt: row.current_window_started_at,
    retryAfter: row.retry_after,
    lastError: row.last_error,
    blockingReason: row.blocking_reason,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
    startedAt: row.started_at,
    finishedAt: row.finished_at
  };
}

function stageToJson(row) {
  if (!row) return null;
  return {
    copilotId: row.copilot_id,
    stage: row.stage,
    status: row.status,
    externalId: row.external_id,
    checkpoint: json(row.checkpoint, {}),
    metrics: json(row.metrics, {}),
    attemptCount: Number(row.attempt_count || 0),
    lastError: row.last_error,
    startedAt: row.started_at,
    completedAt: row.completed_at,
    updatedAt: row.updated_at
  };
}

function leaseToJson(row) {
  if (!row) return null;
  return {
    leaseId: row.lease_id,
    slotKey: row.slot_key,
    copilotId: row.copilot_id,
    ownerId: row.owner_id,
    state: row.state,
    resources: json(row.resources, {}),
    leaseExpiresAt: row.lease_expires_at,
    quantumStartedAt: row.quantum_started_at,
    quantumExpiresAt: row.quantum_expires_at,
    acquiredAt: row.acquired_at,
    renewedAt: row.renewed_at,
    pausingStartedAt: row.pausing_started_at,
    releasedAt: row.released_at,
    releaseReason: row.release_reason,
    createdAt: row.created_at,
    updatedAt: row.updated_at
  };
}

function externalJobToJson(row) {
  if (!row) return null;
  return {
    externalJobId: Number(row.external_job_id),
    copilotId: row.copilot_id,
    stage: row.stage,
    kind: row.kind,
    externalId: row.external_id,
    requestKey: row.request_key,
    status: row.status,
    requestPayload: json(row.request_payload, {}),
    result: json(row.result, {}),
    attemptCount: Number(row.attempt_count || 0),
    lastError: row.last_error,
    correlationId: row.correlation_id,
    lastPolledAt: row.last_polled_at,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
    finishedAt: row.finished_at
  };
}

function eventToJson(row) {
  if (!row) return null;
  return {
    eventId: Number(row.event_id),
    copilotId: row.copilot_id,
    eventType: row.event_type,
    stage: row.stage,
    message: row.message,
    details: json(row.details, {}),
    createdAt: row.created_at
  };
}

function anomalyToJson(row) {
  if (!row) return null;
  return {
    anomalyId: Number(row.anomaly_id),
    copilotId: row.copilot_id,
    stage: row.stage,
    code: row.code,
    message: row.message,
    details: json(row.details, {}),
    createdAt: row.created_at,
    resolvedAt: row.resolved_at
  };
}

function transitionToJson(row) {
  if (!row) return null;
  return {
    transitionId: Number(row.transition_id),
    copilotId: row.copilot_id,
    fromState: row.from_state,
    toState: row.to_state,
    reason: row.reason,
    details: json(row.details, {}),
    createdAt: row.created_at
  };
}

function outboxToJson(row) {
  if (!row) return null;
  return {
    eventId: row.event_id,
    eventType: row.event_type,
    routingKey: row.routing_key,
    aggregateId: row.aggregate_id,
    copilotId: row.copilot_id,
    stage: row.stage,
    correlationId: row.correlation_id,
    schemaVersion: Number(row.schema_version || 1),
    payload: json(row.payload, {}),
    attempts: Number(row.attempts || 0),
    lastError: row.last_error,
    createdAt: row.created_at,
    publishedAt: row.published_at
  };
}

function blockingToJson(row) {
  if (!row) return null;
  return {
    conditionId: Number(row.condition_id),
    copilotId: row.copilot_id,
    code: row.code,
    message: row.message,
    details: json(row.details, {}),
    active: row.active,
    createdAt: row.created_at,
    resolvedAt: row.resolved_at
  };
}

function retryToJson(row) {
  if (!row) return null;
  return {
    operationKey: row.operation_key,
    copilotId: row.copilot_id,
    stage: row.stage,
    attemptCount: Number(row.attempt_count || 0),
    maxAttempts: Number(row.max_attempts || 1),
    nextAttemptAt: row.next_attempt_at,
    status: row.status,
    lastError: row.last_error,
    createdAt: row.created_at,
    updatedAt: row.updated_at
  };
}

function businessMemberToJson(row) {
  if (!row) return null;
  return {
    copilotId: row.copilot_id,
    businessId: row.business_id,
    status: row.status,
    sourcePlanId: row.source_plan_id,
    sourceCoverageId: row.source_coverage_id,
    canonicalName: row.canonical_name,
    countryCode: row.country_code,
    city: row.city,
    websiteUrl: row.website_url,
    firstSeenAt: row.first_seen_at,
    lastSeenAt: row.last_seen_at
  };
}

function leadMemberToJson(row) {
  if (!row) return null;
  return {
    copilotId: row.copilot_id,
    businessId: row.business_id,
    emailId: row.email_id,
    email: row.email,
    companyName: row.company_name,
    websiteUrl: row.website_url,
    sourceUrl: row.source_url,
    validationStatus: row.validation_status,
    associationStatus: row.association_status,
    qualityScore: Number(row.quality_score || 0),
    preferred: row.is_preferred,
    firstSeenAt: row.first_seen_at,
    lastSeenAt: row.last_seen_at
  };
}

function checkpointToJson(row) {
  if (!row) return null;
  return {
    copilotId: row.copilot_id,
    checkpointKey: row.checkpoint_key,
    cursor: json(row.cursor, {}),
    updatedAt: row.updated_at
  };
}

async function runMigrations(pool) {
  const directory = path.join(__dirname, '..', 'db', 'migrations');
  const files = (await fs.readdir(directory)).filter((file) => file.endsWith('.sql')).sort();
  const client = await pool.connect();
  try {
    await client.query(`CREATE SCHEMA IF NOT EXISTS ${SCHEMA}`);
    await client.query(
      `CREATE TABLE IF NOT EXISTS ${SCHEMA}.schema_migrations (
         version TEXT PRIMARY KEY,
         applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
       )`
    );
    // Serialize concurrent startups without relying on a migration-specific lock table.
    await client.query(`SELECT pg_advisory_lock(hashtext('copilot_scheduler.migrations'))`);
    try {
      for (const file of files) {
        const version = file.replace(/\.sql$/, '');
        const applied = await client.query(
          `SELECT 1 FROM ${SCHEMA}.schema_migrations WHERE version = $1`,
          [version]
        );
        if (applied.rowCount) continue;
        const sql = await fs.readFile(path.join(directory, file), 'utf8');
        await client.query('BEGIN');
        try {
          await client.query(sql);
          await client.query(
            `INSERT INTO ${SCHEMA}.schema_migrations (version) VALUES ($1) ON CONFLICT DO NOTHING`,
            [version]
          );
          await client.query('COMMIT');
        } catch (error) {
          await client.query('ROLLBACK');
          throw error;
        }
      }
    } finally {
      await client.query(`SELECT pg_advisory_unlock(hashtext('copilot_scheduler.migrations'))`);
    }
  } finally {
    client.release();
  }
}

class CopilotSchedulerRepository {
  constructor(pool) {
    this.pool = pool;
  }

  async orphanedScheduledPlan(planId, { excludeCopilotId = null, now = null } = {}) {
    const result = await this.pool.query(
      `SELECT s.copilot_id FROM ${SCHEMA}.copilot_pipeline_stages s
       WHERE ((s.stage = 'search_plan'
           AND (s.external_id = $1 OR s.checkpoint->>'planId' = $1))
         OR (s.stage = 'coverage' AND EXISTS (
           SELECT 1 FROM coverage_engine.zones z
           WHERE (z.coverage_id::text = s.external_id
               OR z.coverage_id::text = s.checkpoint->>'coverageId')
             AND z.plan_id::text = $1)))
         AND ($2::text IS NULL OR s.copilot_id <> $2)
         AND NOT EXISTS (
           SELECT 1 FROM ${SCHEMA}.scheduling_leases l
           WHERE l.copilot_id = s.copilot_id
             AND l.state IN ('active', 'releasing')
             AND l.lease_expires_at > COALESCE($3::timestamptz, NOW()))
       LIMIT 1`, [planId, excludeCopilotId, now]
    );
    return result.rows[0]?.copilot_id || null;
  }

  async ping() {
    await this.pool.query('SELECT 1');
    return true;
  }

  async withTransaction(fn) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const result = await fn(client);
      await client.query('COMMIT');
      return result;
    } catch (error) {
      await client.query('ROLLBACK').catch(() => {});
      throw error;
    } finally {
      client.release();
    }
  }

  async _event(client, copilotId, eventType, { stage = null, message = null, details = {}, now } = {}) {
    const result = await client.query(
      `INSERT INTO ${SCHEMA}.copilot_events
         (copilot_id, event_type, stage, message, details, created_at)
       VALUES ($1, $2, $3, $4, $5::jsonb, $6)
       RETURNING *`,
      [copilotId, eventType, stage, message, JSON.stringify(details || {}), now]
    );
    return eventToJson(result.rows[0]);
  }

  async _transition(client, copilotId, fromState, toState, { reason = null, details = {}, now } = {}) {
    const result = await client.query(
      `INSERT INTO ${SCHEMA}.state_transitions
         (copilot_id, from_state, to_state, reason, details, created_at)
       VALUES ($1, $2, $3, $4, $5::jsonb, $6)
       RETURNING *`,
      [copilotId, fromState, toState, reason, JSON.stringify(details || {}), now]
    );
    return transitionToJson(result.rows[0]);
  }

  async _anomaly(client, copilotId, { stage = null, code, message, details = {}, now }) {
    const result = await client.query(
      `INSERT INTO ${SCHEMA}.anomalies
         (copilot_id, stage, code, message, details, created_at)
       VALUES ($1, $2, $3, $4, $5::jsonb, $6)
       RETURNING *`,
      [copilotId, stage, code, message, JSON.stringify(details || {}), now]
    );
    return anomalyToJson(result.rows[0]);
  }

  async _outbox(client, {
    eventType, routingKey, aggregateId = null, copilotId = null, stage = null,
    correlationId = null, schemaVersion = 1, payload = {}, now, eventId = null
  }) {
    if (!routingKey) return null;
    const result = await client.query(
      `INSERT INTO ${SCHEMA}.outbox_events
         (event_id, event_type, routing_key, aggregate_id, copilot_id, stage,
          correlation_id, schema_version, payload, created_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::jsonb, $10)
       ON CONFLICT (event_id) DO NOTHING
       RETURNING *`,
      [
        eventId || randomUUID(), eventType, routingKey, aggregateId, copilotId, stage,
        correlationId, schemaVersion, JSON.stringify(payload || {}), now
      ]
    );
    return outboxToJson(result.rows[0] || null);
  }

  async _enqueue(client, copilotId, now) {
    await client.query(`SELECT pg_advisory_xact_lock(hashtext('copilot_scheduler.queue'))`);
    const existing = await client.query(
      `SELECT * FROM ${SCHEMA}.scheduling_queue WHERE copilot_id = $1`,
      [copilotId]
    );
    if (existing.rowCount) return existing.rows[0];
    const position = await client.query(
      `SELECT COALESCE(MAX(position), 0)::bigint + 1 AS next_position
       FROM ${SCHEMA}.scheduling_queue`
    );
    const result = await client.query(
      `INSERT INTO ${SCHEMA}.scheduling_queue (copilot_id, position, enqueued_at, updated_at)
       VALUES ($1, $2, $3, $3) RETURNING *`,
      [copilotId, position.rows[0].next_position, now]
    );
    return result.rows[0];
  }

  async _removeQueue(client, copilotId) {
    await client.query(
      `DELETE FROM ${SCHEMA}.scheduling_queue WHERE copilot_id = $1`,
      [copilotId]
    );
  }

  async _getCopilotForUpdate(client, copilotId) {
    const result = await client.query(
      `SELECT * FROM ${SCHEMA}.copilots WHERE copilot_id = $1 FOR UPDATE`,
      [copilotId]
    );
    return result.rows[0] || null;
  }

  async _updateCopilotRow(client, copilotId, patch, now) {
    const columns = {
      name: 'name',
      country: 'country',
      city: 'city',
      keyword: 'keyword',
      completionConditions: 'completion_conditions',
      status: 'status',
      userPaused: 'user_paused',
      pauseReason: 'pause_reason',
      cancelRequested: 'cancel_requested',
      externalCompletionRequested: 'external_completion_requested',
      externalCompletionRequestedAt: 'external_completion_requested_at',
      completionType: 'completion_type',
      completionReason: 'completion_reason',
      cumulativeDiscoveryMs: 'cumulative_discovery_ms',
      currentWindowStartedAt: 'current_window_started_at',
      retryAfter: 'retry_after',
      lastError: 'last_error',
      blockingReason: 'blocking_reason',
      startedAt: 'started_at',
      finishedAt: 'finished_at'
    };
    const sets = [];
    const params = [copilotId];
    for (const [key, column] of Object.entries(columns)) {
      if (!Object.hasOwn(patch, key)) continue;
      params.push(patch[key] === undefined ? null : patch[key]);
      let place = `$${params.length}`;
      if (['completionConditions', 'lastError', 'blockingReason'].includes(key)) {
        place = `${place}::jsonb`;
        params[params.length - 1] = patch[key] === null || patch[key] === undefined
          ? null
          : JSON.stringify(patch[key]);
      }
      sets.push(`${column} = ${place}`);
    }
    if (!sets.length) sets.push('status = status');
    params.push(now);
    const result = await client.query(
      `UPDATE ${SCHEMA}.copilots SET ${sets.join(', ')}, updated_at = $${params.length}
       WHERE copilot_id = $1 RETURNING *`,
      params
    );
    return result.rows[0] || null;
  }

  // ---------------------------------------------------------------------------
  // Copilots, queue, and lifecycle
  // ---------------------------------------------------------------------------

  async createCopilot({
    copilotId, idempotencyKey = null, name = null, country, city, keyword,
    completionConditions = {}, now
  }) {
    return this.withTransaction(async (client) => {
      if (idempotencyKey) {
        const byKey = await client.query(
          `SELECT * FROM ${SCHEMA}.copilots WHERE idempotency_key = $1`,
          [idempotencyKey]
        );
        if (byKey.rowCount) {
          return { copilot: copilotToJson(byKey.rows[0]), created: false, matchedBy: 'idempotencyKey' };
        }
      }
      if (copilotId) {
        const existing = await client.query(
          `SELECT * FROM ${SCHEMA}.copilots WHERE copilot_id = $1`,
          [copilotId]
        );
        if (existing.rowCount) {
          return { copilot: copilotToJson(existing.rows[0]), created: false, matchedBy: 'copilotId' };
        }
      }
      await client.query(
        `INSERT INTO ${SCHEMA}.copilots
           (copilot_id, idempotency_key, name, country, city, keyword,
            completion_conditions, status, created_at, updated_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, 'queued', $8, $8)`,
        [
          copilotId, idempotencyKey, name, country, city || null, keyword,
          JSON.stringify(completionConditions || {}), now
        ]
      );
      for (const stage of ['geographic', 'search_plan', 'coverage', 'deduplication', 'extraction']) {
        await client.query(
          `INSERT INTO ${SCHEMA}.copilot_pipeline_stages
             (copilot_id, stage, status, updated_at)
           VALUES ($1, $2, 'pending', $3)`,
          [copilotId, stage, now]
        );
      }
      await this._enqueue(client, copilotId, now);
      await this._transition(client, copilotId, null, 'queued', {
        reason: 'registered', details: { idempotencyKey }, now
      });
      await this._event(client, copilotId, 'copilot.registered', {
        message: 'Copilot registered and appended to the scheduling queue',
        details: { country, city, keyword }, now
      });
      await this._outbox(client, {
        eventType: 'copilot.registered',
        routingKey: 'copilot.schedule',
        aggregateId: copilotId,
        copilotId,
        payload: { copilotId, status: 'queued' },
        now
      });
      const row = await client.query(
        `SELECT * FROM ${SCHEMA}.copilots WHERE copilot_id = $1`,
        [copilotId]
      );
      return { copilot: copilotToJson(row.rows[0]), created: true, matchedBy: null };
    });
  }

  async getCopilot(copilotId) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.copilots WHERE copilot_id = $1`,
      [copilotId]
    );
    return copilotToJson(result.rows[0]);
  }

  async getCopilotByIdempotencyKey(idempotencyKey) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.copilots WHERE idempotency_key = $1`,
      [idempotencyKey]
    );
    return copilotToJson(result.rows[0]);
  }

  async listCopilots({ status = null, country = null, city = null, keyword = null, limit = 100, offset = 0 } = {}) {
    const params = [];
    const where = [];
    const add = (value) => {
      params.push(value);
      return `$${params.length}`;
    };
    if (status) where.push(`status = ${add(status)}`);
    if (country) where.push(`lower(country) = lower(${add(country)})`);
    if (city) where.push(`lower(COALESCE(city, '')) = lower(${add(city)})`);
    if (keyword) where.push(`lower(keyword) = lower(${add(keyword)})`);
    const whereSql = where.length ? `WHERE ${where.join(' AND ')}` : '';
    const count = await this.pool.query(
      `SELECT COUNT(*)::int AS total FROM ${SCHEMA}.copilots ${whereSql}`,
      params
    );
    const rows = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.copilots ${whereSql}
       ORDER BY created_at, copilot_id
       LIMIT ${add(limit)} OFFSET ${add(offset)}`,
      params
    );
    return { total: count.rows[0].total, items: rows.rows.map(copilotToJson) };
  }

  async updateCopilot(copilotId, patch, { now } = { now: new Date() }) {
    return this.withTransaction(async (client) => {
      const row = await this._updateCopilotRow(client, copilotId, patch, now);
      return copilotToJson(row);
    });
  }

  async addCumulativeDiscoveryMs(copilotId, deltaMs, { now } = { now: new Date() }) {
    const delta = Math.max(0, Math.round(Number(deltaMs) || 0));
    if (!delta) return this.getCopilot(copilotId);
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.copilots SET
         cumulative_discovery_ms = cumulative_discovery_ms + $2,
         updated_at = $3
       WHERE copilot_id = $1 RETURNING *`,
      [copilotId, delta, now]
    );
    return copilotToJson(result.rows[0]);
  }

  async deleteCopilot(copilotId) {
    const result = await this.pool.query(
      `DELETE FROM ${SCHEMA}.copilots WHERE copilot_id = $1 RETURNING copilot_id`,
      [copilotId]
    );
    return result.rowCount > 0;
  }

  async transitionCopilot(copilotId, toState, {
    reason = null, details = {}, patch = {}, eventType = null, eventMessage = null,
    outboxType = null, routingKey = null, now
  } = { now: new Date() }) {
    return this.withTransaction(async (client) => {
      const current = await this._getCopilotForUpdate(client, copilotId);
      if (!current) return null;
      const updated = await this._updateCopilotRow(
        client, copilotId, { ...patch, status: toState }, now
      );
      if (current.status !== toState) {
        await this._transition(client, copilotId, current.status, toState, { reason, details, now });
      }
      if (eventType) {
        await this._event(client, copilotId, eventType, { message: eventMessage, details, now });
      } else if (current.status !== toState) {
        await this._event(client, copilotId, 'copilot.state_changed', {
          message: reason || `${current.status} -> ${toState}`,
          details: { from: current.status, to: toState, ...details },
          now
        });
      }
      if (outboxType && routingKey) {
        await this._outbox(client, {
          eventType: outboxType,
          routingKey,
          aggregateId: copilotId,
          copilotId,
          payload: { copilotId, status: toState, ...details },
          now
        });
      }
      return copilotToJson(updated);
    });
  }

  async recordOutboxEvent({
    eventType, routingKey, aggregateId = null, copilotId = null, stage = null,
    correlationId = null, payload = {}, eventId = null, now
  }) {
    return this.withTransaction((client) => this._outbox(client, {
      eventType, routingKey, aggregateId, copilotId, stage,
      correlationId, payload, eventId, now
    }));
  }

  async recordEvent(copilotId, eventType, { stage = null, message = null, details = {}, now } = { now: new Date() }) {
    return this.withTransaction((client) =>
      this._event(client, copilotId, eventType, { stage, message, details, now })
    );
  }

  async addAnomaly(copilotId, { stage = null, code, message, details = {}, now } = { now: new Date() }) {
    return this.withTransaction((client) =>
      this._anomaly(client, copilotId, { stage, code, message, details, now })
    );
  }

  async listEvents(copilotId, { limit = 100, offset = 0 } = {}) {
    const count = await this.pool.query(
      `SELECT COUNT(*)::int AS total FROM ${SCHEMA}.copilot_events WHERE copilot_id = $1`,
      [copilotId]
    );
    const rows = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.copilot_events WHERE copilot_id = $1
       ORDER BY event_id DESC LIMIT $2 OFFSET $3`,
      [copilotId, limit, offset]
    );
    return { total: count.rows[0].total, items: rows.rows.map(eventToJson) };
  }

  async listAnomalies(copilotId, { limit = 100, offset = 0 } = {}) {
    const count = await this.pool.query(
      `SELECT COUNT(*)::int AS total FROM ${SCHEMA}.anomalies WHERE copilot_id = $1`,
      [copilotId]
    );
    const rows = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.anomalies WHERE copilot_id = $1
       ORDER BY anomaly_id DESC LIMIT $2 OFFSET $3`,
      [copilotId, limit, offset]
    );
    return { total: count.rows[0].total, items: rows.rows.map(anomalyToJson) };
  }

  async listTransitions(copilotId, { limit = 100, offset = 0 } = {}) {
    const count = await this.pool.query(
      `SELECT COUNT(*)::int AS total FROM ${SCHEMA}.state_transitions WHERE copilot_id = $1`,
      [copilotId]
    );
    const rows = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.state_transitions WHERE copilot_id = $1
       ORDER BY transition_id DESC LIMIT $2 OFFSET $3`,
      [copilotId, limit, offset]
    );
    return { total: count.rows[0].total, items: rows.rows.map(transitionToJson) };
  }

  async getQueue() {
    const result = await this.pool.query(
      `SELECT q.copilot_id, q.position, q.enqueued_at, q.updated_at,
              c.*
       FROM ${SCHEMA}.scheduling_queue q
       JOIN ${SCHEMA}.copilots c ON c.copilot_id = q.copilot_id
       ORDER BY q.position ASC`
    );
    return result.rows.map((row) => ({
      copilotId: row.copilot_id,
      position: Number(row.position),
      enqueuedAt: row.enqueued_at,
      updatedAt: row.updated_at,
      copilot: copilotToJson(row)
    }));
  }

  async getQueuePage({ limit = 100, offset = 0 } = {}) {
    const count = await this.pool.query(
      `SELECT COUNT(*)::int AS total FROM ${SCHEMA}.scheduling_queue`
    );
    const result = await this.pool.query(
      `SELECT q.copilot_id, q.position, q.enqueued_at, q.updated_at,
              c.*
       FROM ${SCHEMA}.scheduling_queue q
       JOIN ${SCHEMA}.copilots c ON c.copilot_id = q.copilot_id
       ORDER BY q.position ASC
       LIMIT $1 OFFSET $2`,
      [limit, offset]
    );
    const total = count.rows[0].total;
    return {
      total,
      items: result.rows.map((row) => ({
        copilotId: row.copilot_id,
        position: Number(row.position),
        enqueuedAt: row.enqueued_at,
        updatedAt: row.updated_at,
        copilot: copilotToJson(row)
      })),
      nextOffset: offset + result.rows.length < total ? offset + result.rows.length : null
    };
  }

  async enqueueCopilot(copilotId, { now } = { now: new Date() }) {
    return this.withTransaction((client) => this._enqueue(client, copilotId, now));
  }

  async removeFromQueue(copilotId) {
    await this.pool.query(
      `DELETE FROM ${SCHEMA}.scheduling_queue WHERE copilot_id = $1`,
      [copilotId]
    );
  }

  // ---------------------------------------------------------------------------
  // Scheduling leases
  // ---------------------------------------------------------------------------

  async listActiveLeases() {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.scheduling_leases
       WHERE state IN ('active', 'releasing')
       ORDER BY acquired_at, lease_id`
    );
    return result.rows.map(leaseToJson);
  }

  async getLastServedByGroup() {
    const result = await this.pool.query(
      `SELECT COALESCE(NULLIF(BTRIM(c.completion_conditions->>'schedulingGroup'), ''), c.copilot_id) AS scheduling_group,
              MAX(GREATEST(l.acquired_at, COALESCE(l.released_at, l.acquired_at))) AS last_served_at
       FROM ${SCHEMA}.scheduling_leases l
       JOIN ${SCHEMA}.copilots c ON c.copilot_id = l.copilot_id
       WHERE l.resources ? 'executionStartedAt'
       GROUP BY 1`
    );
    const map = new Map();
    for (const row of result.rows) {
      const ts = new Date(row.last_served_at).getTime();
      if (row.scheduling_group && Number.isFinite(ts)) {
        map.set(row.scheduling_group, ts);
      }
    }
    return map;
  }

  async getActiveQuantumGroups(now) {
    const result = await this.pool.query(
      `SELECT DISTINCT COALESCE(NULLIF(BTRIM(c.completion_conditions->>'schedulingGroup'), ''), c.copilot_id) AS scheduling_group
       FROM ${SCHEMA}.scheduling_leases l
       JOIN ${SCHEMA}.copilots c ON c.copilot_id = l.copilot_id
       WHERE l.state = 'released'
         AND l.release_reason = 'discovery_completed'
         AND l.quantum_expires_at > $1`,
      [now]
    );
    return new Set(result.rows.map((row) => row.scheduling_group).filter(Boolean));
  }

  async getLease(leaseId) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.scheduling_leases WHERE lease_id = $1`,
      [leaseId]
    );
    return leaseToJson(result.rows[0]);
  }

  async getActiveLeaseForCopilot(copilotId) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.scheduling_leases
       WHERE copilot_id = $1 AND state IN ('active', 'releasing')
       ORDER BY acquired_at DESC LIMIT 1`,
      [copilotId]
    );
    return leaseToJson(result.rows[0]);
  }

  async beginQuotaCompletion(copilotId, { now }) {
    return this.withTransaction(async (client) => {
      const copilot = await this._getCopilotForUpdate(client, copilotId);
      if (!copilot) return null;
      const owned = await client.query(
        `SELECT * FROM ${SCHEMA}.scheduling_leases
         WHERE copilot_id = $1 AND state IN ('active', 'releasing')
         ORDER BY acquired_at DESC LIMIT 1`, [copilotId]
      );
      if (owned.rowCount || copilot.status === 'completed') {
        return { copilot: copilotToJson(copilot), lease: leaseToJson(owned.rows[0]) };
      }
      const updated = await this._updateCopilotRow(client, copilotId, {
        status: 'pausing', userPaused: true,
        externalCompletionRequested: true,
        externalCompletionRequestedAt: copilot.external_completion_requested_at || now,
        completionType: 'external', completionReason: 'quota_reached',
        blockingReason: null, retryAfter: null
      }, now);
      await this._removeQueue(client, copilotId);
      if (copilot.status !== 'pausing') {
        await this._transition(client, copilotId, copilot.status, 'pausing', {
          reason: 'quota_reached', now
        });
      }
      await this._event(client, copilotId, 'copilot.quota_completion_requested', {
        message: 'Quota completion claimed; stopping external work before terminal transition', now
      });
      return { copilot: copilotToJson(updated), lease: null };
    });
  }

  async acquireLease({
    leaseId, slotKey, copilotId, ownerId, resources = {},
    leaseMs, quantumMs, reason = 'scheduled', now
  }) {
    return this.withTransaction(async (client) => {
      await client.query(`SELECT pg_advisory_xact_lock(hashtext('copilot_scheduler.leases'))`);
      const copilot = await this._getCopilotForUpdate(client, copilotId);
      if (!copilot) return null;
      if (copilot.user_paused || copilot.cancel_requested ||
          !['queued', 'paused', 'waiting_for_resources', 'retrying', 'draining'].includes(copilot.status) ||
          (copilot.status === 'retrying' && copilot.retry_after &&
           new Date(copilot.retry_after).getTime() > new Date(now).getTime())) return null;
      const existingForCopilot = await client.query(
        `SELECT 1 FROM ${SCHEMA}.scheduling_leases
         WHERE copilot_id = $1 AND state IN ('active', 'releasing')`,
        [copilotId]
      );
      if (existingForCopilot.rowCount) return null;
      const existingSlot = await client.query(
        `SELECT 1 FROM ${SCHEMA}.scheduling_leases
         WHERE slot_key = $1 AND state IN ('active', 'releasing')`,
        [slotKey]
      );
      if (existingSlot.rowCount) return null;
      const group = copilot.completion_conditions?.schedulingGroup;
      const prior = group ? await client.query(
        `SELECT l.quantum_started_at, l.quantum_expires_at, l.resources, l.state, l.release_reason
         FROM ${SCHEMA}.scheduling_leases l
         JOIN ${SCHEMA}.copilots c ON c.copilot_id = l.copilot_id
         WHERE c.completion_conditions->>'schedulingGroup' = $1
           AND (l.quantum_expires_at > $2
                OR (l.state = 'released'
                    AND COALESCE(l.release_reason, '') <> 'round_robin_quantum_expired'
                    AND (l.resources->>'remainingQuantumMs')::numeric > 0))
         ORDER BY l.updated_at DESC, l.quantum_expires_at DESC LIMIT 1`, [group, now]) : null;
      const inherited = prior?.rows[0];
      const inheritedResources = json(inherited?.resources, {});
      const inheritedRemaining = Number(inheritedResources.remainingQuantumMs);
      const hasSavedRemaining = Number.isFinite(inheritedRemaining) && inheritedRemaining > 0 &&
        inherited?.state === 'released' && inherited?.release_reason !== 'round_robin_quantum_expired';
      const nowMs = new Date(now).getTime();
      const leaseResources = { ...resources, preparationStartedAt: new Date(now).toISOString() };
      let quantumStart = now;
      let quantumEnd = new Date(nowMs + quantumMs);
      if (hasSavedRemaining) {
        const budgetMs = Math.min(quantumMs, Math.max(0, inheritedRemaining));
        leaseResources.remainingQuantumMs = budgetMs;
        leaseResources.quantumBudgetMs = budgetMs;
        quantumStart = now;
        quantumEnd = new Date(nowMs + budgetMs);
      } else if (inherited && new Date(inherited.quantum_expires_at).getTime() > nowMs) {
        quantumStart = inherited.quantum_started_at || now;
        quantumEnd = inherited.quantum_expires_at;
        leaseResources.quantumInherited = true;
        if (inheritedResources.executionStartedAt) {
          leaseResources.executionStartedAt = inheritedResources.executionStartedAt;
        }
      }
      const leaseResult = await client.query(
        `INSERT INTO ${SCHEMA}.scheduling_leases
           (lease_id, slot_key, copilot_id, owner_id, state, resources,
            lease_expires_at, quantum_started_at, quantum_expires_at,
            acquired_at, renewed_at, created_at, updated_at)
         VALUES ($1, $2, $3, $4, 'active', $5::jsonb,
                 $6::timestamptz + ($7 * INTERVAL '1 millisecond'),
                 $8, $9,
                 $6, $6, $6, $6)
         RETURNING *`,
        [leaseId, slotKey, copilotId, ownerId, JSON.stringify(leaseResources),
          now, leaseMs, quantumStart, quantumEnd]
      );
      await this._removeQueue(client, copilotId);
      const updated = await this._updateCopilotRow(client, copilotId, {
        status: 'running',
        pauseReason: null,
        retryAfter: null,
        blockingReason: null,
        startedAt: copilot.started_at || now,
        currentWindowStartedAt: copilot.current_window_started_at || now,
        finishedAt: null
      }, now);
      await this._transition(client, copilotId, copilot.status, 'running', {
        reason, details: { leaseId, slotKey }, now
      });
      await this._event(client, copilotId, 'copilot.lease_acquired', {
        message: 'Scheduling lease acquired; pipeline running',
        details: { leaseId, slotKey, quantumMs }, now
      });
      await this._outbox(client, {
        eventType: 'copilot.started',
        routingKey: 'copilot.schedule',
        aggregateId: copilotId,
        copilotId,
        payload: { copilotId, leaseId, slotKey },
        now
      });
      return { lease: leaseToJson(leaseResult.rows[0]), copilot: copilotToJson(updated) };
    });
  }

  async renewLease({ leaseId, ownerId, leaseMs, now }) {
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.scheduling_leases SET
         lease_expires_at = $3::timestamptz + ($4 * INTERVAL '1 millisecond'),
         renewed_at = $3,
         updated_at = $3
       WHERE lease_id = $1 AND owner_id = $2 AND state IN ('active', 'releasing')
         AND lease_expires_at > $3
       RETURNING *`,
      [leaseId, ownerId, now, leaseMs]
    );
    return leaseToJson(result.rows[0]);
  }

  async markLeasePreparing({ leaseId, stage = 'preparation', now }) {
    return this.withTransaction(async (client) => {
      const existing = await client.query(
        `SELECT * FROM ${SCHEMA}.scheduling_leases
         WHERE lease_id = $1 AND state = 'active' FOR UPDATE`,
        [leaseId]
      );
      if (!existing.rowCount) return null;
      const row = existing.rows[0];
      const currentResources = json(row.resources, {});
      if (currentResources.executionStartedAt) return null;
      if (currentResources.phase === 'preparation' && currentResources.preparationStage === stage) {
        return leaseToJson(row);
      }
      const nextResources = {
        ...currentResources,
        phase: 'preparation',
        preparationStage: stage,
        preparationStartedAt: currentResources.preparationStartedAt || new Date(row.acquired_at).toISOString()
      };
      const result = await client.query(
        `UPDATE ${SCHEMA}.scheduling_leases SET
           resources = $2::jsonb,
           updated_at = $3
         WHERE lease_id = $1 AND state = 'active'
           AND NOT (resources ? 'executionStartedAt')
         RETURNING *`,
        [leaseId, JSON.stringify(nextResources), now]
      );
      return leaseToJson(result.rows[0]);
    });
  }

  async markLeaseExecutionStarted({ leaseId, quantumMs, now }) {
    return this.withTransaction(async (client) => {
      const existing = await client.query(
        `SELECT * FROM ${SCHEMA}.scheduling_leases
         WHERE lease_id = $1 AND state = 'active' FOR UPDATE`,
        [leaseId]
      );
      if (!existing.rowCount) return null;
      const row = existing.rows[0];
      const currentResources = json(row.resources, {});
      if (currentResources.executionStartedAt) return null;
      const nowMs = new Date(now).getTime();
      const acquiredMs = new Date(row.acquired_at).getTime();
      const savedRemaining = Number(currentResources.remainingQuantumMs);
      const budgetMs = Number.isFinite(savedRemaining) && savedRemaining > 0
        ? Math.min(quantumMs, Math.max(0, savedRemaining))
        : quantumMs;
      const preparationDurationMs = Number.isFinite(acquiredMs) && Number.isFinite(nowMs)
        ? Math.max(0, nowMs - acquiredMs)
        : 0;
      const nextResources = {
        ...currentResources,
        phase: 'executing',
        executionStartedAt: new Date(nowMs).toISOString(),
        quantumBudgetMs: budgetMs,
        remainingQuantumMs: budgetMs,
        preparationDurationMs
      };
      const result = await client.query(
        `UPDATE ${SCHEMA}.scheduling_leases SET
           resources = $2::jsonb,
           quantum_started_at = $3,
           quantum_expires_at = $3::timestamptz + ($4 * INTERVAL '1 millisecond'),
           updated_at = $3
         WHERE lease_id = $1 AND state = 'active'
           AND NOT (resources ? 'executionStartedAt')
         RETURNING *`,
        [leaseId, JSON.stringify(nextResources), now, budgetMs]
      );
      return leaseToJson(result.rows[0]);
    });
  }

  async extendQuantum({ leaseId, quantumMs, now }) {
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.scheduling_leases SET
         quantum_started_at = $2,
         quantum_expires_at = $2::timestamptz + ($3 * INTERVAL '1 millisecond'),
         updated_at = $2
       WHERE lease_id = $1 AND state IN ('active', 'releasing')
       RETURNING *`,
      [leaseId, now, quantumMs]
    );
    return leaseToJson(result.rows[0]);
  }

  async markLeaseReleasing({
    leaseId, ownerId = null, reason, patch = {}, details = {}, now
  }) {
    return this.withTransaction(async (client) => {
      const params = [leaseId, now];
      let ownerClause = '';
      if (ownerId) {
        params.push(ownerId);
        ownerClause = ` AND owner_id = $${params.length}`;
      }
      params.push(reason);
      const reasonParam = `$${params.length}`;
      const leaseResult = await client.query(
        `UPDATE ${SCHEMA}.scheduling_leases SET
           state = 'releasing',
           pausing_started_at = COALESCE(pausing_started_at, $2),
           release_reason = COALESCE(release_reason, ${reasonParam}),
           updated_at = $2
         WHERE lease_id = $1 AND state = 'active'${ownerClause}
         RETURNING *`,
        params
      );
      if (!leaseResult.rowCount) return null;
      const lease = leaseToJson(leaseResult.rows[0]);
      const current = await this._getCopilotForUpdate(client, lease.copilotId);
      if (!current) return { lease, copilot: null };
      const updated = await this._updateCopilotRow(client, lease.copilotId, {
        ...patch,
        status: 'pausing',
        pauseReason: reason
      }, now);
      if (current.status !== 'pausing') {
        await this._transition(client, lease.copilotId, current.status, 'pausing', {
          reason, details: { leaseId, ...details }, now
        });
      }
      await this._event(client, lease.copilotId, 'copilot.pausing', {
        message: reason,
        details: { leaseId, ...details }, now
      });
      await this._outbox(client, {
        eventType: 'copilot.pausing',
        routingKey: 'copilot.schedule',
        aggregateId: lease.copilotId,
        copilotId: lease.copilotId,
        payload: { copilotId: lease.copilotId, leaseId, reason },
        now
      });
      return { lease: leaseToJson(leaseResult.rows[0]), copilot: copilotToJson(updated) };
    });
  }

  async finalizeLease({
    leaseId, state = 'released', copilotStatus, reason = null,
    completionType = null, completionReason = null, enqueue = false,
    patch = {}, details = {}, eventType = 'copilot.released',
    outboxType = 'copilot.schedule', now
  }) {
    return this.withTransaction(async (client) => {
      const leaseRow = await client.query(
        `SELECT * FROM ${SCHEMA}.scheduling_leases
         WHERE lease_id = $1 AND state IN ('active', 'releasing') FOR UPDATE`,
        [leaseId]
      );
      if (!leaseRow.rowCount) {
        const existing = await client.query(
          `SELECT * FROM ${SCHEMA}.scheduling_leases WHERE lease_id = $1`,
          [leaseId]
        );
        return existing.rowCount ? {
          lease: leaseToJson(existing.rows[0]),
          copilot: null,
          alreadyFinalized: true
        } : null;
      }
      const lease = leaseRow.rows[0];
      const leaseResources = json(lease.resources, {});
      const acquiredMs = new Date(lease.acquired_at).getTime();
      const executionStartedAt = leaseResources.executionStartedAt;
      const executionMs = executionStartedAt ? new Date(executionStartedAt).getTime() : NaN;
      const finalizedMs = new Date(now).getTime();
      const activeDeltaMs = Number.isFinite(acquiredMs) && Number.isFinite(executionMs) && Number.isFinite(finalizedMs)
        ? Math.max(0, finalizedMs - Math.max(acquiredMs, executionMs))
        : 0;
      const quantumExpiresMs = new Date(lease.quantum_expires_at).getTime();
      let remainingQuantumMs = 0;
      if (reason === 'round_robin_quantum_expired') {
        remainingQuantumMs = 0;
      } else if (Number.isFinite(executionMs) && Number.isFinite(quantumExpiresMs)) {
        remainingQuantumMs = Math.max(0, quantumExpiresMs - finalizedMs);
      } else if (Number.isFinite(Number(leaseResources.remainingQuantumMs))) {
        remainingQuantumMs = Math.max(0, Number(leaseResources.remainingQuantumMs));
      } else if (Number.isFinite(Number(leaseResources.quantumBudgetMs))) {
        remainingQuantumMs = Math.max(0, Number(leaseResources.quantumBudgetMs));
      } else if (reason === 'preparation_yield' && Number.isFinite(acquiredMs) && Number.isFinite(quantumExpiresMs)) {
        remainingQuantumMs = Math.max(0, quantumExpiresMs - acquiredMs);
      }
      const nextResources = {
        ...leaseResources,
        executionElapsedMs: activeDeltaMs,
        remainingQuantumMs
      };
      await client.query(
        `UPDATE ${SCHEMA}.scheduling_leases SET
           state = $2,
           released_at = $3,
           release_reason = $4,
           resources = $5::jsonb,
           updated_at = $3
         WHERE lease_id = $1`,
        [leaseId, state, now, reason, JSON.stringify(nextResources)]
      );
      const current = await this._getCopilotForUpdate(client, lease.copilot_id);
      const terminal = ['completed', 'failed', 'cancelled'].includes(copilotStatus);
      const copilotPatch = {
        ...patch,
        status: copilotStatus,
        pauseReason: terminal ? null : (reason || patch.pauseReason || current.pause_reason),
        cumulativeDiscoveryMs: Number(current.cumulative_discovery_ms || 0) + activeDeltaMs
      };
      if (completionType !== null) copilotPatch.completionType = completionType;
      if (completionReason !== null) copilotPatch.completionReason = completionReason;
      if (terminal) copilotPatch.finishedAt = now;
      if (terminal) copilotPatch.retryAfter = null;
      const updated = await this._updateCopilotRow(client, lease.copilot_id, copilotPatch, now);
      if (terminal || copilotStatus === 'paused' || copilotStatus === 'blocked') {
        await this._removeQueue(client, lease.copilot_id);
      }
      if (enqueue && !terminal) {
        await this._enqueue(client, lease.copilot_id, now);
      }
      if (current && current.status !== copilotStatus) {
        await this._transition(client, lease.copilot_id, current.status, copilotStatus, {
          reason, details: { leaseId, ...details }, now
        });
      }
      await this._event(client, lease.copilot_id, eventType, {
        message: completionReason || reason || `lease ${state}`,
        details: { leaseId, target: copilotStatus, ...details }, now
      });
      if (outboxType) {
        await this._outbox(client, {
          eventType: outboxType,
          routingKey: 'copilot.schedule',
          aggregateId: lease.copilot_id,
          copilotId: lease.copilot_id,
          payload: { copilotId: lease.copilot_id, status: copilotStatus, reason },
          now
        });
      }
      const finalLease = await client.query(
        `SELECT * FROM ${SCHEMA}.scheduling_leases WHERE lease_id = $1`,
        [leaseId]
      );
      return {
        lease: leaseToJson(finalLease.rows[0]),
        copilot: copilotToJson(updated),
        alreadyFinalized: false
      };
    });
  }

  async acquireLeadership({ name = 'copilot-scheduler', ownerId, token, leaseMs, now }) {
    return this.withTransaction(async (client) => {
      await client.query(`SELECT pg_advisory_xact_lock(hashtext('copilot_scheduler.leader'))`);
      const existing = await client.query(
        `SELECT * FROM ${SCHEMA}.scheduler_leader WHERE name = $1 FOR UPDATE`,
        [name]
      );
      if (!existing.rowCount) {
        const inserted = await client.query(
          `INSERT INTO ${SCHEMA}.scheduler_leader
             (name, owner_id, lease_token, expires_at, updated_at)
           VALUES ($1, $2, $3, $4::timestamptz + ($5 * INTERVAL '1 millisecond'), $4)
           RETURNING *`,
          [name, ownerId, token, now, leaseMs]
        );
        return { acquired: true, leader: mapLeader(inserted.rows[0]) };
      }
      const row = existing.rows[0];
      const expiresMs = new Date(row.expires_at).getTime();
      const nowMs = new Date(now).getTime();
      if (row.owner_id !== ownerId && expiresMs > nowMs) {
        return { acquired: false, leader: mapLeader(row) };
      }
      const updated = await client.query(
        `UPDATE ${SCHEMA}.scheduler_leader SET
           owner_id = $2, lease_token = $3,
           expires_at = $4::timestamptz + ($5 * INTERVAL '1 millisecond'),
           updated_at = $4
         WHERE name = $1 RETURNING *`,
        [name, ownerId, token, now, leaseMs]
      );
      return { acquired: true, leader: mapLeader(updated.rows[0]) };
    });
  }

  async renewHeartbeat({
    name = 'copilot-scheduler', ownerId, token, leaderLeaseMs, leaseMs, now
  }) {
    return this.withTransaction(async (client) => {
      await client.query(`SELECT pg_advisory_xact_lock(hashtext('copilot_scheduler.leader'))`);
      const leader = await client.query(
        `UPDATE ${SCHEMA}.scheduler_leader SET
           expires_at = $4::timestamptz + ($5 * INTERVAL '1 millisecond'),
           updated_at = $4
         WHERE name = $1 AND owner_id = $2 AND lease_token = $3
           AND expires_at > $4
         RETURNING *`,
        [name, ownerId, token, now, leaderLeaseMs]
      );
      if (!leader.rowCount) {
        return { leadershipRenewed: false, leader: null, renewedLeases: [] };
      }
      const leases = await client.query(
        `UPDATE ${SCHEMA}.scheduling_leases SET
           lease_expires_at = $2::timestamptz + ($3 * INTERVAL '1 millisecond'),
           renewed_at = $2,
           updated_at = $2
         WHERE owner_id = $1
           AND state IN ('active', 'releasing')
           AND lease_expires_at > $2
         RETURNING *`,
        [ownerId, now, leaseMs]
      );
      return {
        leadershipRenewed: true,
        leader: mapLeader(leader.rows[0]),
        renewedLeases: leases.rows.map(leaseToJson)
      };
    });
  }

  async getLeadership(name = 'copilot-scheduler') {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.scheduler_leader WHERE name = $1`,
      [name]
    );
    return mapLeader(result.rows[0] || null);
  }

  async releaseLeadership(name, ownerId) {
    await this.pool.query(
      `UPDATE ${SCHEMA}.scheduler_leader SET expires_at = NOW(), updated_at = NOW()
       WHERE name = $1 AND owner_id = $2`,
      [name, ownerId]
    );
  }

  async acquireOperationLease({ leaseKey, ownerId, token, leaseMs, now }) {
    return this.withTransaction(async (client) => {
      await client.query(`SELECT pg_advisory_xact_lock(hashtext('copilot_scheduler.op:' || $1))`, [leaseKey]);
      const existing = await client.query(
        `SELECT * FROM ${SCHEMA}.operation_leases WHERE lease_key = $1 FOR UPDATE`,
        [leaseKey]
      );
      if (existing.rowCount) {
        const row = existing.rows[0];
        const expiresMs = new Date(row.expires_at).getTime();
        if (row.owner_id !== ownerId && expiresMs > new Date(now).getTime()) return false;
        await client.query(
          `UPDATE ${SCHEMA}.operation_leases SET
             owner_id = $2, lease_token = $3,
             expires_at = $4::timestamptz + ($5 * INTERVAL '1 millisecond'),
             updated_at = $4
           WHERE lease_key = $1`,
          [leaseKey, ownerId, token, now, leaseMs]
        );
        return true;
      }
      await client.query(
        `INSERT INTO ${SCHEMA}.operation_leases
           (lease_key, owner_id, lease_token, expires_at, updated_at)
         VALUES ($1, $2, $3, $4::timestamptz + ($5 * INTERVAL '1 millisecond'), $4)`,
        [leaseKey, ownerId, token, now, leaseMs]
      );
      return true;
    });
  }

  async releaseOperationLease(leaseKey, ownerId) {
    await this.pool.query(
      `DELETE FROM ${SCHEMA}.operation_leases WHERE lease_key = $1 AND owner_id = $2`,
      [leaseKey, ownerId]
    );
  }

  async recoverExpiredLeases(now) {
    return this.withTransaction(async (client) => {
      await client.query(`SELECT pg_advisory_xact_lock(hashtext('copilot_scheduler.leases'))`);
      const expired = await client.query(
        `SELECT * FROM ${SCHEMA}.scheduling_leases
         WHERE state = 'active' AND lease_expires_at <= $1
         ORDER BY lease_expires_at FOR UPDATE`,
        [now]
      );
      const recovered = [];
      for (const row of expired.rows) {
        const lease = leaseToJson(row);
        const leaseResult = await client.query(
          `UPDATE ${SCHEMA}.scheduling_leases SET
             state = 'releasing',
             pausing_started_at = COALESCE(pausing_started_at, $2),
             release_reason = COALESCE(release_reason, 'lease_expired'),
             updated_at = $2
           WHERE lease_id = $1
           RETURNING *`,
          [lease.leaseId, now]
        );
        const quarantinedLease = leaseToJson(leaseResult.rows[0]);
        const copilot = await this._getCopilotForUpdate(client, lease.copilotId);
        if (!copilot) {
          recovered.push({
            lease: quarantinedLease, copilot: null, target: 'pausing', enqueue: false, quarantined: true
          });
          continue;
        }
        const terminal = ['completed', 'failed', 'cancelled'].includes(copilot.status);
        if (terminal) {
          recovered.push({
            lease: quarantinedLease,
            copilot: copilotToJson(copilot),
            target: copilot.status,
            enqueue: false,
            quarantined: true
          });
          continue;
        }
        let reason = 'lease_expired';
        if (copilot.cancel_requested) reason = 'cancel_requested_lease_expired';
        else if (copilot.user_paused) reason = 'user_paused_lease_expired';
        const updated = await this._updateCopilotRow(client, lease.copilotId, {
          status: 'pausing',
          pauseReason: reason,
          finishedAt: copilot.finished_at
        }, now);
        await this._removeQueue(client, lease.copilotId);
        await this._transition(client, lease.copilotId, copilot.status, 'pausing', {
          reason, details: { leaseId: lease.leaseId, recovered: true, quarantined: true }, now
        });
        await this._event(client, lease.copilotId, 'copilot.lease_expired_recovered', {
          message: 'Expired scheduling lease quarantined in releasing state pending Maps Worker reconciliation',
          details: { leaseId: lease.leaseId, target: 'pausing', enqueue: false, quarantined: true }, now
        });
        await this._anomaly(client, lease.copilotId, {
          code: 'LEASE_EXPIRED',
          message: 'Scheduling lease expired and was quarantined pending worker ownership reconciliation',
          details: { leaseId: lease.leaseId, target: 'pausing', quarantined: true },
          now
        });
        await this._outbox(client, {
          eventType: 'copilot.recovered',
          routingKey: 'reconcile.run',
          aggregateId: lease.copilotId,
          copilotId: lease.copilotId,
          payload: { copilotId: lease.copilotId, reason, quarantined: true },
          now
        });
        recovered.push({
          lease: quarantinedLease,
          copilot: copilotToJson(updated),
          target: 'pausing',
          enqueue: false,
          quarantined: true
        });
      }
      return recovered;
    });
  }

  // ---------------------------------------------------------------------------
  // Pipeline stages, external jobs, checkpoints
  // ---------------------------------------------------------------------------

  async getStage(copilotId, stage) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.copilot_pipeline_stages
       WHERE copilot_id = $1 AND stage = $2`,
      [copilotId, stage]
    );
    return stageToJson(result.rows[0]);
  }

  async getStages(copilotId) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.copilot_pipeline_stages
       WHERE copilot_id = $1
       ORDER BY CASE stage
         WHEN 'geographic' THEN 1 WHEN 'search_plan' THEN 2 WHEN 'coverage' THEN 3
         WHEN 'deduplication' THEN 4 WHEN 'extraction' THEN 5 ELSE 6 END`,
      [copilotId]
    );
    return result.rows.map(stageToJson);
  }

  async updateStage(copilotId, stage, patch, { now } = { now: new Date() }) {
    return this.withTransaction(async (client) => {
      const existing = await client.query(
        `SELECT * FROM ${SCHEMA}.copilot_pipeline_stages
         WHERE copilot_id = $1 AND stage = $2 FOR UPDATE`,
        [copilotId, stage]
      );
      if (!existing.rowCount) return null;
      const current = stageToJson(existing.rows[0]);
      const next = {
        status: patch.status === undefined ? current.status : patch.status,
        externalId: patch.externalId === undefined ? current.externalId : patch.externalId,
        checkpoint: patch.checkpoint === undefined ? current.checkpoint : patch.checkpoint,
        metrics: patch.metrics === undefined ? current.metrics : patch.metrics,
        attemptCount: patch.attemptCount === undefined
          ? current.attemptCount + (patch.incrementAttempt ? 1 : 0)
          : patch.attemptCount,
        lastError: patch.lastError === undefined ? current.lastError : patch.lastError,
        startedAt: patch.started
          ? (current.startedAt || now)
          : (patch.startedAt === undefined ? current.startedAt : patch.startedAt),
        completedAt: patch.completed
          ? now
          : (patch.completedAt === undefined ? current.completedAt : patch.completedAt)
      };
      if (patch.clearCompleted) next.completedAt = null;
      const result = await client.query(
        `UPDATE ${SCHEMA}.copilot_pipeline_stages SET
           status = $3, external_id = $4, checkpoint = $5::jsonb, metrics = $6::jsonb,
           attempt_count = $7, last_error = $8, started_at = $9, completed_at = $10,
           updated_at = $11
         WHERE copilot_id = $1 AND stage = $2 RETURNING *`,
        [
          copilotId, stage, next.status, next.externalId,
          JSON.stringify(next.checkpoint || {}), JSON.stringify(next.metrics || {}),
          next.attemptCount, next.lastError === null ? null : JSON.stringify(next.lastError),
          next.startedAt, next.completedAt, now
        ]
      );
      return stageToJson(result.rows[0]);
    });
  }

  async getExternalJobByRequestKey(copilotId, requestKey) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.external_jobs
       WHERE copilot_id = $1 AND request_key = $2`,
      [copilotId, requestKey]
    );
    return externalJobToJson(result.rows[0]);
  }

  async insertExternalJob({
    copilotId, stage, kind, externalId = null, requestKey, status = 'requested',
    requestPayload = {}, result = {}, lastError = null, correlationId = null, now
  }) {
    const inserted = await this.pool.query(
      `INSERT INTO ${SCHEMA}.external_jobs
         (copilot_id, stage, kind, external_id, request_key, status,
          request_payload, result, last_error, correlation_id,
          last_polled_at, created_at, updated_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8::jsonb, $9::jsonb, $10,
               $11, $11, $11)
       ON CONFLICT (copilot_id, request_key) DO NOTHING
       RETURNING *`,
      [
        copilotId, stage, kind, externalId, requestKey, status,
        JSON.stringify(requestPayload || {}), JSON.stringify(result || {}),
        lastError === null ? null : JSON.stringify(lastError), correlationId, now
      ]
    );
    if (inserted.rowCount) return { job: externalJobToJson(inserted.rows[0]), created: true };
    const existing = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.external_jobs WHERE copilot_id = $1 AND request_key = $2`,
      [copilotId, requestKey]
    );
    return { job: externalJobToJson(existing.rows[0] || null), created: false };
  }

  async updateExternalJob(externalJobId, patch, { now } = { now: new Date() }) {
    return this.withTransaction(async (client) => {
      const existing = await client.query(
        `SELECT * FROM ${SCHEMA}.external_jobs WHERE external_job_id = $1 FOR UPDATE`,
        [externalJobId]
      );
      if (!existing.rowCount) return null;
      const current = externalJobToJson(existing.rows[0]);
      const next = {
        externalId: patch.externalId === undefined ? current.externalId : patch.externalId,
        status: patch.status === undefined ? current.status : patch.status,
        requestPayload: patch.requestPayload === undefined ? current.requestPayload : patch.requestPayload,
        result: patch.result === undefined ? current.result : patch.result,
        attemptCount: patch.attemptCount === undefined
          ? current.attemptCount + (patch.incrementAttempt ? 1 : 0)
          : patch.attemptCount,
        lastError: patch.lastError === undefined ? current.lastError : patch.lastError,
        correlationId: patch.correlationId === undefined ? current.correlationId : patch.correlationId,
        lastPolledAt: patch.polled === false ? current.lastPolledAt : now,
        finishedAt: ['completed', 'failed', 'cancelled', 'blocked'].includes(
          patch.status === undefined ? current.status : patch.status
        )
          ? (current.finishedAt || now)
          : null
      };
      const result = await client.query(
        `UPDATE ${SCHEMA}.external_jobs SET
           external_id = $2, status = $3, request_payload = $4::jsonb,
           result = $5::jsonb, attempt_count = $6, last_error = $7,
           correlation_id = $8, last_polled_at = $9, finished_at = $10, updated_at = $11
         WHERE external_job_id = $1 RETURNING *`,
        [
          externalJobId, next.externalId, next.status,
          JSON.stringify(next.requestPayload || {}), JSON.stringify(next.result || {}),
          next.attemptCount,
          next.lastError === null ? null : JSON.stringify(next.lastError),
          next.correlationId, next.lastPolledAt, next.finishedAt, now
        ]
      );
      return externalJobToJson(result.rows[0]);
    });
  }

  async getActiveExternalJob(copilotId, stage, { kinds = null } = {}) {
    const params = [copilotId, stage];
    let kindClause = '';
    if (Array.isArray(kinds) && kinds.length) {
      params.push(kinds);
      kindClause = ` AND kind = ANY($${params.length}::text[])`;
    }
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.external_jobs
       WHERE copilot_id = $1 AND stage = $2
         AND status IN ('requested', 'running', 'paused', 'ambiguous')${kindClause}
       ORDER BY created_at DESC, external_job_id DESC LIMIT 1`,
      params
    );
    return externalJobToJson(result.rows[0]);
  }

  async getExternalJob(externalJobId) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.external_jobs WHERE external_job_id = $1`,
      [externalJobId]
    );
    return externalJobToJson(result.rows[0]);
  }

  async listExternalJobs(copilotId, { stage = null, limit = 100, offset = 0 } = {}) {
    const params = [copilotId];
    let stageClause = '';
    if (stage) {
      params.push(stage);
      stageClause = ` AND stage = $${params.length}`;
    }
    const count = await this.pool.query(
      `SELECT COUNT(*)::int AS total FROM ${SCHEMA}.external_jobs
       WHERE copilot_id = $1${stageClause}`,
      params
    );
    params.push(limit, offset);
    const rows = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.external_jobs
       WHERE copilot_id = $1${stageClause}
       ORDER BY external_job_id DESC
       LIMIT $${params.length - 1} OFFSET $${params.length}`,
      params
    );
    return { total: count.rows[0].total, items: rows.rows.map(externalJobToJson) };
  }

  async hasActiveExternalJob(copilotId, stage) {
    const result = await this.pool.query(
      `SELECT 1 FROM ${SCHEMA}.external_jobs WHERE copilot_id = $1 AND stage = $2
         AND status IN ('requested', 'ambiguous', 'running', 'paused', 'queued', 'pending') LIMIT 1`,
      [copilotId, stage]);
    return result.rowCount > 0;
  }

  async countNonTerminalExternalJobs(copilotId) {
    const result = await this.pool.query(
      `SELECT COUNT(*)::int AS total FROM ${SCHEMA}.external_jobs
       WHERE copilot_id = $1 AND status IN ('requested', 'running', 'paused', 'ambiguous')`,
      [copilotId]
    );
    return result.rows[0].total;
  }

  async markStageExternalJobsTerminal(copilotId, stage, status = 'cancelled', { now } = { now: new Date() }) {
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.external_jobs SET
         status = $3,
         finished_at = COALESCE(finished_at, $4),
         updated_at = $4
       WHERE copilot_id = $1 AND stage = $2
         AND status IN ('requested', 'running', 'paused', 'ambiguous')
       RETURNING *`,
      [copilotId, stage, status, now]
    );
    return result.rows.map(externalJobToJson);
  }

  async getCheckpoint(copilotId, checkpointKey) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.checkpoints
       WHERE copilot_id = $1 AND checkpoint_key = $2`,
      [copilotId, checkpointKey]
    );
    return checkpointToJson(result.rows[0]);
  }

  async getDependencyBackoff(service) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.dependency_backoff WHERE service = $1`, [service]);
    return result.rows[0] || null;
  }

  async deferDependency(service, nextProbeAt, error, now) {
    const result = await this.pool.query(
      `INSERT INTO ${SCHEMA}.dependency_backoff
         (service, next_probe_at, last_error, updated_at)
       VALUES ($1, $2, $3::jsonb, $4)
       ON CONFLICT (service) DO UPDATE SET
         next_probe_at = GREATEST(${SCHEMA}.dependency_backoff.next_probe_at, EXCLUDED.next_probe_at),
         probe_until = NULL, last_error = EXCLUDED.last_error, updated_at = EXCLUDED.updated_at
       RETURNING *`, [service, nextProbeAt, JSON.stringify(error || {}), now]);
    return result.rows[0];
  }

  async claimDependencyProbe(service, now, probeMs) {
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.dependency_backoff SET
         probe_until = $2::timestamptz + ($3 * INTERVAL '1 millisecond'), updated_at = $2
       WHERE service = $1 AND next_probe_at <= $2
         AND (probe_until IS NULL OR probe_until <= $2)
       RETURNING *`, [service, now, probeMs]);
    return result.rows[0] || null;
  }

  async clearDependencyBackoff(service) {
    await this.pool.query(`DELETE FROM ${SCHEMA}.dependency_backoff WHERE service = $1`, [service]);
  }

  async getCheckpoints(copilotId) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.checkpoints WHERE copilot_id = $1
       ORDER BY checkpoint_key`,
      [copilotId]
    );
    return result.rows.map(checkpointToJson);
  }

  async setCheckpoint(copilotId, checkpointKey, cursor, options) {
    const now = checkpointNow(options);
    const result = await this.pool.query(
      `INSERT INTO ${SCHEMA}.checkpoints
         (copilot_id, checkpoint_key, cursor, updated_at)
       VALUES ($1, $2, $3::jsonb, $4)
       ON CONFLICT (copilot_id, checkpoint_key) DO UPDATE SET
         cursor = EXCLUDED.cursor, updated_at = EXCLUDED.updated_at
       RETURNING *`,
      [copilotId, checkpointKey, JSON.stringify(cursor || {}), now]
    );
    return checkpointToJson(result.rows[0]);
  }

  // ---------------------------------------------------------------------------
  // Retry state, blocking conditions
  // ---------------------------------------------------------------------------

  async getRetryState(operationKey) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.retry_state WHERE operation_key = $1`,
      [operationKey]
    );
    return retryToJson(result.rows[0]);
  }

  async scheduleRetry({
    operationKey, copilotId = null, stage = null, maxAttempts,
    baseMs, maxDelayMs, error = null, now
  }) {
    return this.withTransaction(async (client) => {
      const existing = await client.query(
        `SELECT * FROM ${SCHEMA}.retry_state WHERE operation_key = $1 FOR UPDATE`,
        [operationKey]
      );
      const attemptCount = existing.rowCount ? Number(existing.rows[0].attempt_count) + 1 : 1;
      const exhausted = attemptCount >= maxAttempts;
      const baseDelayMs = Math.min(maxDelayMs, baseMs * (2 ** (attemptCount - 1)));
      const jitterMs = Math.floor(Math.random() * Math.max(1, Math.min(baseMs, Math.floor(baseDelayMs * 0.15))));
      const delayMs = Math.min(maxDelayMs, baseDelayMs + (maxDelayMs > baseDelayMs ? jitterMs : 0));
      const nextAttemptAt = new Date(new Date(now).getTime() + delayMs);
      let row;
      if (existing.rowCount) {
        const updated = await client.query(
          `UPDATE ${SCHEMA}.retry_state SET
             attempt_count = $2, max_attempts = $3, next_attempt_at = $4,
             status = $5, last_error = $6::jsonb, updated_at = $7
           WHERE operation_key = $1 RETURNING *`,
          [
            operationKey, attemptCount, maxAttempts, nextAttemptAt,
            exhausted ? 'exhausted' : 'retrying',
            error === null ? null : JSON.stringify(error), now
          ]
        );
        row = updated.rows[0];
      } else {
        const inserted = await client.query(
          `INSERT INTO ${SCHEMA}.retry_state
             (operation_key, copilot_id, stage, attempt_count, max_attempts,
              next_attempt_at, status, last_error, created_at, updated_at)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, $9, $9)
           RETURNING *`,
          [
            operationKey, copilotId, stage, attemptCount, maxAttempts, nextAttemptAt,
            exhausted ? 'exhausted' : 'retrying',
            error === null ? null : JSON.stringify(error), now
          ]
        );
        row = inserted.rows[0];
      }
      return retryToJson(row);
    });
  }

  async clearRetry(operationKey, { now } = { now: new Date() }) {
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.retry_state SET
         status = 'resolved', next_attempt_at = NULL, updated_at = $2
       WHERE operation_key = $1 RETURNING *`,
      [operationKey, now]
    );
    return retryToJson(result.rows[0]);
  }

  async listDueRetries(now) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.retry_state
       WHERE status = 'retrying' AND next_attempt_at <= $1
       ORDER BY next_attempt_at`,
      [now]
    );
    return result.rows.map(retryToJson);
  }

  async listActiveRetries(copilotId) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.retry_state
       WHERE copilot_id = $1 AND status IN ('pending', 'retrying', 'exhausted')
       ORDER BY operation_key`,
      [copilotId]
    );
    return result.rows.map(retryToJson);
  }

  async setBlockingCondition(copilotId, { code, message, details = {} }, { now } = { now: new Date() }) {
    return this.withTransaction(async (client) => {
      await client.query(
        `UPDATE ${SCHEMA}.blocking_conditions SET active = FALSE, resolved_at = $2
         WHERE copilot_id = $1 AND active = TRUE`,
        [copilotId, now]
      );
      const result = await client.query(
        `INSERT INTO ${SCHEMA}.blocking_conditions
           (copilot_id, code, message, details, active, created_at)
         VALUES ($1, $2, $3, $4::jsonb, TRUE, $5) RETURNING *`,
        [copilotId, code, message, JSON.stringify(details || {}), now]
      );
      return blockingToJson(result.rows[0]);
    });
  }

  async clearBlockingConditions(copilotId, { now } = { now: new Date() }) {
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.blocking_conditions SET active = FALSE, resolved_at = $2
       WHERE copilot_id = $1 AND active = TRUE RETURNING *`,
      [copilotId, now]
    );
    return result.rows.map(blockingToJson);
  }

  async listActiveBlockingConditions(copilotId) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.blocking_conditions
       WHERE copilot_id = $1 AND active = TRUE ORDER BY condition_id`,
      [copilotId]
    );
    return result.rows.map(blockingToJson);
  }

  // ---------------------------------------------------------------------------
  // Business and lead membership
  // ---------------------------------------------------------------------------

  async _reconcileBusinessLead(client, copilotId, businessId, now) {
    // Serialize the bootstrap, late membership creation, and broker consumers
    // for this one membership. Every pass reads current M06/M07 rows instead of
    // applying an event payload that may have arrived out of order.
    await client.query('SELECT pg_advisory_xact_lock(hashtext($1), hashtext($2))',
      [copilotId, businessId]);
    const current = await client.query(
      `SELECT bm.status AS member_status, bm.membership_origin,
              b.status AS business_status,
              b.canonical_name, b.website_url_primary, b.country_code, b.city, b.merged_into
       FROM ${SCHEMA}.copilot_business_members bm
       JOIN deduplication.businesses b ON b.business_id = bm.business_id
       WHERE bm.copilot_id = $1 AND bm.business_id = $2`, [copilotId, businessId]);
    if (!current.rowCount) return 0;
    const business = current.rows[0];
    if (business.business_status === 'active') {
      const links = await client.query(
        `DELETE FROM ${SCHEMA}.membership_merge_links
         WHERE copilot_id=$1 AND source_business_id=$2
         RETURNING target_business_id`, [copilotId, businessId]);
      for (const link of links.rows) {
        const deactivated = await client.query(
          `UPDATE ${SCHEMA}.copilot_business_members bm SET status='inactive', last_seen_at=$3
           WHERE bm.copilot_id=$1 AND bm.business_id=$2
             AND bm.membership_origin='merge'
             AND NOT EXISTS (SELECT 1 FROM ${SCHEMA}.membership_merge_links l
               WHERE l.copilot_id=$1 AND l.target_business_id=$2)
           RETURNING business_id`, [copilotId, link.target_business_id, now]);
        if (deactivated.rowCount) {
          await this._reconcileBusinessLead(client, copilotId, link.target_business_id, now);
        }
      }
    }
    const linked = business.membership_origin === 'merge' &&
      (await client.query(`SELECT 1 FROM ${SCHEMA}.membership_merge_links
        WHERE copilot_id=$1 AND target_business_id=$2 LIMIT 1`,
      [copilotId, businessId])).rowCount > 0;
    const memberShouldBeActive = business.business_status === 'active' &&
      (business.membership_origin === 'direct' || linked);
    if (business.business_status === 'active') {
      await client.query(
        `UPDATE ${SCHEMA}.copilot_business_members
         SET status=$8, canonical_name=$3, website_url=$4,
             country_code=$5, city=$6, last_seen_at=$7
         WHERE copilot_id=$1 AND business_id=$2
           AND ROW(status, canonical_name, website_url, country_code, city)
             IS DISTINCT FROM ROW($8, $3, $4, $5, $6)`,
        [copilotId, businessId, business.canonical_name, business.website_url_primary,
          business.country_code, business.city, now,
          memberShouldBeActive ? 'active' : 'inactive']);
      business.member_status = memberShouldBeActive ? 'active' : 'inactive';
    }
    if (business.business_status === 'merged' && business.merged_into) {
      await client.query(
        `INSERT INTO ${SCHEMA}.copilot_business_members
           (copilot_id, business_id, status, source_plan_id, source_coverage_id,
            canonical_name, country_code, city, website_url, first_seen_at, last_seen_at,
            membership_origin)
         SELECT bm.copilot_id, b.business_id, 'active', bm.source_plan_id,
                bm.source_coverage_id, b.canonical_name, b.country_code, b.city,
                b.website_url_primary, $3, $3, 'merge'
         FROM ${SCHEMA}.copilot_business_members bm
         JOIN deduplication.businesses b ON b.business_id = $2 AND b.status = 'active'
         WHERE bm.copilot_id = $1 AND bm.business_id = $4
         ON CONFLICT (copilot_id, business_id) DO NOTHING`,
        [copilotId, business.merged_into, now, businessId]);
      await client.query(
        `INSERT INTO ${SCHEMA}.membership_merge_links
           (copilot_id, source_business_id, target_business_id)
         VALUES ($1,$2,$3) ON CONFLICT (copilot_id,source_business_id)
         DO UPDATE SET target_business_id=EXCLUDED.target_business_id`,
        [copilotId, businessId, business.merged_into]);
    }
    if (business.business_status !== 'active' && business.member_status === 'active') {
      await client.query(
        `UPDATE ${SCHEMA}.copilot_business_members SET status = 'inactive', last_seen_at = $3
         WHERE copilot_id = $1 AND business_id = $2`, [copilotId, businessId, now]);
    }
    const eligible = business.business_status === 'active' && business.member_status === 'active';
    const preferred = eligible ? await client.query(
      `SELECT be.email_id, e.normalized_email AS email, e.validation_status,
              be.status AS association_status, be.quality_score,
              b.canonical_name AS company_name, w.normalized_url AS website_url,
              be.best_source_url AS source_url
       FROM deduplication.businesses b
       JOIN LATERAL (
         SELECT be2.* FROM email_extractor.business_emails be2
         JOIN email_extractor.emails e2 ON e2.email_id = be2.email_id
         WHERE be2.business_id = b.business_id
           AND be2.status IN ('confirmed', 'likely')
           AND e2.role NOT IN ('no_reply', 'technical')
           AND e2.validation_status = 'domain_valid'
         ORDER BY be2.quality_score DESC, e2.quality_score DESC, e2.normalized_email ASC
         LIMIT 1
       ) be ON TRUE
       JOIN email_extractor.emails e ON e.email_id = be.email_id
       LEFT JOIN deduplication.websites w ON w.website_id = be.website_id
       WHERE b.business_id = $1 AND b.status = 'active'`, [businessId]) : { rows: [] };
    const lead = preferred.rows[0] || null;
    const removed = await client.query(
      `DELETE FROM ${SCHEMA}.copilot_lead_members
       WHERE copilot_id = $1 AND business_id = $2
         AND ($3::uuid IS NULL OR email_id <> $3::uuid)
       RETURNING email_id`, [copilotId, businessId, lead?.email_id || null]);
    for (const row of removed.rows) {
      await this._outbox(client, { eventType: 'm08.membership.changed', routingKey: 'membership.changed',
        aggregateId: businessId, copilotId, now,
        payload: { copilotId, businessId, emailId: row.email_id, action: 'removed' } });
    }
    let changed = removed.rowCount;
    if (lead) {
      const upsert = await client.query(
        `INSERT INTO ${SCHEMA}.copilot_lead_members
           (copilot_id, business_id, email_id, email, company_name, website_url,
            source_url, validation_status, association_status, quality_score,
            is_preferred, first_seen_at, last_seen_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, TRUE, $11, $11)
         ON CONFLICT (copilot_id, business_id, email_id) DO UPDATE SET
           email = EXCLUDED.email, company_name = EXCLUDED.company_name,
           website_url = EXCLUDED.website_url, source_url = EXCLUDED.source_url,
           validation_status = EXCLUDED.validation_status,
           association_status = EXCLUDED.association_status,
           quality_score = EXCLUDED.quality_score, is_preferred = TRUE,
           last_seen_at = EXCLUDED.last_seen_at
         WHERE ROW(${SCHEMA}.copilot_lead_members.email,
                   ${SCHEMA}.copilot_lead_members.company_name,
                   ${SCHEMA}.copilot_lead_members.website_url,
                   ${SCHEMA}.copilot_lead_members.source_url,
                   ${SCHEMA}.copilot_lead_members.validation_status,
                   ${SCHEMA}.copilot_lead_members.association_status,
                   ${SCHEMA}.copilot_lead_members.quality_score,
                   ${SCHEMA}.copilot_lead_members.is_preferred)
           IS DISTINCT FROM
             ROW(EXCLUDED.email, EXCLUDED.company_name, EXCLUDED.website_url,
                 EXCLUDED.source_url, EXCLUDED.validation_status,
                 EXCLUDED.association_status, EXCLUDED.quality_score, TRUE)
         RETURNING email_id`,
        [copilotId, businessId, lead.email_id, lead.email, lead.company_name,
          lead.website_url, lead.source_url, lead.validation_status,
          lead.association_status, lead.quality_score, now]);
      if (upsert.rowCount) {
        changed += 1;
        await this._outbox(client, { eventType: 'm08.membership.changed', routingKey: 'membership.changed',
          aggregateId: businessId, copilotId, now,
          payload: { copilotId, businessId, emailId: lead.email_id, action: 'upserted' } });
      }
    }
    return changed;
  }

  async processMembershipEvent(event, source, { now = new Date() } = {}) {
    if (!event || event.schemaVersion !== 1 || !event.eventId || !event.businessId) {
      throw new TypeError('Invalid M06/M07 membership event');
    }
    return this.withTransaction(async (client) => {
      const accepted = await client.query(
        `INSERT INTO ${SCHEMA}.processed_messages
           (message_id, routing_key, handler, processed_at)
         VALUES ($1, $2, 'membership', $3)
         ON CONFLICT (message_id) DO NOTHING RETURNING message_id`,
        [event.eventId, source, now]);
      if (!accepted.rowCount) return { duplicate: true, changed: 0 };
      const members = await client.query(
        `SELECT bm.copilot_id FROM ${SCHEMA}.copilot_business_members bm
         JOIN ${SCHEMA}.copilots c ON c.copilot_id = bm.copilot_id
         WHERE bm.business_id = $1 AND c.status NOT IN ('completed', 'failed', 'cancelled')
         ORDER BY bm.copilot_id`, [event.businessId]);
      let changed = 0;
      for (const row of members.rows) {
        changed += await this._reconcileBusinessLead(client, row.copilot_id, event.businessId, now);
        if (source === 'm06.business.changed' && event.mergedInto) {
          changed += await this._reconcileBusinessLead(client, row.copilot_id, event.mergedInto, now);
        }
      }
      return { duplicate: false, changed };
    });
  }

  async reconcileBusinessLeads(copilotId, businessIds, { now = new Date() } = {}) {
    if (!businessIds?.length) return 0;
    return this.withTransaction(async client => {
      let changed = 0;
      for (const businessId of [...new Set(businessIds)].sort()) {
        changed += await this._reconcileBusinessLead(client, copilotId, businessId, now);
      }
      return changed;
    });
  }

  async reconcileAllBusinessLeads(copilotId, { now = new Date(), batchSize = 100 } = {}) {
    let cursor = null;
    let changed = 0;
    for (;;) {
      const rows = await this.pool.query(
        `SELECT business_id FROM ${SCHEMA}.copilot_business_members
         WHERE copilot_id=$1 AND ($2::uuid IS NULL OR business_id > $2::uuid)
         ORDER BY business_id LIMIT $3`, [copilotId, cursor, batchSize]);
      if (!rows.rowCount) return changed;
      changed += await this.reconcileBusinessLeads(copilotId,
        rows.rows.map(row => row.business_id), { now });
      cursor = rows.rows.at(-1).business_id;
    }
  }

  async reconcileMembershipBatch({ limit = 50, now = new Date() } = {}) {
    return this.withTransaction(async (client) => {
      const state = await client.query(
        `SELECT * FROM ${SCHEMA}.membership_sync_state WHERE name = 'initial' FOR UPDATE`);
      const audit = state.rows[0]?.completed_at;
      const syncName = audit ? 'audit' : 'initial';
      const selected = audit ? await client.query(
        `SELECT * FROM ${SCHEMA}.membership_sync_state WHERE name = 'audit' FOR UPDATE`) : state;
      if (audit && selected.rows[0]?.completed_at &&
          now.getTime() - selected.rows[0].completed_at.getTime() < 60 * 60 * 1000) {
        return { completed: true, processed: 0 };
      }
      const cursor = selected.rows[0];
      const rows = await client.query(
        `SELECT bm.copilot_id, bm.business_id
         FROM ${SCHEMA}.copilot_business_members bm
         JOIN ${SCHEMA}.copilots c ON c.copilot_id = bm.copilot_id
         WHERE c.status NOT IN ('completed', 'failed', 'cancelled')
           AND ($1::text IS NULL OR (bm.copilot_id, bm.business_id) > ($1, $2::uuid))
         ORDER BY bm.copilot_id, bm.business_id LIMIT $3`,
        [cursor?.cursor_copilot_id || null, cursor?.cursor_business_id || null, limit]);
      let changed = 0;
      for (const row of rows.rows) {
        changed += await this._reconcileBusinessLead(client, row.copilot_id, row.business_id, now);
      }
      const last = rows.rows.at(-1);
      await client.query(
        `UPDATE ${SCHEMA}.membership_sync_state SET cursor_copilot_id = $1,
           cursor_business_id = $2, completed_at = CASE WHEN $3 THEN $4::timestamptz ELSE NULL END,
           updated_at = $4 WHERE name = $5`,
        [rows.rowCount < limit && syncName === 'audit' ? null
          : last?.copilot_id || cursor?.cursor_copilot_id || null,
          rows.rowCount < limit && syncName === 'audit' ? null
            : last?.business_id || cursor?.cursor_business_id || null,
          rows.rowCount < limit, now, syncName]);
      return { completed: rows.rowCount < limit, processed: rows.rowCount, changed };
    });
  }

  async upsertBusinessMembers(copilotId, items, { now } = { now: new Date() }) {
    if (!Array.isArray(items) || items.length === 0) return 0;
    return this.withTransaction(async (client) => {
      let count = 0;
      for (const item of [...items].sort((a, b) =>
        String(a?.businessId || '').localeCompare(String(b?.businessId || '')))) {
        if (!item || !item.businessId) continue;
        await client.query('SELECT pg_advisory_xact_lock(hashtext($1), hashtext($2))',
          [copilotId, item.businessId]);
        const result = await client.query(
          `INSERT INTO ${SCHEMA}.copilot_business_members
             (copilot_id, business_id, status, membership_origin, source_plan_id, source_coverage_id,
              canonical_name, country_code, city, website_url,
              first_seen_at, last_seen_at)
           VALUES ($1, $2, 'active', 'direct', $3, $4, $5, $6, $7, $8, $9, $9)
           ON CONFLICT (copilot_id, business_id) DO UPDATE SET
             status = 'active',
             membership_origin = 'direct',
             source_plan_id = COALESCE(EXCLUDED.source_plan_id, ${SCHEMA}.copilot_business_members.source_plan_id),
             source_coverage_id = COALESCE(EXCLUDED.source_coverage_id, ${SCHEMA}.copilot_business_members.source_coverage_id),
             canonical_name = COALESCE(EXCLUDED.canonical_name, ${SCHEMA}.copilot_business_members.canonical_name),
             country_code = COALESCE(EXCLUDED.country_code, ${SCHEMA}.copilot_business_members.country_code),
             city = COALESCE(EXCLUDED.city, ${SCHEMA}.copilot_business_members.city),
             website_url = COALESCE(EXCLUDED.website_url, ${SCHEMA}.copilot_business_members.website_url),
             last_seen_at = EXCLUDED.last_seen_at
           WHERE ${SCHEMA}.copilot_business_members.status IS DISTINCT FROM 'active'
              OR ${SCHEMA}.copilot_business_members.membership_origin IS DISTINCT FROM 'direct'
              OR ${SCHEMA}.copilot_business_members.source_plan_id IS DISTINCT FROM
                 COALESCE(EXCLUDED.source_plan_id, ${SCHEMA}.copilot_business_members.source_plan_id)
              OR ${SCHEMA}.copilot_business_members.source_coverage_id IS DISTINCT FROM
                 COALESCE(EXCLUDED.source_coverage_id, ${SCHEMA}.copilot_business_members.source_coverage_id)
              OR ${SCHEMA}.copilot_business_members.canonical_name IS DISTINCT FROM
                 COALESCE(EXCLUDED.canonical_name, ${SCHEMA}.copilot_business_members.canonical_name)
              OR ${SCHEMA}.copilot_business_members.country_code IS DISTINCT FROM
                 COALESCE(EXCLUDED.country_code, ${SCHEMA}.copilot_business_members.country_code)
              OR ${SCHEMA}.copilot_business_members.city IS DISTINCT FROM
                 COALESCE(EXCLUDED.city, ${SCHEMA}.copilot_business_members.city)
              OR ${SCHEMA}.copilot_business_members.website_url IS DISTINCT FROM
                 COALESCE(EXCLUDED.website_url, ${SCHEMA}.copilot_business_members.website_url)`,
          [
            copilotId, item.businessId, item.sourcePlanId || null, item.sourceCoverageId || null,
            item.canonicalName || null, item.countryCode || null, item.city || null,
            item.websiteUrl || null, now
          ]
        );
        if (result.rowCount) await this._reconcileBusinessLead(client, copilotId, item.businessId, now);
        count += 1;
      }
      return count;
    });
  }

  async countBusinessMembers(copilotId) {
    const result = await this.pool.query(
      `SELECT COUNT(*)::int AS total FROM ${SCHEMA}.copilot_business_members
       WHERE copilot_id = $1 AND status = 'active'`,
      [copilotId]
    );
    return result.rows[0].total;
  }

  async countPendingBusinessMembers(copilotId, completedIds = []) {
    const result = await this.pool.query(
      `SELECT COUNT(*)::int AS total FROM ${SCHEMA}.copilot_business_members
       WHERE copilot_id = $1 AND status = 'active' AND NOT (business_id = ANY($2::uuid[]))`,
      [copilotId, completedIds]);
    return result.rows[0].total;
  }

  async listPendingBusinessMembers(copilotId, { completedIds = [], limit = 100 } = {}) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.copilot_business_members
       WHERE copilot_id = $1 AND status = 'active' AND NOT (business_id = ANY($2::uuid[]))
       ORDER BY first_seen_at, business_id LIMIT $3`, [copilotId, completedIds, limit]);
    return result.rows.map(row => ({ businessId: row.business_id }));
  }

  async listBusinessMembers(copilotId, { limit = 100, offset = 0 } = {}) {
    const count = await this.pool.query(
      `SELECT COUNT(*)::int AS total FROM ${SCHEMA}.copilot_business_members
       WHERE copilot_id = $1 AND status = 'active'`,
      [copilotId]
    );
    const rows = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.copilot_business_members
       WHERE copilot_id = $1 AND status = 'active'
       ORDER BY first_seen_at, business_id LIMIT $2 OFFSET $3`,
      [copilotId, limit, offset]
    );
    return { total: count.rows[0].total, items: rows.rows.map(businessMemberToJson) };
  }

  async upsertLeadMembers(copilotId, items, { now } = { now: new Date() }) {
    if (!Array.isArray(items) || items.length === 0) return 0;
    return this.withTransaction(async (client) => {
      let count = 0;
      for (const item of items) {
        if (!item || !item.businessId || !item.emailId) continue;
        await client.query(
          `INSERT INTO ${SCHEMA}.copilot_lead_members
             (copilot_id, business_id, email_id, email, company_name, website_url,
              source_url, validation_status, association_status, quality_score,
              is_preferred, first_seen_at, last_seen_at)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, TRUE, $11, $11)
           ON CONFLICT (copilot_id, business_id, email_id) DO UPDATE SET
             email = EXCLUDED.email,
             company_name = COALESCE(EXCLUDED.company_name, ${SCHEMA}.copilot_lead_members.company_name),
             website_url = COALESCE(EXCLUDED.website_url, ${SCHEMA}.copilot_lead_members.website_url),
             source_url = COALESCE(EXCLUDED.source_url, ${SCHEMA}.copilot_lead_members.source_url),
             validation_status = COALESCE(EXCLUDED.validation_status, ${SCHEMA}.copilot_lead_members.validation_status),
             association_status = COALESCE(EXCLUDED.association_status, ${SCHEMA}.copilot_lead_members.association_status),
             quality_score = EXCLUDED.quality_score,
             last_seen_at = EXCLUDED.last_seen_at`,
          [
            copilotId, item.businessId, item.emailId, item.email || '',
            item.companyName || null, item.websiteUrl || null, item.sourceUrl || null,
            item.validationStatus || null, item.associationStatus || null,
            Number(item.qualityScore || 0), now
          ]
        );
        count += 1;
      }
      return count;
    });
  }

  async countLeadMembers(copilotId) {
    const result = await this.pool.query(
      `SELECT COUNT(*)::int AS total FROM ${SCHEMA}.copilot_lead_members
       WHERE copilot_id = $1`,
      [copilotId]
    );
    return result.rows[0].total;
  }

  async listLeadMembers(copilotId, { limit = 100, offset = 0, afterEmailId = null, order = null } = {}) {
    const count = await this.pool.query(
      `SELECT COUNT(*)::int AS total FROM ${SCHEMA}.copilot_lead_members
       WHERE copilot_id = $1`,
      [copilotId]
    );
    if (order === 'email_id') {
      const params = [copilotId];
      let cursorSql = '';
      if (afterEmailId) {
        params.push(afterEmailId);
        cursorSql = ` AND email_id > $${params.length}::uuid`;
      }
      params.push(limit);
      const rows = await this.pool.query(
        `SELECT * FROM ${SCHEMA}.copilot_lead_members
         WHERE copilot_id = $1${cursorSql}
         ORDER BY email_id ASC
         LIMIT $${params.length}`,
        params
      );
      return { total: count.rows[0].total, items: rows.rows.map(leadMemberToJson) };
    }
    const rows = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.copilot_lead_members
       WHERE copilot_id = $1
       ORDER BY quality_score DESC, company_name ASC, email_id ASC
       LIMIT $2 OFFSET $3`,
      [copilotId, limit, offset]
    );
    return { total: count.rows[0].total, items: rows.rows.map(leadMemberToJson) };
  }

  // ---------------------------------------------------------------------------
  // Transactional outbox and idempotent message consumption
  // ---------------------------------------------------------------------------

  async listUnpublishedOutbox(limit = 100) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.outbox_events
       WHERE published_at IS NULL
       ORDER BY created_at, event_id
       LIMIT $1`,
      [limit]
    );
    return result.rows.map(outboxToJson);
  }

  async markOutboxPublished(eventId, { now } = { now: new Date() }) {
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.outbox_events SET
         published_at = $2, attempts = attempts + 1, last_error = NULL
       WHERE event_id = $1 RETURNING *`,
      [eventId, now]
    );
    return outboxToJson(result.rows[0]);
  }

  async markOutboxFailed(eventId, error) {
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.outbox_events SET
         attempts = attempts + 1, last_error = $2
       WHERE event_id = $1 RETURNING *`,
      [eventId, error instanceof Error ? error.message : String(error)]
    );
    return outboxToJson(result.rows[0]);
  }

  async hasProcessedMessage(messageId) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.processed_messages WHERE message_id = $1`,
      [messageId]
    );
    return result.rowCount > 0;
  }

  async markProcessedMessage({
    messageId, routingKey = null, copilotId = null, handler = 'm08',
    outcome = 'processed', now
  }) {
    const result = await this.pool.query(
      `INSERT INTO ${SCHEMA}.processed_messages
         (message_id, routing_key, copilot_id, handler, outcome, processed_at)
       VALUES ($1, $2, $3, $4, $5, $6)
       ON CONFLICT (message_id) DO NOTHING RETURNING *`,
      [messageId, routingKey, copilotId, handler, outcome, now]
    );
    return result.rowCount > 0;
  }

  async incrementCounter(name, delta = 1, { now } = { now: new Date() }) {
    const result = await this.pool.query(
      `INSERT INTO ${SCHEMA}.scheduler_counters (name, value, updated_at)
       VALUES ($1, $2, $3)
       ON CONFLICT (name) DO UPDATE SET
         value = ${SCHEMA}.scheduler_counters.value + EXCLUDED.value,
         updated_at = EXCLUDED.updated_at
       RETURNING *`,
      [name, delta, now]
    );
    return { name: result.rows[0].name, value: Number(result.rows[0].value), updatedAt: result.rows[0].updated_at };
  }

  async getCounters() {
    const result = await this.pool.query(`SELECT * FROM ${SCHEMA}.scheduler_counters ORDER BY name`);
    const map = {};
    for (const row of result.rows) map[row.name] = Number(row.value);
    return map;
  }

  async getSchedulerCounts() {
    const result = await this.pool.query(
      `SELECT
         (SELECT COUNT(*)::int FROM ${SCHEMA}.copilots) AS copilots,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.copilots WHERE status = 'running') AS running,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.copilots WHERE status = 'pausing') AS pausing,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.copilots WHERE status = 'paused') AS paused,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.copilots WHERE status = 'queued') AS queued,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.copilots WHERE status = 'blocked') AS blocked,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.copilots WHERE status = 'retrying') AS retrying,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.copilots WHERE status = 'completed') AS completed,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.copilots WHERE status = 'failed') AS failed,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.copilots WHERE status = 'cancelled') AS cancelled,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.scheduling_queue) AS queue_length,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.scheduling_leases WHERE state = 'active') AS active_leases,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.scheduling_leases WHERE state = 'releasing') AS releasing_leases,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.outbox_events WHERE published_at IS NULL) AS outbox_pending,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.outbox_events WHERE published_at IS NOT NULL) AS outbox_published,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.retry_state WHERE status IN ('pending', 'retrying')) AS active_retries,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.retry_state WHERE status = 'exhausted') AS exhausted_retries,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.anomalies) AS anomalies`
    );
    return result.rows[0];
  }

  async getCopilotStatusCounts(copilotId) {
    const result = await this.pool.query(
      `SELECT
         (SELECT COUNT(*)::int FROM ${SCHEMA}.copilot_pipeline_stages WHERE copilot_id = $1) AS stages,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.external_jobs WHERE copilot_id = $1) AS external_jobs`,
      [copilotId]
    );
    return result.rows[0];
  }

  async getStageCounts(copilotId) {
    const result = await this.pool.query(
      `SELECT stage, status, COUNT(*)::int AS count
       FROM ${SCHEMA}.copilot_pipeline_stages WHERE copilot_id = $1
       GROUP BY stage, status`,
      [copilotId]
    );
    return result.rows;
  }

  async countCopilotAnomalies(copilotId) {
    const result = await this.pool.query(
      `SELECT COUNT(*)::int AS total FROM ${SCHEMA}.anomalies WHERE copilot_id = $1`,
      [copilotId]
    );
    return result.rows[0].total;
  }

  async countCopilotEvents(copilotId) {
    const result = await this.pool.query(
      `SELECT COUNT(*)::int AS total FROM ${SCHEMA}.copilot_events WHERE copilot_id = $1`,
      [copilotId]
    );
    return result.rows[0].total;
  }
}

function mapLeader(row) {
  if (!row) return null;
  return {
    name: row.name,
    ownerId: row.owner_id,
    leaseToken: row.lease_token,
    expiresAt: row.expires_at,
    updatedAt: row.updated_at
  };
}

module.exports = {
  SCHEMA,
  CopilotSchedulerRepository,
  runMigrations,
  copilotToJson,
  stageToJson,
  leaseToJson,
  externalJobToJson,
  checkpointNow
};
