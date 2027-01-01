'use strict';

const fs = require('node:fs/promises');
const path = require('node:path');
const { randomUUID } = require('node:crypto');
const { isDeepStrictEqual } = require('node:util');
const { dedupeKey, deliveryPayload, enrichPayload } = require('./leads');

const SCHEMA = 'email_copilot';

function json(value, fallback = {}) {
  if (value === null || value === undefined) return fallback;
  return value;
}

function externalToJson(row) {
  if (!row) return null;
  return {
    externalId: row.external_id,
    remoteStatus: row.remote_status,
    searchQuery: row.search_query,
    targetAudience: json(row.target_audience, {}),
    subscriptionId: row.subscription_id,
    runningAnnouncedAt: row.running_announced_at,
    completedAnnouncedAt: row.completed_announced_at,
    remoteStoppedAt: row.remote_stopped_at,
    quotaExhaustedAt: row.quota_exhausted_at,
    quotaLimit: row.quota_limit === undefined ? null : row.quota_limit,
    quotaImported: row.quota_imported === undefined ? null : row.quota_imported,
    quotaRemaining: row.quota_remaining === undefined ? null : row.quota_remaining,
    lastSeenAt: row.last_seen_at,
    lastStatusPollAt: row.last_status_poll_at,
    scopeError: row.scope_error,
    lastError: row.last_error,
    createdAt: row.created_at,
    updatedAt: row.updated_at
  };
}

function childToJson(row) {
  if (!row) return null;
  return {
    childId: row.child_id,
    externalId: row.external_id,
    scopeKey: row.scope_key,
    countryCode: row.country_code,
    countryInput: row.country_input,
    city: row.city,
    cityKey: row.city_key,
    keyword: row.keyword,
    sourceQuery: row.source_query,
    schedulingGroup: row.scheduling_group,
    m08CopilotId: row.m08_copilot_id,
    status: row.status,
    remotePaused: row.remote_paused,
    leadCursor: json(row.lead_cursor, {}),
    createdAt: row.created_at,
    updatedAt: row.updated_at
  };
}

function candidateToJson(row) {
  if (!row) return null;
  return {
    candidateId: row.candidate_id,
    externalId: row.external_id,
    childId: row.child_id,
    businessId: row.business_id,
    emailId: row.email_id,
    dedupeKey: row.dedupe_key,
    companyName: row.company_name,
    email: row.email,
    payload: json(row.payload, {}),
    status: row.status,
    batchId: row.batch_id,
    createdAt: row.created_at
  };
}

function batchToJson(row) {
  if (!row) return null;
  return {
    batchId: row.batch_id,
    externalId: row.external_id,
    attempt: Number(row.attempt || 0),
    status: row.status,
    requestBody: json(row.request_body, {}),
    responseBody: row.response_body,
    imported: row.imported,
    duplicates: row.duplicates,
    quotaRejected: row.quota_rejected === undefined ? null : row.quota_rejected,
    error: row.error,
    nextAttemptAt: row.next_attempt_at,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
    acknowledgedAt: row.acknowledged_at
  };
}

class EmailCopilotRepository {
  constructor(pool) {
    this.pool = pool;
    this.membershipAvailable = false;
  }

  async membershipSourceAvailable() {
    if (this.membershipAvailable) return true;
    const result = await this.pool.query(
      `SELECT to_regclass('copilot_scheduler.copilot_lead_members') IS NOT NULL AS ready`);
    this.membershipAvailable = result.rows[0].ready;
    return this.membershipAvailable;
  }

  async _cancelOrHoldBatch(client, batchId, now) {
    const batch = await client.query(`SELECT * FROM ${SCHEMA}.delivery_batches
      WHERE batch_id=$1 FOR UPDATE`, [batchId]);
    if (!batch.rowCount || !['pending', 'retry'].includes(batch.rows[0].status)) return;
    if (batch.rows[0].attempt === 0) {
      await client.query(`UPDATE ${SCHEMA}.delivery_batches
        SET status='cancelled', updated_at=$2 WHERE batch_id=$1`, [batchId, now]);
      await client.query(`UPDATE ${SCHEMA}.delivery_candidates
        SET status='pending', batch_id=NULL, updated_at=$2
        WHERE batch_id=$1 AND status='batched'`, [batchId, now]);
    } else {
      await client.query(`UPDATE ${SCHEMA}.delivery_batches
        SET status='partial', error='{"reason":"membership_changed_after_attempt"}'::jsonb,
            updated_at=$2 WHERE batch_id=$1`, [batchId, now]);
      await client.query(`UPDATE ${SCHEMA}.delivery_candidates
        SET status='held_partial', updated_at=$2
        WHERE batch_id=$1 AND status='batched'`, [batchId, now]);
    }
  }

  async _reconcileParentBusiness(client, externalId, businessId, now) {
    await client.query('SELECT pg_advisory_xact_lock(hashtext($1), hashtext($2))',
      [externalId, businessId]);
    const parent = await client.query(`SELECT quota_exhausted_at, completed_announced_at
      FROM ${SCHEMA}.external_copilots WHERE external_id=$1`, [externalId]);
    const blocked = !parent.rowCount || parent.rows[0].quota_exhausted_at ||
      parent.rows[0].completed_announced_at;
    const leads = blocked ? { rows: [] } : await client.query(
      `SELECT DISTINCT ON (l.business_id, lower(l.email))
         l.business_id, l.email_id, l.email, l.company_name, l.website_url,
         l.validation_status, l.association_status, l.quality_score,
         c.child_id, c.source_query, b.phone_primary, b.address,
         b.place_id_primary, b.website_url_primary
       FROM ${SCHEMA}.child_copilots c
       JOIN copilot_scheduler.copilot_lead_members l ON l.copilot_id=c.m08_copilot_id
       LEFT JOIN deduplication.businesses b ON b.business_id=l.business_id
       WHERE c.external_id=$1 AND l.business_id=$2::uuid
       ORDER BY l.business_id, lower(l.email), c.scope_key, c.child_id`,
      [externalId, businessId]);
    const desired = new Map();
    for (const lead of leads.rows) {
      let payload = deliveryPayload({ companyName: lead.company_name,
        email: lead.email, websiteUrl: lead.website_url }, lead.source_query);
      payload = enrichPayload(payload, { phonePrimary: lead.phone_primary,
        address: lead.address, placeIdPrimary: lead.place_id_primary,
        websiteUrlPrimary: lead.website_url_primary });
      if (!payload) continue;
      const key = dedupeKey({ businessId, email: payload.email, companyName: payload.companyName });
      desired.set(key, { lead, payload });
    }
    const batchIds = await client.query(
      `SELECT DISTINCT batch_id FROM ${SCHEMA}.delivery_candidates
       WHERE external_id=$1 AND business_id=$2 AND batch_id IS NOT NULL
       ORDER BY batch_id`, [externalId, businessId]);
    for (const row of batchIds.rows) {
      await client.query(`SELECT batch_id FROM ${SCHEMA}.delivery_batches
        WHERE batch_id=$1 FOR UPDATE`, [row.batch_id]);
    }
    const existing = await client.query(
      `SELECT * FROM ${SCHEMA}.delivery_candidates
       WHERE external_id=$1 AND business_id=$2 FOR UPDATE`, [externalId, businessId]);
    let changed = 0;
    for (const candidate of existing.rows) {
      if (desired.has(candidate.dedupe_key)) {
        const wanted = desired.get(candidate.dedupe_key);
        if (candidate.status === 'batched' && candidate.batch_id &&
            (!isDeepStrictEqual(candidate.payload, wanted.payload) ||
             candidate.child_id !== wanted.lead.child_id)) {
          await this._cancelOrHoldBatch(client, candidate.batch_id, now);
        }
        continue;
      }
      if (candidate.status === 'acknowledged' || candidate.status === 'invalidated' ||
          candidate.status === 'quota_skipped') continue;
      if (candidate.status === 'batched' && candidate.batch_id) {
        await this._cancelOrHoldBatch(client, candidate.batch_id, now);
      }
      const invalidated = await client.query(`UPDATE ${SCHEMA}.delivery_candidates
        SET status='invalidated', batch_id=NULL, updated_at=$2
        WHERE candidate_id=$1 AND status IN ('pending','batched')`, [candidate.candidate_id, now]);
      changed += invalidated.rowCount;
    }
    for (const [key, { lead, payload }] of desired) {
      const result = await client.query(
        `INSERT INTO ${SCHEMA}.delivery_candidates
           (candidate_id, external_id, child_id, business_id, email_id,
            dedupe_key, company_name, email, payload, status, created_at, updated_at)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb,'pending',$10,$10)
         ON CONFLICT (external_id,dedupe_key) DO UPDATE SET
           child_id=EXCLUDED.child_id, email_id=EXCLUDED.email_id,
           company_name=EXCLUDED.company_name, email=EXCLUDED.email,
           payload=EXCLUDED.payload,
           status=CASE WHEN ${SCHEMA}.delivery_candidates.status='invalidated'
             THEN 'pending' ELSE ${SCHEMA}.delivery_candidates.status END,
           updated_at=EXCLUDED.updated_at
         WHERE ${SCHEMA}.delivery_candidates.status IN ('pending','invalidated')
           AND ROW(${SCHEMA}.delivery_candidates.child_id,
                   ${SCHEMA}.delivery_candidates.email_id,
                   ${SCHEMA}.delivery_candidates.company_name,
                   ${SCHEMA}.delivery_candidates.email,
                   ${SCHEMA}.delivery_candidates.payload,
                   ${SCHEMA}.delivery_candidates.status)
             IS DISTINCT FROM ROW(EXCLUDED.child_id, EXCLUDED.email_id,
               EXCLUDED.company_name, EXCLUDED.email, EXCLUDED.payload, 'pending')
         RETURNING candidate_id`,
        [randomUUID(), externalId, lead.child_id, businessId, lead.email_id,
          key, payload.companyName, payload.email, JSON.stringify(payload), now]);
      changed += result.rowCount;
    }
    return changed;
  }

  async processMembershipEvent(event, now = new Date()) {
    if (!event?.eventId || !event?.copilotId || !event?.businessId || event.schemaVersion !== 1) {
      throw new TypeError('Invalid M08 membership event');
    }
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const accepted = await client.query(
        `INSERT INTO ${SCHEMA}.processed_membership_events
           (event_id,copilot_id,business_id,processed_at)
         VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING RETURNING event_id`,
        [event.eventId, event.copilotId, event.businessId, now]);
      if (!accepted.rowCount) {
        await client.query('COMMIT');
        return { duplicate: true, changed: 0 };
      }
      const parents = await client.query(`SELECT DISTINCT external_id
        FROM ${SCHEMA}.child_copilots WHERE m08_copilot_id=$1 ORDER BY external_id`,
      [event.copilotId]);
      let changed = 0;
      for (const row of parents.rows) {
        changed += await this._reconcileParentBusiness(client, row.external_id,
          event.businessId, now);
      }
      await client.query('COMMIT');
      return { duplicate: false, changed };
    } catch (error) {
      await client.query('ROLLBACK').catch(() => {});
      throw error;
    } finally { client.release(); }
  }

  async syncChildMembershipBatch(childId, { limit = 50, now = new Date(), auditMs = 3600000 } = {}) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const childResult = await client.query(`SELECT * FROM ${SCHEMA}.child_copilots
        WHERE child_id=$1 FOR UPDATE`, [childId]);
      const child = childResult.rows[0];
      if (!child?.m08_copilot_id) { await client.query('COMMIT'); return { complete: false, scanned: 0 }; }
      const cursor = child.lead_cursor || {};
      const eventCursor = cursor.mode === 'event';
      if (eventCursor && cursor.scanComplete && cursor.scanFinishedAt &&
          now.getTime() - new Date(cursor.scanFinishedAt).getTime() < auditMs) {
        await client.query('COMMIT');
        return { complete: true, scanned: 0 };
      }
      const phase = !eventCursor || cursor.scanComplete ? 'memberships' : (cursor.phase || 'memberships');
      const after = !eventCursor || cursor.scanComplete ? null : (cursor.afterBusinessId || null);
      let rows;
      if (phase === 'memberships') {
        rows = await client.query(`SELECT DISTINCT business_id
          FROM copilot_scheduler.copilot_lead_members
          WHERE copilot_id=$1 AND ($2::uuid IS NULL OR business_id > $2::uuid)
          ORDER BY business_id LIMIT $3`, [child.m08_copilot_id, after, limit]);
      } else {
        rows = await client.query(`SELECT DISTINCT business_id FROM ${SCHEMA}.delivery_candidates
          WHERE child_id=$1 AND business_id IS NOT NULL AND status <> 'acknowledged'
            AND ($2::text IS NULL OR business_id > $2)
          ORDER BY business_id LIMIT $3`, [childId, after, limit]);
      }
      let changed = 0;
      for (const row of rows.rows) {
        changed += await this._reconcileParentBusiness(client, child.external_id,
          row.business_id, now);
      }
      const last = rows.rows.at(-1)?.business_id || null;
      const nextPhase = rows.rowCount < limit && phase === 'memberships' ? 'candidates' : phase;
      const complete = rows.rowCount < limit && phase === 'candidates';
      const nextCursor = {
        mode: 'event',
        phase: nextPhase,
        afterBusinessId: nextPhase !== phase || complete ? null : last,
        scanComplete: complete,
        scanStartedAt: !eventCursor || cursor.scanComplete || !cursor.scanStartedAt
          ? now.toISOString() : cursor.scanStartedAt,
        scanFinishedAt: complete ? now.toISOString() : null
      };
      await client.query(`UPDATE ${SCHEMA}.child_copilots
        SET lead_cursor=$2::jsonb, updated_at=$3 WHERE child_id=$1`,
      [childId, JSON.stringify(nextCursor), now]);
      await client.query('COMMIT');
      return { complete, scanned: rows.rowCount, changed };
    } catch (error) {
      await client.query('ROLLBACK').catch(() => {});
      throw error;
    } finally { client.release(); }
  }

  async hasUnprocessedMembershipEvents(externalId) {
    const result = await this.pool.query(
      `SELECT EXISTS (
         SELECT 1 FROM copilot_scheduler.outbox_events o
         JOIN ${SCHEMA}.child_copilots c ON c.m08_copilot_id=o.copilot_id
         WHERE c.external_id=$1 AND o.event_type='m08.membership.changed'
           AND NOT EXISTS (SELECT 1 FROM ${SCHEMA}.processed_membership_events p
             WHERE p.event_id=o.event_id)
       ) AS pending`, [externalId]);
    return result.rows[0].pending;
  }

  async markQuotaCandidates(externalId, now = new Date()) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const cancelled = await client.query(`UPDATE ${SCHEMA}.delivery_batches
        SET status='cancelled', updated_at=$2
        WHERE external_id=$1 AND status='pending' AND attempt=0
        RETURNING batch_id`, [externalId, now]);
      const ids = cancelled.rows.map(row => row.batch_id);
      await client.query(`UPDATE ${SCHEMA}.delivery_candidates
        SET status='quota_skipped', batch_id=NULL, updated_at=$2
        WHERE external_id=$1 AND
          (status='pending' OR (status='batched' AND batch_id=ANY($3::uuid[])))`,
      [externalId, now, ids]);
      await client.query('COMMIT');
    } catch (error) {
      await client.query('ROLLBACK').catch(() => {});
      throw error;
    } finally { client.release(); }
  }

  async ping() {
    await this.pool.query('SELECT 1');
    return true;
  }

  async upsertExternalCopilot(record) {
    const result = await this.pool.query(
      `INSERT INTO ${SCHEMA}.external_copilots
        (external_id, remote_status, search_query, target_audience, subscription_id,
         last_seen_at, scope_error, updated_at)
       VALUES ($1, $2, $3, $4::jsonb, $5, $6, $7::jsonb, $6)
       ON CONFLICT (external_id) DO UPDATE SET
         remote_status = EXCLUDED.remote_status,
         search_query = COALESCE(EXCLUDED.search_query, ${SCHEMA}.external_copilots.search_query),
         target_audience = EXCLUDED.target_audience,
         subscription_id = COALESCE(EXCLUDED.subscription_id, ${SCHEMA}.external_copilots.subscription_id),
         last_seen_at = EXCLUDED.last_seen_at,
         scope_error = EXCLUDED.scope_error,
         updated_at = EXCLUDED.updated_at
       RETURNING *`,
      [
        record.externalId,
        record.remoteStatus || null,
        record.searchQuery || null,
        JSON.stringify(record.targetAudience || {}),
        record.subscriptionId || null,
        record.now,
        record.scopeError ? JSON.stringify(record.scopeError) : null
      ]
    );
    return externalToJson(result.rows[0]);
  }

  async listExternalCopilots() {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.external_copilots ORDER BY external_id`
    );
    return result.rows.map(externalToJson);
  }

  async getExternalCopilot(externalId) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.external_copilots WHERE external_id = $1`,
      [externalId]
    );
    return externalToJson(result.rows[0]);
  }

  async patchExternal(externalId, patch, now) {
    const current = await this.getExternalCopilot(externalId);
    if (!current) return null;
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.external_copilots SET
         remote_status = COALESCE($2, remote_status),
         running_announced_at = CASE WHEN $3::boolean THEN $8 ELSE running_announced_at END,
         completed_announced_at = CASE WHEN $4::boolean THEN $8 ELSE completed_announced_at END,
         remote_stopped_at = CASE
           WHEN $5::boolean THEN $8
           WHEN $6::boolean THEN NULL
           ELSE remote_stopped_at END,
         last_status_poll_at = CASE WHEN $7::boolean THEN $8 ELSE last_status_poll_at END,
         last_error = COALESCE($9::jsonb, last_error),
         quota_exhausted_at = CASE
           WHEN $10::boolean THEN $8
           WHEN $11::boolean THEN NULL
           ELSE quota_exhausted_at END,
         quota_limit = CASE WHEN $12::integer IS NOT NULL THEN $12::integer ELSE quota_limit END,
         quota_imported = CASE WHEN $13::integer IS NOT NULL THEN $13::integer ELSE quota_imported END,
         quota_remaining = CASE WHEN $14::integer IS NOT NULL THEN $14::integer ELSE quota_remaining END,
         updated_at = $8
       WHERE external_id = $1 RETURNING *`,
      [
        externalId,
        patch.remoteStatus || null,
        Boolean(patch.announceRunning),
        Boolean(patch.announceComplete),
        Boolean(patch.stop),
        Boolean(patch.clearStop),
        Boolean(patch.polled),
        now,
        patch.lastError ? JSON.stringify(patch.lastError) : null,
        Boolean(patch.quotaExhausted),
        Boolean(patch.clearQuotaExhausted),
        Number.isInteger(patch.quotaLimit) ? patch.quotaLimit : null,
        Number.isInteger(patch.quotaImported) ? patch.quotaImported : null,
        Number.isInteger(patch.quotaRemaining) ? patch.quotaRemaining : null
      ]
    );
    return externalToJson(result.rows[0]);
  }

  async upsertSubscription(subscription, now) {
    const id = String(subscription.id);
    const result = await this.pool.query(
      `INSERT INTO ${SCHEMA}.subscriptions
        (subscription_id, plan_id, current_period_start, current_period_end, limits, usage, payload, updated_at)
       VALUES ($1, $2, $3, $4, $5::jsonb, $6::jsonb, $7::jsonb, $8)
       ON CONFLICT (subscription_id) DO UPDATE SET
         plan_id = EXCLUDED.plan_id,
         current_period_start = EXCLUDED.current_period_start,
         current_period_end = EXCLUDED.current_period_end,
         limits = EXCLUDED.limits,
         usage = EXCLUDED.usage,
         payload = EXCLUDED.payload,
         updated_at = EXCLUDED.updated_at
       RETURNING *`,
      [
        id,
        subscription.planId || null,
        subscription.currentPeriodStart || null,
        subscription.currentPeriodEnd || null,
        JSON.stringify(subscription.limits || {}),
        JSON.stringify(subscription.usage || {}),
        JSON.stringify(subscription),
        now
      ]
    );
    return result.rows[0];
  }

  async listSubscriptions() {
    const result = await this.pool.query(
      `SELECT s.*, COALESCE(array_agg(e.external_id) FILTER (WHERE e.external_id IS NOT NULL), '{}') AS external_ids
       FROM ${SCHEMA}.subscriptions s
       LEFT JOIN ${SCHEMA}.external_copilots e ON e.subscription_id = s.subscription_id
       GROUP BY s.subscription_id
       ORDER BY s.subscription_id`
    );
    return result.rows.map((row) => ({
      subscriptionId: row.subscription_id,
      planId: row.plan_id,
      currentPeriodStart: row.current_period_start,
      currentPeriodEnd: row.current_period_end,
      limits: json(row.limits, {}),
      usage: json(row.usage, {}),
      externalIds: row.external_ids || [],
      updatedAt: row.updated_at
    }));
  }

  async upsertChild(scope, now) {
    const result = await this.pool.query(
      `INSERT INTO ${SCHEMA}.child_copilots
        (child_id, external_id, scope_key, country_code, country_input, city, city_key,
         keyword, source_query, scheduling_group, updated_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
       ON CONFLICT (external_id, scope_key) DO UPDATE SET
         keyword = EXCLUDED.keyword,
         source_query = EXCLUDED.source_query,
         scheduling_group = EXCLUDED.scheduling_group,
         updated_at = EXCLUDED.updated_at
       RETURNING *`,
      [
        scope.childId, scope.externalId, scope.scopeKey, scope.countryCode, scope.countryInput,
        scope.city, scope.cityKey, scope.keyword, scope.sourceQuery, scope.schedulingGroup, now
      ]
    );
    return childToJson(result.rows[0]);
  }

  async listChildren(externalId = null) {
    const params = [];
    let where = '';
    if (externalId) {
      params.push(externalId);
      where = 'WHERE external_id = $1';
    }
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.child_copilots ${where} ORDER BY external_id, scope_key`,
      params
    );
    return result.rows.map(childToJson);
  }

  async updateChild(childId, patch, now) {
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.child_copilots SET
         m08_copilot_id = COALESCE($2, m08_copilot_id),
         status = COALESCE($3, status),
         remote_paused = COALESCE($4, remote_paused),
         lead_cursor = COALESCE($5::jsonb, lead_cursor),
         updated_at = $6
       WHERE child_id = $1 RETURNING *`,
      [
        childId,
        patch.m08CopilotId || null,
        patch.status || null,
        patch.remotePaused === undefined ? null : patch.remotePaused,
        patch.leadCursor ? JSON.stringify(patch.leadCursor) : null,
        now
      ]
    );
    return childToJson(result.rows[0]);
  }

  async insertCandidate(record) {
    const candidateId = record.candidateId || randomUUID();
    const result = await this.pool.query(
      `INSERT INTO ${SCHEMA}.delivery_candidates
        (candidate_id, external_id, child_id, business_id, email_id, dedupe_key,
         company_name, email, payload, status, created_at, updated_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::jsonb, 'pending', $10, $10)
       ON CONFLICT (external_id, dedupe_key) DO NOTHING
       RETURNING *`,
      [
        candidateId, record.externalId, record.childId, record.businessId || null,
        record.emailId || null, record.dedupeKey, record.companyName, record.email,
        JSON.stringify(record.payload), record.now || new Date()
      ]
    );
    return { inserted: Boolean(result.rows[0]), candidate: candidateToJson(result.rows[0]) };
  }

  async listPendingCandidates(externalId, limit = 100) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.delivery_candidates
       WHERE external_id = $1 AND status = 'pending'
       ORDER BY created_at, candidate_id
       LIMIT $2`,
      [externalId, limit]
    );
    return result.rows.map(candidateToJson);
  }

  async createBatch({ batchId = randomUUID(), externalId, candidates, now }) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const current = await client.query(
        `SELECT * FROM ${SCHEMA}.delivery_candidates
         WHERE external_id=$1 AND candidate_id = ANY($2::uuid[]) AND status='pending'
         ORDER BY created_at, candidate_id FOR UPDATE`,
        [externalId, candidates.map(item => item.candidateId)]);
      if (!current.rowCount) {
        await client.query('COMMIT');
        return null;
      }
      const requestBody = { leads: current.rows.map(item => item.payload) };
      const inserted = await client.query(
        `INSERT INTO ${SCHEMA}.delivery_batches
          (batch_id, external_id, status, request_body, next_attempt_at)
         VALUES ($1, $2, 'pending', $3::jsonb, $4) RETURNING *`,
        [batchId, externalId, JSON.stringify(requestBody), now]
      );
      for (const candidate of current.rows) {
        await client.query(
          `UPDATE ${SCHEMA}.delivery_candidates
           SET status = 'batched', batch_id = $2, updated_at = $3
           WHERE candidate_id = $1 AND status = 'pending'`,
          [candidate.candidate_id, batchId, now]
        );
      }
      await client.query('COMMIT');
      return batchToJson(inserted.rows[0]);
    } catch (error) {
      await client.query('ROLLBACK').catch(() => {});
      throw error;
    } finally {
      client.release();
    }
  }

  async listDueBatches(now) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.delivery_batches
       WHERE status IN ('pending', 'retry')
         AND (next_attempt_at IS NULL OR next_attempt_at <= $1)
       ORDER BY created_at, batch_id`,
      [now]
    );
    return result.rows.map(batchToJson);
  }

  async prepareBatchForDelivery(batchId, now = new Date()) {
    const businesses = await this.pool.query(
      `SELECT DISTINCT external_id, business_id FROM ${SCHEMA}.delivery_candidates
       WHERE batch_id=$1 AND status='batched' AND business_id IS NOT NULL
       ORDER BY external_id, business_id`, [batchId]);
    for (const row of businesses.rows) {
      const client = await this.pool.connect();
      try {
        await client.query('BEGIN');
        await this._reconcileParentBusiness(client, row.external_id, row.business_id, now);
        await client.query('COMMIT');
      } catch (error) {
        await client.query('ROLLBACK').catch(() => {});
        throw error;
      } finally { client.release(); }
    }
    const current = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.delivery_batches
       WHERE batch_id=$1 AND status IN ('pending','retry')`, [batchId]);
    return batchToJson(current.rows[0]);
  }

  async saveBatchResult(batchId, patch, now) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const result = await client.query(
        `UPDATE ${SCHEMA}.delivery_batches SET
           attempt = attempt + $2,
           status = $3,
           response_body = $4::jsonb,
           imported = $5,
           duplicates = $6,
           quota_rejected = $10,
           error = $7::jsonb,
           next_attempt_at = $8,
           acknowledged_at = CASE WHEN $3 = 'acknowledged' THEN $9 ELSE acknowledged_at END,
           updated_at = $9
         WHERE batch_id = $1 RETURNING *`,
        [
          batchId,
          patch.countAttempt ? 1 : 0,
          patch.status,
          patch.responseBody ? JSON.stringify(patch.responseBody) : null,
          patch.imported ?? null,
          patch.duplicates ?? null,
          patch.error ? JSON.stringify(patch.error) : null,
          patch.nextAttemptAt || null,
          now,
          patch.quotaRejected ?? null
        ]
      );
      if (patch.externalQuota) {
        const eq = patch.externalQuota;
        await client.query(
          `UPDATE ${SCHEMA}.external_copilots SET
             quota_exhausted_at = CASE
               WHEN $2::boolean THEN $6
               WHEN $3::boolean THEN NULL
               ELSE quota_exhausted_at END,
             quota_limit = CASE WHEN $4::integer IS NOT NULL THEN $4::integer ELSE quota_limit END,
             quota_imported = CASE WHEN $5::integer IS NOT NULL THEN $5::integer ELSE quota_imported END,
             quota_remaining = CASE WHEN $7::integer IS NOT NULL THEN $7::integer ELSE quota_remaining END,
             updated_at = $6
           WHERE external_id = $1`,
          [
            result.rows[0].external_id,
            Boolean(eq.quotaExhausted),
            Boolean(eq.clearQuotaExhausted),
            Number.isInteger(eq.quotaLimit) ? eq.quotaLimit : null,
            Number.isInteger(eq.quotaImported) ? eq.quotaImported : null,
            now,
            Number.isInteger(eq.quotaRemaining) ? eq.quotaRemaining : null
          ]
        );
      }
      if (patch.candidateStatus) {
        await client.query(
          `UPDATE ${SCHEMA}.delivery_candidates
           SET status = $2, updated_at = $3
           WHERE batch_id = $1`,
          [batchId, patch.candidateStatus, now]
        );
      }
      await client.query('COMMIT');
      return batchToJson(result.rows[0]);
    } catch (error) {
      await client.query('ROLLBACK').catch(() => {});
      throw error;
    } finally {
      client.release();
    }
  }

  async countBlockingDeliveries(externalId) {
    const result = await this.pool.query(
      `SELECT
         (SELECT COUNT(*)::int FROM ${SCHEMA}.delivery_candidates
          WHERE external_id = $1 AND status NOT IN ('acknowledged','invalidated','quota_skipped')) AS candidates,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.delivery_batches
          WHERE external_id = $1 AND status NOT IN ('acknowledged','cancelled')) AS batches`,
      [externalId]
    );
    return {
      candidates: result.rows[0].candidates,
      batches: result.rows[0].batches
    };
  }

  async listBatches(externalId) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.delivery_batches WHERE external_id = $1 ORDER BY created_at, batch_id`,
      [externalId]
    );
    return result.rows.map(batchToJson);
  }

  async listCandidates(externalId) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.delivery_candidates WHERE external_id = $1 ORDER BY created_at, candidate_id`,
      [externalId]
    );
    return result.rows.map(candidateToJson);
  }

  async insertAnomaly({ externalId = null, childId = null, code, message = null, details = {}, now }) {
    const result = await this.pool.query(
      `INSERT INTO ${SCHEMA}.anomalies (external_id, child_id, code, message, details, created_at)
       VALUES ($1, $2, $3, $4, $5::jsonb, $6) RETURNING anomaly_id`,
      [externalId, childId, code, message, JSON.stringify(details || {}), now]
    );
    return { anomalyId: Number(result.rows[0].anomaly_id), code };
  }

  async listAnomalies({ externalId = null, limit = 100, offset = 0 } = {}) {
    const params = [];
    let where = '';
    if (externalId) {
      params.push(externalId);
      where = 'WHERE external_id = $1';
    }
    const rows = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.anomalies ${where}
       ORDER BY anomaly_id DESC
       LIMIT $${params.length + 1} OFFSET $${params.length + 2}`,
      [...params, limit, offset]
    );
    return rows.rows.map((row) => ({
      anomalyId: Number(row.anomaly_id),
      externalId: row.external_id,
      childId: row.child_id,
      code: row.code,
      message: row.message,
      details: json(row.details, {}),
      createdAt: row.created_at
    }));
  }

  async setCheckpoint(key, cursor, now) {
    await this.pool.query(
      `INSERT INTO ${SCHEMA}.checkpoints (checkpoint_key, cursor, updated_at)
       VALUES ($1, $2::jsonb, $3)
       ON CONFLICT (checkpoint_key) DO UPDATE SET cursor = EXCLUDED.cursor, updated_at = EXCLUDED.updated_at`,
      [key, JSON.stringify(cursor || {}), now]
    );
  }

  async getCheckpoint(key) {
    const result = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.checkpoints WHERE checkpoint_key = $1`,
      [key]
    );
    if (!result.rows[0]) return null;
    return { checkpointKey: key, cursor: json(result.rows[0].cursor, {}), updatedAt: result.rows[0].updated_at };
  }

  async metrics() {
    const result = await this.pool.query(
      `SELECT
         (SELECT COUNT(*)::int FROM ${SCHEMA}.external_copilots) AS parents,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.child_copilots) AS children,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.delivery_candidates WHERE status = 'pending') AS pending_candidates,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.delivery_candidates WHERE status = 'acknowledged') AS acknowledged_candidates,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.delivery_batches WHERE status = 'partial') AS partial_batches,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.delivery_batches WHERE status IN ('pending', 'retry')) AS retryable_batches,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.external_copilots WHERE remote_stopped_at IS NOT NULL) AS remote_stops,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.external_copilots WHERE running_announced_at IS NOT NULL) AS running_announced,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.external_copilots WHERE completed_announced_at IS NOT NULL) AS completed_announced,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.subscriptions) AS subscriptions`
    );
    return result.rows[0];
  }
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
        await client.query(`INSERT INTO ${SCHEMA}.schema_migrations (version) VALUES ($1)`, [version]);
        await client.query('COMMIT');
      } catch (error) {
        await client.query('ROLLBACK');
        throw error;
      }
    }
  } finally {
    client.release();
  }
}

module.exports = { EmailCopilotRepository, runMigrations, SCHEMA };
