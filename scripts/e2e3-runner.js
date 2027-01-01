'use strict';

const assert = require('node:assert/strict');
const { spawn, spawnSync } = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { Pool } = require('pg');
const { createMockEmailCopilot } = require('../email-copilot/src/mock-backend');
const {
  buildWorkload,
  SCHEDULER_QUANTUM_SECONDS,
  MAPS_WORKER_SLOTS,
  DEFAULT_REPORT_INTERVAL_MS
} = require('./e2e3-workload');

const ROOT = path.join(__dirname, '..');
const runId = process.env.E2E3_RUN_ID;
const logDir = process.env.E2E3_LOG_DIR;
const reportIntervalMs = DEFAULT_REPORT_INTERVAL_MS;
const reportInterval = reportIntervalMs;

if (!runId || !logDir) {
  throw new Error('E2E3_RUN_ID and E2E3_LOG_DIR are required');
}

const workload = buildWorkload(runId);
const { copilots, quotas, expectedScopes, countries } = workload;
const externalIds = copilots.map((item) => item.id);
const parentById = new Map(copilots.map((item) => [item.id, item]));
const pgUser = encodeURIComponent(process.env.TEST_PG_USER || '');
const pgPass = encodeURIComponent(process.env.TEST_PG_PASS || '');
const pgDb = encodeURIComponent(process.env.TEST_PG_DB || '');
const pgPort = process.env.TEST_PG_PORT || '';
const rabbitUser = process.env.TEST_RABBIT_USER || '';
const rabbitPass = process.env.TEST_RABBIT_PASS || '';
const rabbitPort = process.env.TEST_RABBIT_PORT || '';
const rabbitManagementPort = process.env.TEST_RABBIT_MGMT_PORT || '';
const scraperApiKey = process.env.E2E3_SCRAPER_API_KEY || 'test-key';
let mockPort = Number(process.env.E2E3_MOCK_PORT || 0);

if (!pgUser || !pgPass || !pgDb || !pgPort ||
    !rabbitUser || !rabbitPass || !rabbitPort || !rabbitManagementPort ||
    !Number.isInteger(mockPort) || mockPort < 0 || mockPort > 65535) {
  throw new Error('Missing or invalid dynamically resolved E2E3 service configuration');
}

const dbUrl = `postgres://${pgUser}:${pgPass}@127.0.0.1:${pgPort}/${pgDb}`;
const rabbitUrl = `amqp://${encodeURIComponent(rabbitUser)}:${encodeURIComponent(rabbitPass)}@127.0.0.1:${rabbitPort}`;
const db = new Pool({ connectionString: dbUrl });
const mockStateFile = path.join(logDir, 'mock-backend-state.json');
const mock = createMockEmailCopilot({
  apiKey: scraperApiKey,
  copilots: [],
  quotas,
  stateFile: mockStateFile
});
const supervisors = new Map();
const lastImported = new Map();
const knownWaitingJobs = new Map();
const reportedScopeErrors = new Set();
let previousCooldownActive = null;
let previousReportAt = null;
let previousTotalImported = null;
let reportInFlight = false;
let stopping = false;
let latestReport = null;
let reportTimer = null;
let mockServer = null;
let startedAt = new Date();

db.on('error', (error) => {
  if (!stopping) logEvent('monitor-database-pool-error', { error: redactedError(error) });
});

const QUEUE_NAMES = [
  'm07.lead.changes',
  'm08.coverage',
  'm08.dedup',
  'm08.dlq',
  'm08.extraction',
  'm08.geographic',
  'm08.membership.changes',
  'm08.membership.invalid',
  'm08.membership.m06',
  'm08.reconcile',
  'm08.retry',
  'm08.scheduler',
  'm08.search-plan',
  'm09.membership.invalid'
];

const HEALTH_URLS = [
  ['geographic-discovery', 'http://127.0.0.1:3001/health'],
  ['search-planner', 'http://127.0.0.1:3003/health'],
  ['maps-worker', 'http://127.0.0.1:3004/health'],
  ['coverage-engine', 'http://127.0.0.1:3005/health'],
  ['deduplication', 'http://127.0.0.1:3006/health'],
  ['email-extractor', 'http://127.0.0.1:3007/health'],
  ['copilot-scheduler', 'http://127.0.0.1:3008/health'],
  ['email-copilot', 'http://127.0.0.1:3009/health']
];

function writeJsonLine(file, value) {
  fs.appendFileSync(path.join(logDir, file), `${JSON.stringify(value)}\n`);
}

function logEvent(type, details = {}) {
  const event = { at: new Date().toISOString(), runId, type, ...details };
  writeJsonLine('events.jsonl', event);
  console.log(JSON.stringify(event));
}

function redactedError(error) {
  return {
    name: error?.name || 'Error',
    code: error?.code || null,
    message: String(error?.message || error).replace(
      /\b(?:Bearer\s+)[A-Za-z0-9._~+/=-]+|(?:postgres|amqp):\/\/[^\s"'`]+/gi,
      '[redacted]'
    )
  };
}

function launchService(name, file, env) {
  const service = {
    name,
    file,
    env,
    child: null,
    startedAt: null,
    restarts: 0,
    restartDelayMs: 1000,
    restartTimer: null,
    restartScheduled: false
  };

  function scheduleRestart(reason) {
    if (stopping || service.restartScheduled) return;
    service.restartScheduled = true;
    const delayMs = service.restartDelayMs;
    service.restartDelayMs = Math.min(service.restartDelayMs * 2, 60000);
    service.restarts += 1;
    logEvent('service-restart-scheduled', { service: name, delayMs, reason });
    service.restartTimer = setTimeout(start, delayMs);
  }

  function start() {
    service.restartScheduled = false;
    service.restartTimer = null;
    if (stopping) return;
    const fd = fs.openSync(path.join(logDir, `${name}.log`), 'a');
    const child = spawn(process.execPath, [file], {
      cwd: ROOT,
      env: { ...process.env, ...env },
      stdio: ['ignore', fd, fd]
    });
    fs.closeSync(fd);
    service.child = child;
    child.once('spawn', () => {
      service.startedAt = Date.now();
      logEvent('service-started', { service: name, pid: child.pid, restart: service.restarts });
    });
    child.once('error', (error) => {
      logEvent('service-spawn-error', { service: name, error: redactedError(error) });
      scheduleRestart(redactedError(error));
    });
    child.once('exit', (code, signal) => {
      if (stopping) return;
      service.restartDelayMs = service.startedAt !== null &&
        Date.now() - service.startedAt > 60000
        ? 1000
        : service.restartDelayMs;
      scheduleRestart({ code, signal });
    });
  }

  supervisors.set(name, service);
  start();
  return service;
}

async function request(url, options = {}) {
  const response = await fetch(url, {
    ...options,
    signal: AbortSignal.timeout(5000)
  });
  if (!response.ok) {
    throw new Error(`HTTP ${response.status}: ${url}`);
  }
  return response.json();
}

async function waitFor(name, condition) {
  let lastError = null;
  let nextLogAt = Date.now() + 30000;
  while (!stopping) {
    try {
      if (await condition()) {
        logEvent('wait-condition-passed', { name });
        return;
      }
    } catch (error) {
      lastError = redactedError(error);
    }
    if (Date.now() >= nextLogAt) {
      logEvent('still-waiting', { name, lastError });
      nextLogAt = Date.now() + 30000;
    }
    await sleep(2000);
  }
  throw new Error(`Interrupted while waiting for ${name}`);
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function mappingRows() {
  const result = await db.query(`
    SELECT external_id, child_id, scope_key, country_code, city, city_key,
           keyword, scheduling_group, m08_copilot_id, status, remote_paused
    FROM email_copilot.child_copilots
    WHERE external_id = ANY($1::text[])
    ORDER BY external_id, scope_key, child_id
  `, [externalIds]);
  return result.rows;
}

async function validateMappings() {
  const [rows, parentResult] = await Promise.all([
    mappingRows(),
    db.query(`
      SELECT external_id, scope_error
      FROM email_copilot.external_copilots
      WHERE external_id = ANY($1::text[])
    `, [externalIds])
  ]);
  const byParent = new Map();
  const errorsByParent = new Map(parentResult.rows.map((row) =>
    [row.external_id, row.scope_error]));
  for (const row of rows) {
    const parentRows = byParent.get(row.external_id) || [];
    parentRows.push(row);
    byParent.set(row.external_id, parentRows);
  }

  for (const id of externalIds) {
    if (errorsByParent.get(id)) {
      if (!reportedScopeErrors.has(id)) {
        reportedScopeErrors.add(id);
        logEvent('parent-scope-rejected', {
          parent: id,
          error: errorsByParent.get(id)
        });
      }
      continue;
    }
    const parentRows = byParent.get(id) || [];
    const expected = expectedScopes[id];
    if (parentRows.length !== expected.length ||
        parentRows.some((row) => !row.m08_copilot_id)) {
      return false;
    }
  }

  for (const id of externalIds) {
    if (errorsByParent.get(id)) continue;
    const parentRows = byParent.get(id);
    const actual = parentRows.map((row) => row.scope_key).sort();
    assert.deepEqual(actual, expectedScopes[id], `Unexpected geographic scopes for ${id}`);
    for (const row of parentRows) {
      const detail = await request(
        `http://127.0.0.1:3008/copilots/${encodeURIComponent(row.m08_copilot_id)}`
      );
      assert.equal(detail.country, row.country_code);
      assert.equal(detail.keyword, row.keyword);
      assert.equal(detail.completionConditions.schedulingGroup, `m09:${id}`);
    }
  }
  return true;
}

async function parentProgress() {
  const result = await db.query(`
    SELECT
      e.external_id, e.remote_status, e.completed_announced_at,
      e.remote_stopped_at, e.last_error AS parent_last_error,
      e.scope_error, c.child_id, c.scope_key, c.country_code, c.city,
      c.keyword, c.status AS m09_child_status, c.m08_copilot_id,
      m.status AS m08_status, m.completion_reason, m.completion_type,
      m.last_error AS m08_last_error,
      COALESCE((SELECT COUNT(*) FROM copilot_scheduler.copilot_business_members b
        WHERE b.copilot_id = c.m08_copilot_id AND b.status = 'active'), 0)::int AS businesses,
      COALESCE((SELECT COUNT(*) FROM copilot_scheduler.copilot_lead_members l
        WHERE l.copilot_id = c.m08_copilot_id), 0)::int AS leads,
      COALESCE((SELECT SUM(GREATEST(s.attempt_count - 1, 0))
        FROM copilot_scheduler.copilot_pipeline_stages s
        WHERE s.copilot_id = c.m08_copilot_id), 0)::int AS stage_retries,
      COALESCE((SELECT SUM(GREATEST(j.attempt_count - 1, 0))
        FROM copilot_scheduler.external_jobs j
        WHERE j.copilot_id = c.m08_copilot_id), 0)::int AS external_retries,
      COALESCE((SELECT COUNT(*) FROM copilot_scheduler.external_jobs j
        WHERE j.copilot_id = c.m08_copilot_id AND j.status = 'failed'), 0)::int AS failed_jobs,
      COALESCE((SELECT COUNT(*) FROM copilot_scheduler.copilot_pipeline_stages s
        WHERE s.copilot_id = c.m08_copilot_id AND s.status = 'failed'), 0)::int AS failed_stages,
      COALESCE((SELECT COUNT(*) FROM copilot_scheduler.anomalies a
        WHERE a.copilot_id = c.m08_copilot_id), 0)::int AS m08_anomalies,
      COALESCE((SELECT COUNT(*) FROM email_copilot.anomalies a
        WHERE a.external_id = e.external_id), 0)::int AS m09_anomalies,
      COALESCE((SELECT SUM(GREATEST(b.attempt - 1, 0))
        FROM email_copilot.delivery_batches b
        WHERE b.external_id = e.external_id), 0)::int AS delivery_retries,
      COALESCE((SELECT COUNT(*) FROM email_copilot.delivery_batches b
        WHERE b.external_id = e.external_id AND b.status = 'failed'), 0)::int AS failed_batches,
      COALESCE((SELECT COUNT(*) FROM email_copilot.delivery_candidates d
        WHERE d.external_id = e.external_id AND d.status = 'failed'), 0)::int AS failed_candidates,
      COALESCE((SELECT COUNT(*) FROM email_copilot.delivery_candidates d
        WHERE d.external_id = e.external_id AND d.status = 'pending'), 0)::int AS pending_candidates,
      COALESCE((SELECT COUNT(*) FROM email_copilot.delivery_candidates d
        WHERE d.external_id = e.external_id AND d.status = 'batched'), 0)::int AS batched_candidates,
      COALESCE((SELECT COUNT(*) FROM email_copilot.delivery_candidates d
        WHERE d.external_id = e.external_id AND d.status = 'held_partial'), 0)::int AS held_candidates,
      COALESCE((SELECT COUNT(*) FROM email_copilot.delivery_batches b
        WHERE b.external_id = e.external_id AND b.status IN ('pending','retry','partial')), 0)::int AS active_batches
    FROM email_copilot.external_copilots e
    LEFT JOIN email_copilot.child_copilots c ON c.external_id = e.external_id
    LEFT JOIN copilot_scheduler.copilots m ON m.copilot_id = c.m08_copilot_id
    WHERE e.external_id = ANY($1::text[])
    ORDER BY e.external_id, c.scope_key
  `, [externalIds]);

  const parents = new Map();
  for (const row of result.rows) {
    let parent = parents.get(row.external_id);
    if (!parent) {
      parent = {
        id: row.external_id,
        niche: parentById.get(row.external_id)?.targetAudience.searchQuery,
        remoteStatus: row.remote_status,
        completedAnnouncedAt: row.completed_announced_at,
        remoteStoppedAt: row.remote_stopped_at,
        parentError: row.parent_last_error,
        scopeError: row.scope_error,
        pendingCandidates: Number(row.pending_candidates || 0),
        batchedCandidates: Number(row.batched_candidates || 0),
        heldCandidates: Number(row.held_candidates || 0),
        activeBatches: Number(row.active_batches || 0),
        deliveryRetries: Number(row.delivery_retries || 0),
        failedBatches: Number(row.failed_batches || 0),
        failedCandidates: Number(row.failed_candidates || 0),
        m09Anomalies: Number(row.m09_anomalies || 0),
        children: []
      };
      parents.set(row.external_id, parent);
    }
    if (!row.child_id) continue;
    parent.children.push({
      childId: row.child_id,
      scope: row.scope_key,
      country: row.country_code,
      city: row.city || '',
      keyword: row.keyword,
      m09Status: row.m09_child_status,
      m08CopilotId: row.m08_copilot_id,
      m08Status: row.m08_status,
      completionReason: row.completion_reason,
      completionType: row.completion_type,
      businesses: Number(row.businesses || 0),
      leads: Number(row.leads || 0),
      retries: Number(row.stage_retries || 0) + Number(row.external_retries || 0),
      failedJobs: Number(row.failed_jobs || 0),
      failedStages: Number(row.failed_stages || 0),
      anomalies: Number(row.m08_anomalies || 0),
      errorCode: row.m08_last_error?.code || null
    });
  }

  const timestamp = Date.now();
  const elapsedSeconds = previousReportAt === null
    ? null
    : Math.max((timestamp - previousReportAt) / 1000, 0.001);
  let totalImported = 0;
  const rows = [];
  for (const item of copilots) {
    const id = item.id;
    const quota = mock.getQuotaState(id);
    totalImported += quota.imported;
    const priorImported = lastImported.get(id);
    const delta = priorImported === undefined ? null : quota.imported - priorImported;
    lastImported.set(id, quota.imported);
    const parent = parents.get(id) || {
      id,
      niche: item.targetAudience.searchQuery,
      remoteStatus: null,
      completedAnnouncedAt: null,
      remoteStoppedAt: null,
      parentError: null,
      scopeError: null,
      pendingCandidates: 0,
      batchedCandidates: 0,
      heldCandidates: 0,
      activeBatches: 0,
      deliveryRetries: 0,
      failedBatches: 0,
      failedCandidates: 0,
      m09Anomalies: 0,
      children: []
    };
    const childStatuses = parent.children.map((child) => child.m08Status);
    const allChildrenTerminal = parent.children.length > 0 &&
      childStatuses.every((status) => ['completed', 'failed', 'cancelled'].includes(status));
    const deliveryDrained = parent.pendingCandidates === 0 &&
      parent.batchedCandidates === 0 && parent.heldCandidates === 0 &&
      parent.activeBatches === 0;
    const remoteTerminal = parent.remoteStoppedAt ||
      ['completed', 'failed', 'cancelled', 'canceled', 'stopped', 'archived', 'disabled']
        .includes(String(parent.remoteStatus || '').toLowerCase());
    const remoteFailed = String(parent.remoteStatus || '').toLowerCase() === 'failed';
    const completed = Boolean(parent.completedAnnouncedAt) ||
      mock.state.complete.some((event) => String(event.id) === id);
    const failedChildren = parent.children.some((child) =>
      ['failed', 'cancelled'].includes(child.m08Status) ||
      child.failedJobs > 0 || child.failedStages > 0);
    const terminalFailure = Boolean(parent.scopeError) ||
      (allChildrenTerminal &&
        (failedChildren || parent.failedBatches > 0 || parent.failedCandidates > 0) &&
        deliveryDrained);
    const terminal = Boolean(completed || remoteTerminal || terminalFailure);
    const reasons = [...new Set(parent.children
      .map((child) => child.completionReason).filter(Boolean))];
    const failures = parent.children.flatMap((child) => {
      const entries = [];
      if (child.failedJobs || child.failedStages || child.anomalies) {
        entries.push({
          scope: child.scope,
          failedJobs: child.failedJobs,
          failedStages: child.failedStages,
          anomalies: child.anomalies,
          errorCode: child.errorCode
        });
      }
      return entries;
    });

    parent.imported = quota.imported;
    parent.quota = quota.limit;
    parent.quotaRemaining = quota.remaining;
    parent.importedDelta = delta;
    parent.importedPerMinute = delta === null || elapsedSeconds === null
      ? null
      : Number((delta * 60 / elapsedSeconds).toFixed(2));
    parent.duplicates = mock.state.leads
      .filter((batch) => String(batch.id) === id)
      .reduce((sum, batch) => sum + Number(batch.duplicates || 0), 0);
    parent.retries = parent.children.reduce((sum, child) => sum + child.retries, 0) +
      parent.deliveryRetries;
    parent.completionReasons = reasons.length ? reasons :
      (completed ? ['email-copilot-completion-announced'] : []);
    parent.failures = {
      scopeError: parent.scopeError || null,
      parentError: parent.parentError ? redactedError(parent.parentError) : null,
      deliveryAnomalies: parent.m09Anomalies,
      failedDeliveryBatches: parent.failedBatches,
      failedDeliveryCandidates: parent.failedCandidates,
      childFailures: failures
    };
    parent.state = completed || String(parent.remoteStatus || '').toLowerCase() === 'completed'
      ? 'completed'
      : (terminalFailure || remoteFailed ? 'failed' : (remoteTerminal ? 'stopped' : 'running'));
    parent.terminal = terminal;
    rows.push(parent);
  }

  const importedDelta = previousTotalImported === null
    ? null
    : totalImported - previousTotalImported;
  previousTotalImported = totalImported;
  previousReportAt = timestamp;

  return {
    parentCount: rows.length,
    terminalCount: rows.filter((row) => row.terminal).length,
    allTerminal: rows.length === copilots.length && rows.every((row) => row.terminal),
    totalImported,
    importedDelta,
    importedPerMinute: importedDelta === null || elapsedSeconds === null
      ? null
      : Number((importedDelta * 60 / elapsedSeconds).toFixed(2)),
    parents: rows
  };
}

async function outboxMetrics() {
  const result = await db.query(`
    SELECT 'deduplication.business_outbox' AS name,
      COUNT(*)::bigint AS rows,
      COUNT(*) FILTER (WHERE published_at IS NULL)::bigint AS pending,
      COALESCE(SUM(attempts), 0)::bigint AS attempts,
      pg_total_relation_size('deduplication.business_outbox'::regclass)::bigint AS bytes
    FROM deduplication.business_outbox
    UNION ALL
    SELECT 'email_extractor.lead_outbox', COUNT(*)::bigint,
      COUNT(*) FILTER (WHERE published_at IS NULL)::bigint,
      COALESCE(SUM(attempts), 0)::bigint,
      pg_total_relation_size('email_extractor.lead_outbox'::regclass)::bigint
    FROM email_extractor.lead_outbox
    UNION ALL
    SELECT 'copilot_scheduler.outbox_events', COUNT(*)::bigint,
      COUNT(*) FILTER (WHERE published_at IS NULL)::bigint,
      COALESCE(SUM(attempts), 0)::bigint,
      pg_total_relation_size('copilot_scheduler.outbox_events'::regclass)::bigint
    FROM copilot_scheduler.outbox_events
    UNION ALL
    SELECT 'copilot_scheduler.processed_messages', COUNT(*)::bigint, 0::bigint,
      0::bigint,
      pg_total_relation_size('copilot_scheduler.processed_messages'::regclass)::bigint
    FROM copilot_scheduler.processed_messages
    UNION ALL
    SELECT 'email_copilot.processed_membership_events', COUNT(*)::bigint, 0::bigint,
      0::bigint,
      pg_total_relation_size('email_copilot.processed_membership_events'::regclass)::bigint
    FROM email_copilot.processed_membership_events
    ORDER BY name
  `);
  return result.rows.map((row) => ({
    name: row.name,
    rows: Number(row.rows),
    pending: Number(row.pending),
    attempts: Number(row.attempts),
    bytes: Number(row.bytes)
  }));
}

async function resourceLeases() {
  const result = await db.query(`
    SELECT slot_key, copilot_id, owner_id, state, resources, quantum_expires_at
    FROM copilot_scheduler.scheduling_leases
    WHERE state IN ('active', 'releasing')
      AND COALESCE((resources->>'maps')::integer, 1) > 0
    ORDER BY slot_key, acquired_at
  `);
  const leases = result.rows;
  return {
    mapsSlotsConfigured: 1,
    activeMapsLeaseCount: leases.length,
    exclusiveOwnership: leases.length <= 1,
    activeLeases: leases.map((lease) => ({
      slot: lease.slot_key,
      copilotId: lease.copilot_id,
      owner: lease.owner_id,
      state: lease.state,
      quantumExpiresAt: lease.quantum_expires_at
    }))
  };
}

async function geonamesMetrics() {
  const [cooldowns, jobs, cache] = await Promise.all([
    db.query(`
      SELECT COUNT(*) FILTER (WHERE retry_at > NOW())::int AS active_cooldowns,
        MAX(retry_at) FILTER (WHERE retry_at > NOW()) AS next_retry_at,
        MAX(provider_code) FILTER (WHERE retry_at > NOW()) AS provider_code
      FROM geonames_provider_cooldowns
    `),
    db.query(`
      SELECT id, country_code, status, phase, retry_at, provider_code, updated_at
      FROM discovery_jobs
      WHERE created_at >= $1::timestamptz
        AND country_code = ANY($2::char(2)[])
      ORDER BY created_at, id
    `, [startedAt.toISOString(), countries]),
    db.query(`
      SELECT country_code, COUNT(*)::int AS jobs,
        COUNT(*) FILTER (WHERE cache_status = 'hit')::int AS cache_hits,
        COUNT(*) FILTER (WHERE cache_status = 'miss')::int AS cache_misses,
        COUNT(*) FILTER (WHERE status = 'waiting_provider')::int AS waiting_provider,
        COUNT(*) FILTER (WHERE status IN ('complete','complete_with_anomalies'))::int AS completed,
        COUNT(*) FILTER (WHERE status = 'failed')::int AS failed
      FROM discovery_jobs
      WHERE created_at >= $1::timestamptz
        AND country_code = ANY($2::char(2)[])
      GROUP BY country_code
      ORDER BY country_code
    `, [startedAt.toISOString(), countries])
  ]);
  const waitingJobs = jobs.rows.filter((row) => row.status === 'waiting_provider');
  const waitingById = new Map(waitingJobs.map((row) => [row.id, row]));
  for (const [id, previous] of knownWaitingJobs) {
    if (!waitingById.has(id)) {
      const current = jobs.rows.find((row) => row.id === id);
      logEvent('geonames-job-left-cooldown', {
        jobId: id,
        country: previous.country_code,
        status: current?.status || 'missing',
        phase: current?.phase || null
      });
    }
  }
  knownWaitingJobs.clear();
  for (const [id, row] of waitingById) knownWaitingJobs.set(id, row);

  const activeCooldowns = Number(cooldowns.rows[0].active_cooldowns || 0);
  const active = activeCooldowns > 0;
  if (previousCooldownActive !== null && previousCooldownActive !== active) {
    logEvent(active ? 'geonames-cooldown-started' : 'geonames-cooldown-cleared', {
      activeCooldowns,
      waitingProviderJobs: waitingJobs.length,
      nextRetryAt: cooldowns.rows[0].next_retry_at
    });
  }
  previousCooldownActive = active;

  return {
    activeCooldowns,
    nextRetryAt: cooldowns.rows[0].next_retry_at,
    providerCode: cooldowns.rows[0].provider_code,
    waitingProviderJobs: waitingJobs.map((row) => ({
      jobId: row.id,
      country: row.country_code,
      phase: row.phase,
      retryAt: row.retry_at,
      providerCode: row.provider_code
    })),
    jobs: jobs.rows.map((row) => ({
      jobId: row.id,
      country: row.country_code,
      status: row.status,
      phase: row.phase,
      retryAt: row.retry_at,
      providerCode: row.provider_code
    })),
    cacheReuse: cache.rows
  };
}

async function rabbitMetrics() {
  const auth = Buffer.from(`${rabbitUser}:${rabbitPass}`).toString('base64');
  const response = await fetch(
    `http://127.0.0.1:${rabbitManagementPort}/api/queues/%2F`,
    {
      headers: { authorization: `Basic ${auth}` },
      signal: AbortSignal.timeout(10000)
    }
  );
  if (!response.ok) throw new Error(`RabbitMQ management returned HTTP ${response.status}`);
  const queues = await response.json();
  const selected = queues.filter((queue) => QUEUE_NAMES.includes(queue.name));
  const byName = Object.fromEntries(selected.map((queue) => [queue.name, {
    messages: Number(queue.messages || 0),
    ready: Number(queue.messages_ready || 0),
    unacknowledged: Number(queue.messages_unacknowledged || 0),
    consumers: Number(queue.consumers || 0)
  }]));
  for (const name of QUEUE_NAMES) {
    if (!byName[name]) byName[name] = { missing: true };
  }
  return {
    totalMessages: Object.values(byName)
      .reduce((total, queue) => total + Number(queue.messages || 0), 0),
    queues: byName
  };
}

function readMemInfo() {
  try {
    const text = fs.readFileSync('/proc/meminfo', 'utf8');
    const values = Object.fromEntries([...text.matchAll(/^(\w+):\s+(\d+)\s+kB$/gm)]
      .map((match) => [match[1], Number(match[2]) * 1024]));
    return {
      swapTotalBytes: values.SwapTotal || 0,
      swapFreeBytes: values.SwapFree || 0,
      swapUsedBytes: Math.max(0, (values.SwapTotal || 0) - (values.SwapFree || 0))
    };
  } catch (error) {
    return { error: redactedError(error) };
  }
}

function dockerStats() {
  const result = spawnSync('docker', [
    'stats', '--no-stream', '--format', '{{json .}}'
  ], { cwd: ROOT, encoding: 'utf8', timeout: 15000, maxBuffer: 1000000 });
  if (result.error || result.status !== 0) {
    return { error: redactedError(result.error || new Error(result.stderr || 'docker stats failed')) };
  }
  return result.stdout.split('\n').filter(Boolean).map((line) => {
    try {
      return JSON.parse(line);
    } catch (error) {
      return { parseError: redactedError(error) };
    }
  });
}

function processStats() {
  const pids = [...supervisors.values()]
    .map((service) => service.child?.pid)
    .filter(Number.isInteger);
  if (!pids.length) return [];
  const result = spawnSync('ps', [
    '-o', 'pid=,pcpu=,rss=,vsz=', '-p', pids.join(',')
  ], { encoding: 'utf8', timeout: 5000 });
  if (result.error || result.status !== 0) {
    return [{ error: redactedError(result.error || new Error(result.stderr || 'ps failed')) }];
  }
  return result.stdout.trim().split('\n').filter(Boolean).map((line) => {
    const [pid, cpuPercent, rssKb, virtualKb] = line.trim().split(/\s+/);
    return {
      pid: Number(pid),
      cpuPercent: Number(cpuPercent),
      rssBytes: Number(rssKb) * 1024,
      virtualBytes: Number(virtualKb) * 1024
    };
  });
}

function hostMetrics() {
  let disk = null;
  try {
    const stats = fs.statfsSync(ROOT);
    const blockSize = Number(stats.bsize);
    const total = Number(stats.blocks) * blockSize;
    const available = Number(stats.bavail) * blockSize;
    disk = {
      totalBytes: total,
      availableBytes: available,
      usedBytes: total - Number(stats.bfree) * blockSize,
      usedPercent: total ? Number(((total - available) * 100 / total).toFixed(2)) : null
    };
  } catch (error) {
    disk = { error: redactedError(error) };
  }
  return {
    loadAverage: os.loadavg(),
    cpuCount: os.cpus().length,
    memory: { totalBytes: os.totalmem(), freeBytes: os.freemem() },
    swap: readMemInfo(),
    disk,
    dockerContainers: dockerStats(),
    hostServices: processStats()
  };
}

async function healthMetrics() {
  const results = await Promise.all(HEALTH_URLS.map(async ([name, url]) => {
    try {
      const value = await request(url);
      return { name, ok: value.status === 'ok', service: value.service || null };
    } catch (error) {
      return { name, ok: false, error: redactedError(error) };
    }
  }));
  return results;
}

function outboxGrowth(current) {
  const previous = latestReport?.outboxes || [];
  const previousByName = new Map(previous.map((item) => [item.name, item]));
  return current.map((item) => {
    const prior = previousByName.get(item.name);
    return {
      ...item,
      rowsDelta: prior ? item.rows - prior.rows : null,
      pendingDelta: prior ? item.pending - prior.pending : null,
      bytesDelta: prior ? item.bytes - prior.bytes : null
    };
  });
}

async function captureSection(name, operation, errors) {
  try {
    return await operation();
  } catch (error) {
    const detail = { section: name, error: redactedError(error) };
    errors.push(detail);
    console.error(`[MONITOR ERROR] ${JSON.stringify(detail)}`);
    return null;
  }
}

async function writeReport() {
  if (reportInFlight) return latestReport;
  reportInFlight = true;
  const errors = [];
  const at = new Date().toISOString();
  try {
    const progress = await captureSection('copilot-progress', parentProgress, errors);
    const outboxes = await captureSection('outboxes', outboxMetrics, errors);
    const geonames = await captureSection('geonames', geonamesMetrics, errors);
    const rabbit = await captureSection('rabbitmq', rabbitMetrics, errors);
    const leases = await captureSection('maps-leases', resourceLeases, errors);
    const health = await captureSection('service-health', healthMetrics, errors);
    const resources = hostMetrics();
    const report = {
      at,
      runId,
      elapsedSeconds: Number(((Date.now() - startedAt.getTime()) / 1000).toFixed(1)),
      workload: {
        parents: copilots.length,
        scopes: workload.validation.scopeCount,
        quotas: workload.validation.quotaCounts
      },
      progress,
      outboxes: outboxes ? outboxGrowth(outboxes) : null,
      geonames,
      rabbitmq: rabbit,
      mapsOwnership: leases,
      serviceHealth: health,
      resources,
      monitorErrors: errors
    };
    latestReport = report;
    writeJsonLine('reports.jsonl', report);
    const temporary = path.join(logDir, 'latest-report.json.tmp');
    fs.writeFileSync(temporary, `${JSON.stringify(report, null, 2)}\n`);
    fs.renameSync(temporary, path.join(logDir, 'latest-report.json'));
    if (progress) {
      console.log(
        `[REPORT] ${at} terminal=${progress.terminalCount}/${progress.parentCount}` +
        ` imported=${progress.totalImported}/${Object.values(quotas).reduce((a, b) => a + b, 0)}` +
        ` rate=${progress.importedPerMinute ?? 'warming'} leads/min` +
        ` rabbit=${rabbit?.totalMessages ?? 'unknown'}`
      );
      for (const parent of progress.parents) {
        const childProgress = parent.children.map((child) => ({
          scope: child.scope,
          status: child.m08Status || child.m09Status || 'mapping',
          businesses: child.businesses,
          leads: child.leads
        }));
        console.log(JSON.stringify({
          parent: parent.id,
          niche: parent.niche,
          state: parent.state,
          imported: parent.imported,
          quota: parent.quota,
          importedPerMinute: parent.importedPerMinute,
          retries: parent.retries,
          completionReasons: parent.completionReasons,
          failures: parent.failures,
          children: childProgress
        }));
      }
    }
    if (leases && !leases.exclusiveOwnership) {
      logEvent('maps-exclusive-ownership-violation', leases);
    }
    if (errors.length) {
      logEvent('monitor-errors', { errors });
    }
    return report;
  } finally {
    reportInFlight = false;
  }
}

async function maybeReport() {
  if (stopping || reportInFlight) return;
  await writeReport();
}

async function cleanup() {
  stopping = true;
  if (reportTimer) clearInterval(reportTimer);
  for (const service of supervisors.values()) {
    if (service.restartTimer) clearTimeout(service.restartTimer);
    const child = service.child;
    if (child && child.exitCode === null && child.signalCode === null) {
      child.kill('SIGTERM');
    }
  }
  await Promise.all([...supervisors.values()].map(async (service) => {
    const child = service.child;
    if (!child || child.exitCode !== null || child.signalCode !== null) return;
    await Promise.race([
      new Promise((resolve) => child.once('exit', resolve)),
      sleep(5000)
    ]);
    if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
  }));
  if (mockServer) {
    mockServer.closeAllConnections?.();
    await new Promise((resolve) => mockServer.close(resolve));
  }
  await db.end();
  logEvent('runner-stopped', { latestReportAt: latestReport?.at || null });
}

async function main() {
  console.log(`[E2E3] run=${runId} logs=${logDir}`);
  console.log(JSON.stringify({
    workload: workload.validation,
    countries,
    runId,
    quantumSeconds: SCHEDULER_QUANTUM_SECONDS,
    mapsWorkerSlots: MAPS_WORKER_SLOTS,
    reportIntervalMs
  }));

  for (const [name, url] of HEALTH_URLS.slice(0, 6)) {
    await waitFor(`${name} health`, async () => (await request(url)).status === 'ok');
  }

  mock.setCopilots(copilots);
  mockServer = await mock.listen(mockPort);
  mockPort = mockServer.address().port;
  startedAt = new Date();
  const m08 = launchService('m08', 'copilot-scheduler/src/server.js', {
    DATABASE_URL: dbUrl,
    COPILOT_SCHEDULER_HOST: '127.0.0.1',
    COPILOT_SCHEDULER_PORT: '3008',
    RABBITMQ_URL: rabbitUrl,
    GEOGRAPHIC_DISCOVERY_URL: 'http://127.0.0.1:3001',
    SEARCH_PLANNER_URL: 'http://127.0.0.1:3003',
    MAPS_WORKER_URL: 'http://127.0.0.1:3004',
    COVERAGE_ENGINE_URL: 'http://127.0.0.1:3005',
    DEDUPLICATION_URL: 'http://127.0.0.1:3006',
    EMAIL_EXTRACTOR_URL: 'http://127.0.0.1:3007',
    COPILOT_SCHEDULER_QUANTUM_SECONDS: String(SCHEDULER_QUANTUM_SECONDS),
    COPILOT_SCHEDULER_MAPS_WORKER_SLOTS: String(MAPS_WORKER_SLOTS),
    COPILOT_SCHEDULER_EXTRACTION_WORKER_CAPACITY: '20'
  });
  await waitFor('M08 healthy', async () =>
    (await request('http://127.0.0.1:3008/health')).status === 'ok');

  launchService('m09', 'email-copilot/src/server.js', {
    DATABASE_URL: dbUrl,
    RABBITMQ_URL: rabbitUrl,
    EMAIL_COPILOT_ENABLED: 'true',
    EMAIL_COPILOT_HOST: '127.0.0.1',
    EMAIL_COPILOT_PORT: '3009',
    EMAIL_COPILOT_BASE_URL: `http://127.0.0.1:${mockPort}`,
    SCRAPER_API_KEY: scraperApiKey,
    COPILOT_SCHEDULER_URL: 'http://127.0.0.1:3008',
    EMAIL_EXTRACTOR_URL: 'http://127.0.0.1:3007',
    EMAIL_COPILOT_POLL_INTERVAL_MS: '5000',
    EMAIL_COPILOT_STATUS_POLL_INTERVAL_MS: '5000'
  });
  await waitFor('M09 healthy', async () =>
    (await request('http://127.0.0.1:3009/health')).status === 'ok');

  await maybeReport();
  reportTimer = setInterval(() => {
    maybeReport().catch((error) =>
      logEvent('periodic-report-error', { error: redactedError(error) }));
  }, reportInterval);

  await waitFor('all 20 parents and expected geographic scopes mapped', validateMappings);
  logEvent('workload-mapped', {
    parents: copilots.length,
    scopes: workload.validation.scopeCount,
    countries
  });

  while (!stopping) {
    const report = await maybeReport();
    if (report?.progress?.allTerminal) {
      const failed = report.progress.parents.filter((parent) => parent.state === 'failed');
      const stopped = report.progress.parents.filter((parent) => parent.state === 'stopped');
      const finalReport = {
        ...report,
        finishedAt: new Date().toISOString(),
        failedParents: failed.map((parent) => ({
          id: parent.id,
          niche: parent.niche,
          failures: parent.failures
        }))
      };
      fs.writeFileSync(
        path.join(logDir, 'final-report.json'),
        `${JSON.stringify(finalReport, null, 2)}\n`
      );
      logEvent('all-copilots-terminal', {
        completed: report.progress.parentCount - failed.length - stopped.length,
        failed: failed.length,
        stopped: stopped.length
      });
      if (failed.length) process.exitCode = 1;
      return;
    }
    await sleep(reportInterval);
  }

  logEvent('runner-interrupted-before-terminal-state', {
    terminal: latestReport?.progress?.terminalCount ?? 0,
    total: copilots.length
  });
  process.exitCode = 2;
}

process.on('SIGINT', () => { stopping = true; });
process.on('SIGTERM', () => { stopping = true; });

main()
  .catch((error) => {
    logEvent('runner-failed', { error: redactedError(error) });
    process.exitCode = 1;
  })
  .finally(cleanup);
