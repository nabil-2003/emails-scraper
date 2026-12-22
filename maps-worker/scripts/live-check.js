'use strict';

const { spawnSync } = require('node:child_process');
const path = require('node:path');
const { Pool } = require('pg');

const plannerUrl = process.env.SEARCH_PLANNER_URL || 'http://127.0.0.1:3003';
const workerUrl = process.env.MAPS_WORKER_URL || 'http://127.0.0.1:3004';
const projectRoot = path.resolve(__dirname, '../..');
const cases = [
  { country: 'Morocco', city: 'Casablanca', keyword: 'Dentists' },
  { country: 'Netherlands', city: 'Amsterdam', keyword: 'Gardening' },
  { country: 'Turkey', city: 'Istanbul', keyword: 'Plumbing' }
];
const missing = ['DATABASE_URL'].filter((name) => !process.env[name]);

if (missing.length) {
  console.error(JSON.stringify({
    status: 'blocked',
    reason: 'Live Maps Worker tests require DATABASE_URL for persisted execution metrics.',
    missing
  }, null, 2));
  process.exit(2);
}

async function request(base, route, options) {
  const response = await fetch(`${base}${route}`, options);
  let body;
  try {
    body = await response.json();
  } catch {
    body = null;
  }
  return { statusCode: response.status, body };
}

async function requireOk(base, route, options) {
  const response = await request(base, route, options);
  if (response.statusCode < 200 || response.statusCode >= 300) {
    throw new Error(`${response.statusCode} ${JSON.stringify(response.body)}`);
  }
  return response.body;
}

async function postJson(base, route, body) {
  return requireOk(base, route, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(body)
  });
}

async function waitForPlan(planId) {
  const deadline = Date.now() + 5 * 60 * 1000;
  while (Date.now() < deadline) {
    const plan = await requireOk(plannerUrl, `/plans/${planId}`);
    if (['complete', 'failed', 'needs_resolution'].includes(plan.status)) return plan;
    await sleep(500);
  }
  throw new Error(`Timed out waiting for Search Planner plan ${planId}`);
}

async function waitForWorkerFinish(planId, timeoutMs) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const status = await requireOk(workerUrl, '/worker/status');
    const relevant = !status.planId || status.planId === planId;
    if (relevant && !status.active &&
        ['idle', 'blocked', 'failed', 'interrupted'].includes(status.status)) {
      return status;
    }
    await sleep(500);
  }
  throw new Error(`Timed out waiting for Maps Worker plan ${planId}`);
}

async function readExecution(pool, jobId) {
  const result = await pool.query(
    `SELECT execution_id, status, businesses_discovered, duplicate_listings,
            scroll_iterations, restart_count
     FROM maps_worker.executions WHERE search_job_id = $1`,
    [jobId]
  );
  return result.rows[0] || null;
}

async function waitForExecution(pool, jobId, timeoutMs, predicate) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const execution = await readExecution(pool, jobId);
    if (execution && predicate(execution)) return execution;
    await sleep(250);
  }
  return readExecution(pool, jobId);
}

async function runDockerRestart() {
  const result = spawnSync(
    'docker',
    ['compose', 'restart', '--timeout', '5', 'maps-worker'],
    { cwd: projectRoot, encoding: 'utf8' }
  );
  if (result.error || result.status !== 0) {
    throw new Error(
      `Could not restart Maps Worker for recovery verification: ` +
      `${result.error?.message || result.stderr || `exit ${result.status}`}`
    );
  }
}

async function waitForHealth() {
  const deadline = Date.now() + 60000;
  let lastError = null;
  while (Date.now() < deadline) {
    try {
      const response = await request(workerUrl, '/health');
      if (response.statusCode === 200 && response.body?.status === 'ok') return;
    } catch (error) {
      lastError = error;
    }
    await sleep(500);
  }
  throw new Error(
    `Maps Worker did not become healthy after restart${lastError ? `: ${lastError.message}` : ''}`
  );
}

async function testLeaseRenewal(pool) {
  const testPlan = await postJson(plannerUrl, '/plans', {
    country: 'Netherlands',
    city: 'Amsterdam',
    keywords: [`M04 lease verification ${Date.now()}`]
  });
  let jobId = null;
  try {
    const plan = await waitForPlan(testPlan.planId);
    if (plan.status !== 'complete') throw new Error('Could not prepare lease-verification plan');
    const jobs = await requireOk(
      plannerUrl,
      `/plans/${testPlan.planId}/jobs?limit=1&offset=0`
    );
    jobId = jobs.jobs[0]?.jobId;
    if (!jobId) throw new Error('Lease-verification plan did not generate a job');
    const workerId = `maps-lease-test-${process.pid}`;
    const claim = await postJson(
      plannerUrl,
      `/plans/${testPlan.planId}/jobs/claim`,
      { workerId, limit: 1 }
    );
    const wrongOwner = await request(
      plannerUrl,
      `/jobs/${jobId}/lease/renew`,
      {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ workerId: `${workerId}-wrong` })
      }
    );
    if (wrongOwner.statusCode !== 409) {
      throw new Error('Search Planner accepted lease renewal from a different owner');
    }
    const renewed = await postJson(
      plannerUrl,
      `/jobs/${jobId}/lease/renew`,
      { workerId }
    );
    const priorExpiry = new Date(claim.jobs[0].leaseExpiresAt);
    if (new Date(renewed.leaseExpiresAt) <= priorExpiry) {
      throw new Error('Search Planner lease expiry did not advance');
    }
    await postJson(plannerUrl, `/jobs/${jobId}/result`, {
      workerId,
      status: 'failed',
      result: {
        execution: 'lease-renewal-verification-only',
        mapsSearchPerformed: false
      }
    });
    return {
      workerId,
      leaseSeconds: renewed.leaseSeconds,
      ownerRenewalSucceeded: true,
      wrongOwnerRejected: true,
      mapsSearchPerformedForFixture: false
    };
  } finally {
    await pool.query(
      'DELETE FROM search_planner.search_plans WHERE plan_id = $1',
      [testPlan.planId]
    );
  }
}

async function main() {
  const pool = new Pool({ connectionString: process.env.DATABASE_URL });
  try {
    const plannerHealth = await requireOk(plannerUrl, '/health');
    const workerHealth = await requireOk(workerUrl, '/health');
    if (plannerHealth.status !== 'ok' || workerHealth.status !== 'ok') {
      throw new Error('Search Planner and Maps Worker must both be healthy');
    }
    const workerConfig = await pool.query(
      `SELECT current_setting('server_version') AS postgres_version`
    );
    const timeoutMs = Number(process.env.MAPS_LIVE_TEST_TIMEOUT_MS || 15 * 60 * 1000);
    const results = [];
    let restartResult = { attempted: false, recovered: false, reason: 'not_applicable' };

    for (const [index, testCase] of cases.entries()) {
      const requestStartedAt = Date.now();
      const created = await postJson(plannerUrl, '/plans', {
        country: testCase.country,
        city: testCase.city,
        keywords: [testCase.keyword]
      });
      const plan = await waitForPlan(created.planId);
      if (plan.status !== 'complete') {
        throw new Error(`${testCase.city} Search Planner plan ended ${plan.status}`);
      }
      const jobsPage = await requireOk(
        plannerUrl,
        `/plans/${created.planId}/jobs?limit=2&offset=0`
      );
      const job = jobsPage.jobs.find((candidate) => candidate.keyword === testCase.keyword);
      if (!job) throw new Error(`No ${testCase.keyword} job was generated for ${testCase.city}`);
      if (job.searchScope !== 'whole_city') {
        throw new Error(`Expected a whole-city job, received ${job.searchScope}`);
      }

      let existingExecution = await readExecution(pool, job.jobId);
      let workerStatus;
      let executedThisRun = false;
      if (index === 0 && existingExecution?.restart_count > 0) {
        restartResult = {
          attempted: true,
          recovered: false,
          reason: 'previous_mid_search_restart_detected'
        };
      }
      if (job.status === 'succeeded' && existingExecution) {
        workerStatus = await requireOk(workerUrl, '/worker/status');
      } else {
        workerStatus = await requireOk(workerUrl, '/worker/status');
        if (workerStatus.active) {
          workerStatus = await waitForWorkerFinish(workerStatus.planId, timeoutMs);
        }
        existingExecution = await readExecution(pool, job.jobId);
        const terminalExecution = existingExecution &&
          ['complete', 'blocked'].includes(existingExecution.status);
        if (!terminalExecution) {
          executedThisRun = true;
          await postJson(workerUrl, '/worker/start', { planId: created.planId });

          if (index === 0) {
            const active = await waitForExecution(
              pool,
              job.jobId,
              Math.min(timeoutMs, 30000),
              (execution) => execution.status === 'running'
            );
            if (active?.status === 'running') {
              const firstBusiness = await waitForExecution(
                pool,
                job.jobId,
                Math.min(timeoutMs, 30000),
                (execution) => execution.businesses_discovered > 0 ||
                  !['running'].includes(execution.status)
              );
              if (firstBusiness?.status === 'running' &&
                  firstBusiness.businesses_discovered > 0) {
                await runDockerRestart();
                restartResult = { attempted: true, recovered: false, reason: 'restart_triggered_mid_search' };
                await waitForHealth();
              } else {
                restartResult = {
                  attempted: false,
                  recovered: false,
                  reason: firstBusiness?.status === 'blocked'
                    ? 'provider_blocked_before_restart'
                    : 'search_ended_before_restart_window'
                };
              }
            } else {
              restartResult = {
                attempted: false,
                recovered: false,
                reason: active?.status || 'no_execution_started'
              };
            }
          }
          workerStatus = await waitForWorkerFinish(created.planId, timeoutMs);
          existingExecution = await readExecution(pool, job.jobId);
        }
      }

      if (!existingExecution) {
        throw new Error(`No persisted execution found for ${testCase.city}`);
      }
      if (restartResult.attempted && index === 0) {
        restartResult.recovered = existingExecution.restart_count > 0 &&
          ['complete', 'partial', 'blocked', 'failed'].includes(existingExecution.status);
      }
      const execution = await requireOk(
        workerUrl,
        `/executions/${existingExecution.execution_id}`
      );
      const businessesPage = await requireOk(
        workerUrl,
        `/executions/${existingExecution.execution_id}/businesses?limit=1000&offset=0`
      );
      const counts = await pool.query(
        `SELECT
           COUNT(*)::int AS unique_businesses,
           COUNT(*) FILTER (WHERE website IS NOT NULL)::int AS with_website,
           COUNT(*) FILTER (WHERE phone_number IS NOT NULL)::int AS with_phone
         FROM maps_worker.businesses WHERE execution_id = $1`,
        [existingExecution.execution_id]
      );
      const finalJob = await requireOk(
        plannerUrl,
        `/plans/${created.planId}/jobs?limit=1&offset=0`
      );
      results.push({
        country: testCase.country,
        city: testCase.city,
        query: job.searchQuery,
        planId: created.planId,
        searchJobId: job.jobId,
        executionId: existingExecution.execution_id,
        executedThisRun,
        searchJobStatus: finalJob.jobs[0]?.status || job.status,
        workerStatus: workerStatus.status,
        totalUniqueBusinesses: counts.rows[0].unique_businesses,
        businessesWithWebsite: counts.rows[0].with_website,
        businessesWithPhone: counts.rows[0].with_phone,
        duplicateListings: execution.duplicateListings,
        scrollIterations: execution.scrollIterations,
        executionDurationMs: execution.finishedAt
          ? new Date(execution.finishedAt) - new Date(execution.startedAt)
          : Date.now() - new Date(execution.startedAt),
        lastAttemptDurationMs: execution.finishedAt && execution.lastStartedAt
          ? new Date(execution.finishedAt) - new Date(execution.lastStartedAt)
          : null,
        attemptCount: execution.attemptCount,
        terminationReason: execution.terminationReason,
        completenessUncertain: execution.completenessUncertain,
        providerRestriction: execution.providerRestriction,
        errors: execution.error,
        businessesApiTotal: businessesPage.total,
        firstBusinesses: businessesPage.businesses.slice(0, 5).map((business) => ({
          companyName: business.companyName,
          placeId: business.placeId,
          googleMapsUrl: business.googleMapsUrl,
          website: business.website,
          phoneNumber: business.phoneNumber
        })),
        idempotentSearchPlan: created.idempotent,
        requestDurationMs: Date.now() - requestStartedAt
      });

      if (execution.providerRestriction) break;
    }

    const leaseRenewal = await testLeaseRenewal(pool);
    const allSearchesComplete = results.length === cases.length &&
      results.every((search) =>
        search.searchJobStatus === 'succeeded' && !search.completenessUncertain
      );
    const providerBlocked = results.some((search) => search.providerRestriction);
    console.log(JSON.stringify({
      status: allSearchesComplete
        ? 'passed'
        : providerBlocked
          ? 'blocked_by_provider_restriction'
          : 'incomplete_searches',
      provider: 'persisted results originate from real Google Maps UI in headless Chromium; Search Planner REST API and PostgreSQL are real',
      postgresVersion: workerConfig.rows[0].postgres_version,
      searches: results,
      browserRestartRecovery: restartResult,
      leaseRenewal,
      unattemptedSearches: cases.slice(results.length).map(({ city, keyword }) => ({
        city,
        keyword,
        reason: 'A provider restriction paused live searches; no attempt was made to bypass it.'
      })),
      note: 'Business results are actual Google Maps UI observations; no website crawling or email extraction was performed.'
    }, null, 2));
  } finally {
    await pool.end();
  }
}

function sleep(milliseconds) {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}

main().catch((error) => {
  console.error(JSON.stringify({
    status: 'failed',
    message: error.message,
    stack: error.stack
  }, null, 2));
  process.exitCode = 1;
});
