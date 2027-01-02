'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { Pool } = require('pg');
const { CopilotSchedulerRepository, runMigrations } = require('../src/repository');
const { runMigrations: migrateM04 } = require('../../maps-worker/src/repository');
const { migrate: migrateM05 } = require('../../coverage-engine/src/service');
const { runMigrations: migrateM07 } = require('../../email-extractor/src/repository');
const { createTestService, createFixedClock, testConfig } = require('./helpers');

test('real PostgreSQL accounts parent active time only, fences admission and completes below quota', {
  skip: !process.env.TEST_DATABASE_URL && 'TEST_DATABASE_URL is required'
}, async () => {
  const pool = new Pool({ connectionString: process.env.TEST_DATABASE_URL, max: 6 });
  const repo = new CopilotSchedulerRepository(pool);
  const suffix = randomUUID();
  const parent = `r07-parent-${suffix}`;
  const ids = [`r07-a-${suffix}`, `r07-b-${suffix}`];
  const t0 = new Date('2027-01-01T00:00:00.000Z');
  const at = (minutes) => new Date(t0.getTime() + minutes * 60000);
  const ownerId = `r07-owner-${suffix}`;
  const extractionJobId = randomUUID();
  const websiteTaskId = randomUUID();
  const planId = randomUUID();
  const executionId = randomUUID();
  const detailTaskId = randomUUID();
  const budgetMs = 30 * 60000;
  const args = (now, owner = ownerId) => ({ now, ownerId: owner, budgetMs,
    maxGapMs: 11 * 60000 });
  try {
    await migrateM04(pool); await migrateM05(pool); await migrateM07(pool); await runMigrations(pool);
    for (const copilotId of ids) {
      await repo.createCopilot({ copilotId, country: 'MA', keyword: 'dentist',
        completionConditions: { schedulingGroup: parent }, now: t0 });
    }
    assert.deepEqual(await repo.listActiveScrapeGroups(t0), [],
      'queued status alone must not count as active scraping');
    await pool.query(`INSERT INTO maps_worker.executions
      (execution_id, plan_id, search_job_id, search_query, worker_id, lease_seconds,
       lease_expires_at, claimed_job)
      VALUES ($1, $2, $3, 'dentist', 'r07-fixture', 120, $4, '{}')`,
    [executionId, planId, randomUUID(), at(1)]);
    await pool.query(`INSERT INTO maps_worker.worker_state
      (singleton, status, plan_id, worker_id, current_execution_id)
      VALUES (TRUE, 'running', $1, 'r07-fixture', $2)
      ON CONFLICT (singleton) DO UPDATE SET status='running', plan_id=$1,
        worker_id='r07-fixture', current_execution_id=$2`, [planId, executionId]);
    await pool.query(`INSERT INTO copilot_scheduler.external_jobs
      (copilot_id, stage, kind, external_id, request_key, status, request_payload)
      VALUES ($1, 'coverage', 'm04.execution', $2, $3, 'running', $4::jsonb)`,
    [ids[1], executionId, `r07-m04-${suffix}`, JSON.stringify({ planId })]);
    assert.deepEqual(await repo.listActiveScrapeGroups(t0), [parent],
      'leased Maps discovery is attributed to the parent');
    await pool.query(`UPDATE maps_worker.worker_state SET status='idle', plan_id=NULL,
      current_execution_id=NULL WHERE singleton=TRUE`);
    await pool.query(`INSERT INTO maps_worker.detail_tasks
      (task_id, identity_key, company_name, google_maps_url, status, lease_expires_at)
      VALUES ($1, $2, 'Fixture', $3, 'running', $4)`,
    [detailTaskId, `r07-${suffix}`, `https://maps.example/${suffix}`, at(1)]);
    await pool.query(`INSERT INTO maps_worker.detail_task_members
      (task_id, business_id, execution_id, search_job_id, plan_id)
      VALUES ($1, $2, $3, $4, $5)`,
    [detailTaskId, randomUUID(), executionId, randomUUID(), planId]);
    assert.deepEqual(await repo.listActiveScrapeGroups(t0), [parent],
      'leased detail enrichment shares the parent clock');
    await pool.query(`UPDATE maps_worker.detail_tasks SET status='website_found'
      WHERE task_id=$1`, [detailTaskId]);
    await pool.query(`INSERT INTO email_extractor.jobs
      (job_id, mode, batch_size, status) VALUES ($1, 'incremental', 10, 'running')`,
    [extractionJobId]);
    await pool.query(`INSERT INTO email_extractor.website_tasks
      (task_id, job_id, website_id, normalized_url, hostname, status, lease_expires_at)
      VALUES ($1, $2, $3, $4, 'example.org', 'running', $5)`,
    [websiteTaskId, extractionJobId, websiteTaskId, `https://r07-${suffix}.example/`, at(1)]);
    await pool.query(`INSERT INTO copilot_scheduler.external_jobs
      (copilot_id, stage, kind, external_id, request_key, status)
      VALUES ($1, 'extraction', 'm07.extraction_job', $2, $3, 'running')`,
    [ids[0], extractionJobId, `r07-${suffix}`]);
    assert.deepEqual(await repo.listActiveScrapeGroups(t0), [parent],
      'leased website activity is attributed to its parent');
    assert.deepEqual(await repo.listActiveScrapeGroups(at(2)), [],
      'expired worker lease does not count as active scraping');
    await pool.query(`UPDATE email_extractor.website_tasks SET status='completed'
      WHERE task_id=$1`, [websiteTaskId]);
    await pool.query(`UPDATE email_extractor.jobs SET status='completed'
      WHERE job_id=$1`, [extractionJobId]);
    await repo.observeActiveScrapeGroups([parent, parent], args(at(0)));
    assert.equal((await repo.observeActiveScrapeGroups([parent, parent], args(at(10))))[0].consumedMs,
      10 * 60000, 'concurrent children count as one active interval');
    assert.equal((await repo.observeActiveScrapeGroups([parent], args(at(10))))[0].consumedMs,
      10 * 60000, 'duplicate activity at the same timestamp is free');
    await repo.observeActiveScrapeGroups([], args(at(40)));
    assert.equal((await repo.observeActiveScrapeGroups([parent], args(at(40))))[0].consumedMs,
      10 * 60000, 'paused or waiting time is excluded');
    assert.equal((await repo.observeActiveScrapeGroups([parent], args(at(50))))[0].consumedMs,
      20 * 60000);
    assert.equal((await repo.observeActiveScrapeGroups([parent], args(at(60), 'restart-owner')))[0].consumedMs,
      20 * 60000, 'restart must not charge offline time');
    const final = await repo.observeActiveScrapeGroups([parent], args(at(70), 'restart-owner'));
    assert.equal(final[0].consumedMs, budgetMs);
    assert.ok(final[0].exhaustedAt);
    assert.equal((await repo.listDueScrapeBudgetCompletions(at(70))).length, 2);
    assert.equal(await repo.acquireLease({ leaseId: randomUUID(), slotKey: 'maps',
      copilotId: ids[0], ownerId, leaseMs: 30000, quantumMs: 600000, now: at(70) }), null,
    'exhausted budget fences admission transactionally');

    const clock = createFixedClock(at(70));
    const service = createTestService({ repository: repo, clock,
      config: testConfig({ ownerId, activeScrapeBudgetMs: budgetMs }) }).service;
    await service.tick({ now: at(70), reason: 'r07-budget-exhausted' });
    for (const copilotId of ids) {
      const current = await repo.getCopilot(copilotId);
      assert.equal(current.status, 'completed');
      assert.equal(current.completionReason, 'time_budget_exhausted');
      assert.equal(current.completionType, 'natural');
      assert.equal(await repo.getActiveLeaseForCopilot(copilotId), null);
    }
  } finally {
    await pool.query(`DELETE FROM maps_worker.detail_tasks WHERE task_id=$1`, [detailTaskId]);
    await pool.query(`DELETE FROM maps_worker.executions WHERE execution_id=$1`, [executionId]);
    for (const copilotId of ids) await repo.deleteCopilot(copilotId);
    await pool.query(`DELETE FROM email_extractor.jobs WHERE job_id=$1`, [extractionJobId]);
    await pool.query(`DELETE FROM copilot_scheduler.parent_scrape_budgets
      WHERE scheduling_group=$1`, [parent]);
    await pool.query(`DELETE FROM copilot_scheduler.scheduler_leader
      WHERE name='copilot-scheduler' AND owner_id=$1`, [ownerId]);
    await pool.end();
  }
});
