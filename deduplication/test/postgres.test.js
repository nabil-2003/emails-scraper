'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { Pool } = require('pg');
const { randomUUID, randomBytes } = require('node:crypto');
const { DeduplicationRepository, runMigrations } = require('../src/repository');
const { createDeduplicationService, normalizeSourceRow } = require('../src/service');
const { createApp } = require('../src/app');
const { DEFAULT_THRESHOLDS } = require('../src/matching');

const skip = !process.env.DATABASE_URL;
const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
// Synthetic Google-Maps-shaped Place IDs in an unused 128-bit space so tests can never
// collide with real persisted observations.
const syntheticPlaceId = () => `0x${randomBytes(8).toString('hex')}:0x${randomBytes(8).toString('hex')}`;

class Fixture {
  constructor(pool, label) {
    this.pool = pool;
    this.label = label;
    this.planId = randomUUID();
    this.coverageId = randomUUID();
    this.city = `Test City ${label} ${randomUUID().slice(0, 8)}`;
    this.executions = [];
    this.jobIds = [];
    this.execution = null;
  }

  async setup() {
    await this.pool.query(
      `INSERT INTO search_planner.search_plans
        (plan_id, request_hash, country_code, country_input, country_name, keywords, city_input, city_key, status)
       VALUES ($1, $2, 'US', 'United States', 'United States', '["Dentistry"]'::jsonb, $3, $4, 'complete')`,
      [this.planId, `test-plan-${this.planId}`, this.city, this.city.toLowerCase()]
    );
    await this.pool.query(
      `INSERT INTO coverage_engine.sessions
        (coverage_id, request_hash, country, city, keywords, city_data, status)
       VALUES ($1, $2, 'United States', $3, '["Dentistry"]'::jsonb, $4::jsonb, 'converged')`,
      [this.coverageId, `test-coverage-${this.coverageId}`, this.city, JSON.stringify({ plans: { Dentistry: this.planId } })]
    );
    await this.addExecution();
  }

  async addExecution() {
    const executionId = randomUUID();
    const searchJobId = randomUUID();
    this.executions.push(executionId);
    await this.pool.query(
      `INSERT INTO maps_worker.executions
        (execution_id, plan_id, search_job_id, search_query, status, termination_reason,
         completeness_uncertain, businesses_discovered, worker_id, lease_seconds, claimed_job,
         started_at, finished_at)
       VALUES ($1, $2, $3, $4, 'complete', 'explicit_end_of_results', FALSE, 0, 'test-worker', 120,
         '{}'::jsonb, NOW(), NOW())`,
      [executionId, this.planId, searchJobId, `Dentistry in ${this.city}`]
    );
    const execution = { executionId, searchJobId };
    if (!this.execution) this.execution = execution;
    return execution;
  }

  async addObservation(data = {}) {
    const execution = data.executionId
      ? { executionId: data.executionId, searchJobId: data.searchJobId }
      : this.execution;
    const businessId = randomUUID();
    const listingId = data.listingId || data.placeId || `listing-${randomUUID()}`;
    await this.pool.query(
      `INSERT INTO maps_worker.businesses
        (business_id, execution_id, search_job_id, listing_id, place_id, company_name, google_maps_url,
         website, phone_number, address, business_category, latitude, longitude, source_query,
         extracted_at, raw_details)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16::jsonb)`,
      [
        businessId,
        execution.executionId,
        execution.searchJobId,
        listingId,
        data.placeId === undefined ? null : data.placeId,
        data.companyName || `Business ${businessId.slice(0, 8)}`,
        data.googleMapsUrl || `https://www.google.com/maps/place/?q=place_id:${encodeURIComponent(listingId)}`,
        data.website ?? null,
        data.phone ?? null,
        data.address ?? null,
        data.category ?? 'Dentist',
        data.latitude ?? null,
        data.longitude ?? null,
        `Dentistry in ${this.city}`,
        data.extractedAt || new Date().toISOString(),
        JSON.stringify(data.rawDetails || { cardText: 'fixture' })
      ]
    );
    return { businessId, executionId: execution.executionId, listingId };
  }

  async cleanup() {
    const pool = this.pool;
    const obs = await pool.query(
      `SELECT observation_id, business_id, ingested_job_id FROM deduplication.source_observations
       WHERE source_plan_id = $1 OR source_execution_id = ANY($2::uuid[])`,
      [this.planId, this.executions]
    );
    const bizIds = [...new Set(obs.rows.map((row) => row.business_id).filter(Boolean))];
    const jobIds = [...new Set([
      ...this.jobIds,
      ...obs.rows.map((row) => row.ingested_job_id).filter(Boolean)
    ])];
    const websiteIds = bizIds.length
      ? (await pool.query(
        `SELECT DISTINCT website_id FROM deduplication.business_websites WHERE business_id = ANY($1::uuid[])`,
        [bizIds]
      )).rows.map((row) => row.website_id)
      : [];

    await pool.query(
      `DELETE FROM deduplication.match_candidates
       WHERE job_id = ANY($1::uuid[]) OR business_a_id = ANY($2::uuid[]) OR business_b_id = ANY($2::uuid[])`,
      [jobIds, bizIds]
    );
    await pool.query(
      `DELETE FROM deduplication.merge_decisions
       WHERE job_id = ANY($1::uuid[]) OR target_business_id = ANY($2::uuid[]) OR merged_business_id = ANY($2::uuid[])`,
      [jobIds, bizIds]
    );
    await pool.query(
      `DELETE FROM deduplication.anomalies
       WHERE job_id = ANY($1::uuid[]) OR business_id = ANY($2::uuid[])`,
      [jobIds, bizIds]
    );
    await pool.query(
      `DELETE FROM deduplication.business_websites WHERE business_id = ANY($1::uuid[])`,
      [bizIds]
    );
    if (websiteIds.length) {
      await pool.query(
        `DELETE FROM deduplication.websites w WHERE w.website_id = ANY($1::uuid[])
           AND NOT EXISTS (SELECT 1 FROM deduplication.business_websites bw WHERE bw.website_id = w.website_id)`,
        [websiteIds]
      );
    }
    await pool.query(
      `DELETE FROM deduplication.business_identifiers
       WHERE business_id = ANY($1::uuid[])
          OR source_observation_id IN (
            SELECT observation_id FROM deduplication.source_observations
            WHERE source_plan_id = $2 OR source_execution_id = ANY($3::uuid[])
          )`,
      [bizIds, this.planId, this.executions]
    );
    await pool.query(
      `DELETE FROM deduplication.source_observations
       WHERE source_plan_id = $1 OR source_execution_id = ANY($2::uuid[])`,
      [this.planId, this.executions]
    );
    await pool.query(`DELETE FROM deduplication.jobs WHERE job_id = ANY($1::uuid[])`, [jobIds]);
    await pool.query(
      `UPDATE deduplication.businesses SET status = 'active', merged_into = NULL
       WHERE business_id = ANY($1::uuid[])`,
      [bizIds]
    );
    await pool.query(`DELETE FROM deduplication.businesses WHERE business_id = ANY($1::uuid[])`, [bizIds]);
    await pool.query(`DELETE FROM coverage_engine.sessions WHERE coverage_id = $1`, [this.coverageId]);
    await pool.query(`DELETE FROM maps_worker.executions WHERE execution_id = ANY($1::uuid[])`, [this.executions]);
    await pool.query(`DELETE FROM search_planner.search_plans WHERE plan_id = $1`, [this.planId]);
  }
}

async function setup(label) {
  const pool = new Pool({ connectionString: process.env.DATABASE_URL });
  await runMigrations(pool);
  const repository = new DeduplicationRepository(pool);
  const fixture = new Fixture(pool, label);
  await fixture.setup();
  const service = createDeduplicationService({
    repository,
    config: { defaultBatchSize: 100 },
    logger: { error: () => {} }
  });
  return { pool, repository, fixture, service };
}

function newService(repository) {
  return createDeduplicationService({
    repository,
    config: { defaultBatchSize: 100 },
    logger: { error: () => {} }
  });
}

async function waitForJob(repository, jobId, timeoutMs = 10000) {
  const started = Date.now();
  while (Date.now() - started < timeoutMs) {
    const job = await repository.getJob(jobId);
    if (['completed', 'failed', 'paused'].includes(job.status)) return job;
    await delay(10);
  }
  throw new Error(`Timed out waiting for job ${jobId}`);
}

async function runJob({ service, repository, fixture, mode = 'backfill', batchSize = 100, filters = {}, idempotencyKey }) {
  const { job } = await service.createJob({
    mode,
    batchSize,
    idempotencyKey,
    filters: { planId: fixture.planId, ...filters }
  });
  fixture.jobIds.push(job.job_id);
  const finished = await waitForJob(repository, job.job_id);
  await service.waitForIdle();
  return finished;
}

async function planBusinessRows(pool, planId) {
  return pool.query(
    `SELECT DISTINCT b.* FROM deduplication.businesses b
     JOIN deduplication.source_observations o ON o.business_id = b.business_id
     WHERE o.source_plan_id = $1
     ORDER BY b.created_at, b.business_id`,
    [planId]
  );
}

async function planObservations(pool, planId) {
  return pool.query(
    `SELECT * FROM deduplication.source_observations WHERE source_plan_id = $1 ORDER BY ingested_at, observation_id`,
    [planId]
  );
}

async function planCandidates(pool, planId) {
  return pool.query(
    `SELECT mc.* FROM deduplication.match_candidates mc
     JOIN deduplication.source_observations o ON o.ingested_job_id = mc.job_id
     WHERE o.source_plan_id = $1`,
    [planId]
  );
}

test('exact Place ID duplicates merge into one canonical business with provenance and idempotent re-ingestion', { skip }, async () => {
  const { pool, repository, fixture, service } = await setup('place-id');
  try {
    const execution2 = await fixture.addExecution();
    const execution3 = await fixture.addExecution();
    const placeId = syntheticPlaceId();
    await fixture.addObservation({
      placeId, companyName: 'Little Plant Pantry', phone: '+31 20 123 4567',
      website: 'http://www.littleplantpantry.example.com/?utm_source=google', latitude: 52.3653, longitude: 4.8756,
      rawDetails: { cardText: 'original one' }
    });
    await fixture.addObservation({
      placeId, executionId: execution2.executionId, searchJobId: execution2.searchJobId,
      companyName: 'Little Plant Pantry', phone: '+31 20 123 4567',
      website: 'https://littleplantpantry.example.com', latitude: 52.3653, longitude: 4.8756,
      rawDetails: { cardText: 'original two' }
    });
    await fixture.addObservation({
      placeId, executionId: execution3.executionId, searchJobId: execution3.searchJobId,
      companyName: 'Little Plant Pantry', phone: '+31 20 123 4567',
      website: 'https://littleplantpantry.example.com', latitude: 52.3653, longitude: 4.8756,
      rawDetails: { cardText: 'original three' }
    });

    const job = await runJob({ service, repository, fixture, mode: 'backfill', batchSize: 2 });
    assert.equal(job.status, 'completed');
    assert.equal(job.metrics.processed, 3);
    assert.equal(job.metrics.outcomes.created, 1);
    assert.equal(job.metrics.outcomes.exact_place_id_match, 2);

    const businesses = await planBusinessRows(pool, fixture.planId);
    assert.equal(businesses.rows.length, 1);
    const root = businesses.rows[0];
    assert.equal(root.status, 'active');
    assert.equal(root.place_id_primary, placeId);
    assert.equal(Number(root.observation_count), 3);
    assert.equal(root.source_execution_ids.length, 3);
    assert.equal(root.source_plan_ids.length, 1);
    assert.equal(root.source_coverage_ids.length, 1);
    assert.ok(root.search_keywords.includes('Dentistry'));
    assert.equal(root.canonical_name, 'Little Plant Pantry');

    const observations = await planObservations(pool, fixture.planId);
    assert.equal(observations.rows.length, 3);
    assert.ok(observations.rows.every((row) => row.business_id === root.business_id));
    assert.deepEqual(
      new Set(observations.rows.map((row) => row.company_name_raw)),
      new Set(['Little Plant Pantry'])
    );
    assert.ok(observations.rows.some((row) => row.raw_details.cardText === 'original one'));
    assert.ok(observations.rows.some((row) => row.raw_details.cardText === 'original three'));
    assert.ok(observations.rows.every((row) => row.website_raw && row.website_url_normalized));

    const websites = await pool.query(
      `SELECT w.* FROM deduplication.websites w
       JOIN deduplication.business_websites bw USING (website_id)
       WHERE bw.business_id = $1`,
      [root.business_id]
    );
    assert.equal(websites.rows.length, 1);
    assert.equal(websites.rows[0].normalized_url, 'https://littleplantpantry.example.com');
    assert.equal(Number(websites.rows[0].observation_count), 3);

    // REST API inspection and filtering.
    const app = createApp({ repository, service, logger: false });
    const list = await app.inject({
      method: 'GET',
      url: `/businesses?country=US&city=${encodeURIComponent(fixture.city)}&coverageId=${fixture.coverageId}&planId=${fixture.planId}`
    });
    assert.equal(list.statusCode, 200);
    assert.equal(list.json().total, 1);
    assert.equal(list.json().items[0].observationCount, 3);

    const detail = await app.inject({ method: 'GET', url: `/businesses/${root.business_id}` });
    assert.equal(detail.statusCode, 200);
    assert.equal(detail.json().identifiers.place_id[0].normalizedValue, placeId);
    assert.equal(detail.json().websites.length, 1);

    const sources = await app.inject({ method: 'GET', url: `/businesses/${root.business_id}/sources?limit=2&offset=0` });
    assert.equal(sources.statusCode, 200);
    assert.equal(sources.json().total, 3);
    assert.equal(sources.json().items.length, 2);
    assert.ok(sources.json().items[0].raw.companyName);

    const websitesResponse = await app.inject({
      method: 'GET',
      url: `/websites?domain=littleplantpantry.example.com`
    });
    assert.equal(websitesResponse.statusCode, 200);
    assert.equal(websitesResponse.json().total, 1);
    const websiteId = websitesResponse.json().items[0].websiteId;
    const websiteBusinesses = await app.inject({
      method: 'GET',
      url: `/websites/${websiteId}/businesses`
    });
    assert.equal(websiteBusinesses.statusCode, 200);
    assert.equal(websiteBusinesses.json().total, 1);

    const metrics = await app.inject({ method: 'GET', url: `/deduplication/jobs/${job.job_id}/metrics` });
    assert.equal(metrics.statusCode, 200);
    assert.equal(metrics.json().metrics.processed, 3);
    assert.ok(metrics.json().registrySummary);

    // Incremental re-ingestion finds nothing new and changes nothing.
    const incremental = await runJob({ service, repository, fixture, mode: 'incremental' });
    assert.equal(incremental.status, 'completed');
    assert.equal(incremental.metrics.processed, 0);

    // Historical backfill replay skips already-persisted observations without duplicating anything.
    const replay = await runJob({ service, repository, fixture, mode: 'backfill' });
    assert.equal(replay.status, 'completed');
    assert.equal(replay.metrics.processed, 3);
    assert.equal(replay.metrics.skipped, 3);
    const afterReplay = await planBusinessRows(pool, fixture.planId);
    assert.equal(afterReplay.rows.length, 1);
    assert.equal(Number(afterReplay.rows[0].observation_count), 3);
    assert.equal((await planObservations(pool, fixture.planId)).rows.length, 3);
    const websitesAfter = await pool.query(`SELECT observation_count FROM deduplication.websites WHERE website_id = $1`, [websiteId]);
    assert.equal(Number(websitesAfter.rows[0].observation_count), 3);

    // Idempotency key returns the existing job rather than creating a new one.
    const key = `idem-${randomUUID()}`;
    const first = await app.inject({
      method: 'POST', url: '/deduplication/jobs',
      payload: { mode: 'incremental', idempotencyKey: key, filters: { planId: fixture.planId } }
    });
    assert.equal(first.statusCode, 202);
    assert.equal(first.json().created, true);
    fixture.jobIds.push(first.json().jobId);
    const second = await app.inject({
      method: 'POST', url: '/deduplication/jobs',
      payload: { mode: 'incremental', idempotencyKey: key, filters: { planId: fixture.planId } }
    });
    assert.equal(second.statusCode, 202);
    assert.equal(second.json().jobId, first.json().jobId);
    assert.equal(second.json().created, false);
    await waitForJob(repository, first.json().jobId);
    await app.close();
  } finally {
    await fixture.cleanup();
    await pool.end();
  }
});

test('cross-identifier merge preserves complementary data and provenance and can be reverted', { skip }, async () => {
  const { pool, repository, fixture, service } = await setup('cross-id');
  try {
    const first = await fixture.addObservation({
      placeId: syntheticPlaceId(),
      companyName: 'Alpha Dental', phone: '+1 (202) 555-0147', address: '1 Main Street',
      website: 'https://www.alpha-dental.example.com/?utm_source=map', latitude: 40.7128, longitude: -74.006
    });
    const second = await fixture.addObservation({
      listingId: 'listing-no-place-id',
      companyName: 'Alpha Dental Center', phone: '+1 202 555 0147', address: '1 Main St',
      website: null, latitude: 40.7128, longitude: -74.006
    });

    const job = await runJob({ service, repository, fixture, mode: 'backfill' });
    assert.equal(job.status, 'completed');
    assert.equal(job.metrics.outcomes.cross_identifier_merge, 1);
    assert.equal(job.metrics.merges, 1);

    const businesses = await planBusinessRows(pool, fixture.planId);
    assert.equal(businesses.rows.length, 2);
    const active = businesses.rows.filter((row) => row.status === 'active');
    const merged = businesses.rows.filter((row) => row.status === 'merged');
    assert.equal(active.length, 1);
    assert.equal(merged.length, 1);
    const root = active[0];
    assert.equal(root.phone_primary, '+12025550147');
    assert.equal(root.website_url_primary, 'https://alpha-dental.example.com');
    assert.equal(Number(root.observation_count), 2);
    assert.ok(root.alternate_names.some((item) => item.name === 'Alpha Dental Center'));

    const observations = await planObservations(pool, fixture.planId);
    assert.equal(observations.rows.length, 2);
    assert.equal(observations.rows.find((row) => row.source_business_id === first.businessId).phone_raw, '+1 (202) 555-0147');
    assert.equal(observations.rows.find((row) => row.source_business_id === second.businessId).phone_raw, '+1 202 555 0147');
    assert.ok(observations.rows.every((row) => row.phone_normalized === '+12025550147'));

    const decisions = await pool.query(
      `SELECT * FROM deduplication.merge_decisions
       WHERE target_business_id = $1 OR merged_business_id = $1`,
      [root.business_id]
    );
    assert.equal(decisions.rows.length, 1);
    const decisionId = decisions.rows[0].decision_id;
    assert.equal(decisions.rows[0].action, 'merge');
    assert.equal(decisions.rows[0].status, 'active');
    assert.equal(decisions.rows[0].algorithm_version, 'm06-v1');
    assert.equal(decisions.rows[0].evidence.rule, 'R2_PHONE_ADDRESS');

    const app = createApp({ repository, service, logger: false });
    const matches = await app.inject({ method: 'GET', url: `/businesses/${root.business_id}/matches` });
    assert.equal(matches.statusCode, 200);
    assert.equal(matches.json().mergeHistory.length, 1);
    assert.ok(matches.json().items.some((item) => item.outcome === 'automatic_merge'));

    const revert = await app.inject({ method: 'POST', url: `/deduplication/decisions/${decisionId}/revert` });
    assert.equal(revert.statusCode, 200);
    assert.equal(revert.json().reverted, true);

    const after = await planBusinessRows(pool, fixture.planId);
    assert.equal(after.rows.filter((row) => row.status === 'active').length, 2);
    assert.equal(after.rows.filter((row) => row.status === 'merged').length, 0);
    assert.ok(after.rows.every((row) => Number(row.observation_count) === 1));
    assert.equal((await planObservations(pool, fixture.planId)).rows.length, 2);
    const history = await pool.query(
      `SELECT action, status FROM deduplication.merge_decisions
       WHERE target_business_id = $1 OR merged_business_id = $1 ORDER BY created_at`,
      [root.business_id]
    );
    assert.equal(history.rows.length, 2);
    assert.equal(history.rows[0].status, 'reverted');
    assert.equal(history.rows[1].action, 'revert');
    assert.equal(history.rows[1].status, 'completed');

    // Repeating ingestion after revert does not recreate a duplicate source observation.
    const replay = await runJob({ service, repository, fixture, mode: 'backfill' });
    assert.equal(replay.metrics.skipped, 2);
    assert.equal((await planObservations(pool, fixture.planId)).rows.length, 2);
    await app.close();
  } finally {
    await fixture.cleanup();
    await pool.end();
  }
});

test('branches sharing a corporate website remain distinct businesses mapped to one website record', { skip }, async () => {
  const { pool, repository, fixture, service } = await setup('branches');
  try {
    await fixture.addObservation({
      listingId: 'branch-a-listing', companyName: 'Green Branch', phone: '+1 202 555 0147',
      website: 'https://www.corporate.example.com/branch-a?utm_source=maps', address: '10 First Street',
      latitude: 40.7, longitude: -74.0
    });
    await fixture.addObservation({
      listingId: 'branch-b-listing', companyName: 'Green Branch', phone: '+1 202 555 0199',
      website: 'https://corporate.example.com/branch-a', address: '20 Second Street',
      latitude: 40.73, longitude: -74.0
    });

    const job = await runJob({ service, repository, fixture });
    assert.equal(job.status, 'completed');
    assert.equal(job.metrics.outcomes.created, 1);
    assert.equal(job.metrics.outcomes.ambiguous_match, 1);
    assert.equal(job.metrics.merges, 0);

    const businesses = await planBusinessRows(pool, fixture.planId);
    assert.equal(businesses.rows.filter((row) => row.status === 'active').length, 2);

    const websites = await pool.query(
      `SELECT w.*, (SELECT COUNT(*)::int FROM deduplication.business_websites bw WHERE bw.website_id = w.website_id) AS links
       FROM deduplication.websites w
       WHERE w.normalized_url = 'https://corporate.example.com/branch-a'`
    );
    assert.equal(websites.rows.length, 1);
    assert.equal(websites.rows[0].links, 2);
    assert.equal(websites.rows[0].registered_domain, 'example.com');

    const candidates = await planCandidates(pool, fixture.planId);
    assert.ok(candidates.rows.some((row) => row.outcome === 'ambiguous' && /conflicting_address/.test(row.reason)));

    const app = createApp({ repository, service, logger: false });
    const websiteBusinesses = await app.inject({
      method: 'GET',
      url: `/websites/${websites.rows[0].website_id}/businesses`
    });
    assert.equal(websiteBusinesses.statusCode, 200);
    assert.equal(websiteBusinesses.json().total, 2);
    await app.close();
  } finally {
    await fixture.cleanup();
    await pool.end();
  }
});

test('same name at different addresses, shared phone alone and missing fields never auto-merge', { skip }, async () => {
  const { pool, repository, fixture, service } = await setup('negative');
  try {
    const suffix = randomUUID().slice(0, 8);
    // Same name, different addresses and locations.
    await fixture.addObservation({
      listingId: 'same-name-a', companyName: `Same Name Studio ${suffix}`, address: '1 Main Street',
      latitude: 40.7, longitude: -74.0
    });
    await fixture.addObservation({
      listingId: 'same-name-b', companyName: `Same Name Studio ${suffix}`, address: '2 Main Street',
      latitude: 40.71, longitude: -74.0
    });
    // Shared phone only.
    await fixture.addObservation({
      listingId: 'shared-phone-a', companyName: `Alpha Clinic ${suffix}`, phone: '+1 202 555 0147'
    });
    await fixture.addObservation({
      listingId: 'shared-phone-b', companyName: `Beta Clinic ${suffix}`, phone: '+1 202 555 0147'
    });
    // Missing fields are not equality.
    await fixture.addObservation({
      listingId: 'missing-fields-a', companyName: `Only Name ${suffix}`
    });
    await fixture.addObservation({
      listingId: 'missing-fields-b', companyName: `Only Name ${suffix}`
    });

    const job = await runJob({ service, repository, fixture });
    assert.equal(job.status, 'completed');
    assert.equal(job.metrics.merges, 0);
    const businesses = await planBusinessRows(pool, fixture.planId);
    assert.equal(businesses.rows.filter((row) => row.status === 'active').length, 6);

    const candidates = await planCandidates(pool, fixture.planId);
    assert.ok(candidates.rows.some((row) => row.outcome === 'ambiguous' && row.reason.includes('shared_phone')));
    assert.ok(candidates.rows.some((row) => row.outcome === 'distinct' && row.reason === 'conflicting_evidence'));
  } finally {
    await fixture.cleanup();
    await pool.end();
  }
});

test('unreliable coordinates never drive geographic matching and are reported as anomalies', { skip }, async () => {
  const { pool, repository, fixture, service } = await setup('unreliable');
  try {
    const name = `Corner Clinic ${randomUUID().slice(0, 8)}`;
    await fixture.addObservation({
      listingId: 'unreliable-a', companyName: name, phone: '+1 202 555 0147', latitude: 0, longitude: 0
    });
    await fixture.addObservation({
      listingId: 'unreliable-b', companyName: name, phone: '+1 202 555 0147', latitude: 0, longitude: 0
    });

    const job = await runJob({ service, repository, fixture });
    assert.equal(job.status, 'completed');
    assert.equal(job.metrics.merges, 0);
    assert.ok(job.metrics.anomaliesByCode.UNRELIABLE_COORDINATES >= 2);
    const businesses = await planBusinessRows(pool, fixture.planId);
    assert.equal(businesses.rows.filter((row) => row.status === 'active').length, 2);
    assert.ok(businesses.rows.every((row) => row.coordinate_reliability === 'unreliable'));
    const candidates = await planCandidates(pool, fixture.planId);
    assert.ok(candidates.rows.some((row) => row.outcome === 'ambiguous' && row.evidence.distanceMeters === null));

    const app = createApp({ repository, service, logger: false });
    const anomalies = await app.inject({
      method: 'GET',
      url: `/deduplication/jobs/${job.job_id}/anomalies?code=UNRELIABLE_COORDINATES`
    });
    assert.equal(anomalies.statusCode, 200);
    assert.ok(anomalies.json().total >= 2);
    await app.close();
  } finally {
    await fixture.cleanup();
    await pool.end();
  }
});

test('conflicting reliable evidence and different Place IDs block automatic merges', { skip }, async () => {
  const { pool, repository, fixture, service } = await setup('conflicts');
  try {
    const suffix = randomUUID().slice(0, 8);
    // Same website and address, conflicting phone.
    await fixture.addObservation({
      listingId: 'conflict-phone-a', companyName: `Conflict Dental ${suffix}`,
      website: 'https://conflict-dental.example.com', phone: '+1 202 555 0147',
      address: '5 Main Street', latitude: 40.7, longitude: -74.0
    });
    await fixture.addObservation({
      listingId: 'conflict-phone-b', companyName: `Conflict Dental ${suffix}`,
      website: 'https://conflict-dental.example.com', phone: '+1 202 555 0199',
      address: '5 Main Street', latitude: 40.7, longitude: -74.0
    });
    // Different reliable Place IDs sharing phone, website, name and address.
    await fixture.addObservation({
      placeId: syntheticPlaceId(), companyName: `Brand Branch ${suffix}`,
      website: 'https://brand-branch.example.com', phone: '+1 202 555 0147',
      address: '7 Main Street', latitude: 40.7, longitude: -74.0
    });
    await fixture.addObservation({
      placeId: syntheticPlaceId(), companyName: `Brand Branch ${suffix}`,
      website: 'https://brand-branch.example.com', phone: '+1 202 555 0147',
      address: '7 Main Street', latitude: 40.7, longitude: -74.0
    });

    const job = await runJob({ service, repository, fixture });
    assert.equal(job.status, 'completed');
    assert.equal(job.metrics.merges, 0);
    const businesses = await planBusinessRows(pool, fixture.planId);
    assert.equal(businesses.rows.filter((row) => row.status === 'active').length, 4);
    const candidates = await planCandidates(pool, fixture.planId);
    assert.ok(candidates.rows.some((row) => row.outcome === 'ambiguous' && /conflicting_phone/.test(row.reason)));
    assert.ok(candidates.rows.some((row) => row.outcome === 'ambiguous' && /conflicting_place_id/.test(row.reason)));
  } finally {
    await fixture.cleanup();
    await pool.end();
  }
});

test('cluster merge guard rejects transitive conflict between existing members and an incoming cluster', { skip }, async () => {
  const { pool, repository, fixture, service } = await setup('transitive');
  try {
    const name = `Transitive Dental ${randomUUID().slice(0, 8)}`;
    await fixture.addObservation({
      listingId: 'transitive-a', companyName: name, phone: '+1 202 555 0147',
      address: '1 Main Street', latitude: 40.7, longitude: -74.0
    });
    await fixture.addObservation({
      listingId: 'transitive-b', companyName: name, phone: '+1 202 555 0147',
      address: '1 Main St', latitude: 40.7, longitude: -74.0
    });
    await fixture.addObservation({
      listingId: 'transitive-c', companyName: name, phone: '+1 202 555 0199',
      address: '1 Main Street', latitude: 40.7, longitude: -74.0
    });
    const job = await runJob({ service, repository, fixture });
    assert.equal(job.status, 'completed');
    assert.equal(job.metrics.merges, 1);

    const rows = await planBusinessRows(pool, fixture.planId);
    const root = rows.rows.find((row) => row.status === 'active' && Number(row.observation_count) === 2);
    const incoming = rows.rows.find((row) => row.status === 'active' && row.business_id !== root.business_id);
    assert.ok(root && incoming);

    const client = await pool.connect();
    try {
      const result = await repository.mergeClusters(
        client, job.job_id, root.business_id, incoming.business_id,
        { score: 1, reason: 'forced_automatic', evidence: { rule: 'TEST_FORCED' } },
        DEFAULT_THRESHOLDS
      );
      assert.equal(result.merged, false);
      assert.match(result.reason, /^transitive_conflict:/);
    } finally {
      client.release();
    }
    const after = await pool.query(`SELECT status FROM deduplication.businesses WHERE business_id = $1`, [incoming.business_id]);
    assert.equal(after.rows[0].status, 'active');
  } finally {
    await fixture.cleanup();
    await pool.end();
  }
});

test('concurrent ingestion serializes on identifiers without duplicate canonical identities', { skip }, async () => {
  const { pool, repository, fixture, service } = await setup('concurrent');
  try {
    // Concurrent observations for the same reliable Place ID.
    const placeId = syntheticPlaceId();
    for (let i = 0; i < 8; i += 1) {
      await fixture.addObservation({
        placeId, listingId: `place-concurrent-${i}`, companyName: 'Concurrent Place',
        phone: '+1 202 555 0147', address: '1 Main Street', latitude: 40.7, longitude: -74.0
      });
    }
    // Concurrent observations for the same phone + address without a reliable Place ID.
    for (let i = 0; i < 6; i += 1) {
      await fixture.addObservation({
        listingId: `phone-concurrent-${i}`, companyName: `Concurrent Phone ${i}`,
        phone: '+1 202 555 0199', address: '2 Main Street', latitude: 40.71, longitude: -74.0
      });
    }
    const jobId = randomUUID();
    fixture.jobIds.push(jobId);
    const { job } = await repository.createJob({
      jobId, mode: 'backfill', filters: { planId: fixture.planId }, batchSize: 100
    });
    const rows = await repository.claimSourceBatch(job);
    assert.equal(rows.length, 14);
    await Promise.all(rows.map(async (sourceRow) => {
      const normalized = normalizeSourceRow(sourceRow);
      return repository.ingestSourceRow(sourceRow, normalized, jobId, DEFAULT_THRESHOLDS);
    }));

    const placeRows = await pool.query(
      `SELECT DISTINCT b.* FROM deduplication.businesses b
       JOIN deduplication.source_observations o ON o.business_id = b.business_id
       WHERE o.place_id_normalized = $1`,
      [placeId]
    );
    const placeRoots = [];
    for (const row of placeRows.rows) {
      const root = await repository.resolveRoot(pool, row.business_id);
      if (!placeRoots.includes(root)) placeRoots.push(root);
    }
    assert.equal(placeRoots.length, 1);

    const phoneObservations = await pool.query(
      `SELECT business_id FROM deduplication.source_observations
       WHERE source_plan_id = $1 AND phone_normalized = '+12025550199'`,
      [fixture.planId]
    );
    assert.equal(phoneObservations.rows.length, 6);
    const phoneRoots = [];
    for (const row of phoneObservations.rows) {
      const root = await repository.resolveRoot(pool, row.business_id);
      if (!phoneRoots.includes(root)) phoneRoots.push(root);
    }
    assert.equal(phoneRoots.length, 1);

    const observations = await planObservations(pool, fixture.planId);
    assert.equal(observations.rows.length, 14);
    const allRows = await planBusinessRows(pool, fixture.planId);
    assert.equal(allRows.rows.filter((row) => row.status === 'active').length, 2);
    await service.waitForIdle();
  } finally {
    await fixture.cleanup();
    await pool.end();
  }
});

test('pause, resume and restart recovery preserve progress without duplicating observations', { skip }, async () => {
  const { pool, repository, fixture, service } = await setup('recovery');
  try {
    for (let i = 0; i < 25; i += 1) {
      await fixture.addObservation({
        placeId: syntheticPlaceId(),
        companyName: `Recovery Business ${i} ${randomUUID().slice(0, 8)}`, latitude: 40.7 + i * 0.01, longitude: -74.0
      });
    }
    const { job } = await service.createJob({
      mode: 'backfill', batchSize: 1, filters: { planId: fixture.planId }
    });
    fixture.jobIds.push(job.job_id);
    await service.pauseJob(job.job_id);
    await service.waitForIdle();
    const paused = await repository.getJob(job.job_id);
    assert.equal(paused.status, 'paused');
    const processedBeforePause = Number(paused.metrics.processed || 0);
    assert.ok(processedBeforePause < 25);

    // A restarted service instance must not auto-resume paused jobs.
    const restarted = newService(repository);
    const recovered = await restarted.recover();
    assert.equal(recovered.jobIds.includes(job.job_id), false);
    await restarted.waitForIdle();
    const stillPaused = await repository.getJob(job.job_id);
    assert.equal(stillPaused.status, 'paused');
    assert.equal(Number(stillPaused.metrics.processed || 0), processedBeforePause);

    const resumed = await restarted.resumeJob(job.job_id);
    assert.equal(resumed.status, 'running');
    const finished = await waitForJob(repository, job.job_id);
    await restarted.waitForIdle();
    assert.equal(finished.status, 'completed');
    assert.equal(Number(finished.metrics.processed), 25);
    assert.equal((await planObservations(pool, fixture.planId)).rows.length, 25);

    // Simulate a service crash with a running job and new source observations.
    for (let i = 25; i < 35; i += 1) {
      await fixture.addObservation({
        placeId: syntheticPlaceId(),
        companyName: `Recovery Business ${i} ${randomUUID().slice(0, 8)}`, latitude: 40.7 + i * 0.01, longitude: -74.0
      });
    }
    const crashJobId = randomUUID();
    fixture.jobIds.push(crashJobId);
    await repository.createJob({
      jobId: crashJobId, mode: 'backfill', filters: { planId: fixture.planId }, batchSize: 2
    });
    await pool.query(`UPDATE deduplication.jobs SET status = 'running' WHERE job_id = $1`, [crashJobId]);
    const restartedAgain = newService(repository);
    const recoveredCrash = await restartedAgain.recover();
    assert.ok(recoveredCrash.jobIds.includes(crashJobId));
    const crashFinished = await waitForJob(repository, crashJobId);
    await restartedAgain.waitForIdle();
    assert.equal(crashFinished.status, 'completed');
    assert.equal(Number(crashFinished.metrics.processed), 35);
    assert.equal(Number(crashFinished.metrics.skipped), 25);
    assert.equal(Number(crashFinished.metrics.outcomes.created), 10);
    assert.equal((await planObservations(pool, fixture.planId)).rows.length, 35);
  } finally {
    await fixture.cleanup();
    await pool.end();
  }
});

test('REST API validates input, paginates and exposes jobs, businesses, websites and anomalies', { skip }, async () => {
  const { pool, repository, fixture, service } = await setup('api');
  try {
    const suffix = randomUUID().slice(0, 8);
    await fixture.addObservation({
      placeId: syntheticPlaceId(),
      companyName: `API One ${suffix}`, phone: '+1 202 555 0147',
      website: 'https://api-one.example.com', address: '1 Main Street', latitude: 40.7, longitude: -74.0
    });
    await fixture.addObservation({
      placeId: syntheticPlaceId(),
      companyName: `API Two ${suffix}`, phone: '+1 202 555 0199',
      website: 'https://api-two.example.com', address: '2 Main Street', latitude: 40.71, longitude: -74.0
    });
    const app = createApp({ repository, service, logger: false });

    const health = await app.inject({ method: 'GET', url: '/health' });
    assert.equal(health.statusCode, 200);
    assert.equal(health.json().service, 'deduplication');

    const created = await app.inject({
      method: 'POST', url: '/deduplication/jobs',
      payload: {
        mode: 'backfill', batchSize: 1,
        filters: {
          country: 'United States', city: fixture.city,
          coverageId: fixture.coverageId, planId: fixture.planId
        }
      }
    });
    assert.equal(created.statusCode, 202);
    const jobId = created.json().jobId;
    fixture.jobIds.push(jobId);
    const finished = await waitForJob(repository, jobId);
    await service.waitForIdle();
    assert.equal(finished.status, 'completed');

    const job = await app.inject({ method: 'GET', url: `/deduplication/jobs/${jobId}` });
    assert.equal(job.statusCode, 200);
    assert.equal(job.json().status, 'completed');

    const list = await app.inject({
      method: 'GET',
      url: `/businesses?country=US&city=${encodeURIComponent(fixture.city)}&coverageId=${fixture.coverageId}&planId=${fixture.planId}`
    });
    assert.equal(list.statusCode, 200);
    assert.equal(list.json().total, 2);

    const page = await app.inject({
      method: 'GET',
      url: `/businesses?planId=${fixture.planId}&limit=1&offset=1`
    });
    assert.equal(page.statusCode, 200);
    assert.equal(page.json().total, 2);
    assert.equal(page.json().items.length, 1);

    const businessId = list.json().items[0].businessId;
    assert.equal((await app.inject({ method: 'GET', url: `/businesses/${businessId}` })).statusCode, 200);
    assert.equal((await app.inject({ method: 'GET', url: `/businesses/${businessId}/sources` })).statusCode, 200);
    assert.equal((await app.inject({ method: 'GET', url: `/businesses/${businessId}/matches` })).statusCode, 200);

    const websites = await app.inject({ method: 'GET', url: '/websites?limit=1000&offset=0' });
    assert.equal(websites.statusCode, 200);
    assert.ok(websites.json().total >= 2);
    const websiteId = (await app.inject({ method: 'GET', url: '/websites?domain=api-one.example.com' })).json().items[0].websiteId;
    assert.equal((await app.inject({ method: 'GET', url: `/websites/${websiteId}/businesses` })).statusCode, 200);

    const metrics = await app.inject({ method: 'GET', url: `/deduplication/jobs/${jobId}/metrics` });
    assert.equal(metrics.statusCode, 200);
    assert.equal(metrics.json().metrics.processed, 2);

    const anomalies = await app.inject({ method: 'GET', url: `/deduplication/jobs/${jobId}/anomalies?limit=10&offset=0` });
    assert.equal(anomalies.statusCode, 200);
    assert.ok(Array.isArray(anomalies.json().items));

    assert.equal((await app.inject({ method: 'GET', url: '/deduplication/jobs/not-a-uuid' })).statusCode, 400);
    assert.equal((await app.inject({ method: 'GET', url: `/deduplication/jobs/${randomUUID()}` })).statusCode, 404);
    assert.equal((await app.inject({ method: 'GET', url: `/businesses/${randomUUID()}` })).statusCode, 404);
    assert.equal((await app.inject({ method: 'GET', url: `/websites/${randomUUID()}/businesses` })).statusCode, 404);
    assert.equal((await app.inject({ method: 'POST', url: `/deduplication/jobs/${jobId}/pause` })).statusCode, 409);
    assert.equal((await app.inject({ method: 'POST', url: `/deduplication/jobs/${jobId}/resume` })).statusCode, 409);
    assert.equal((await app.inject({
      method: 'POST', url: '/deduplication/jobs', payload: { mode: 'invalid' }
    })).statusCode, 400);
    await app.close();
  } finally {
    await fixture.cleanup();
    await pool.end();
  }
});

test('late source enrichment updates the existing observation and canonical website without duplicates or a website-only merge', { skip }, async () => {
  const { pool, repository, fixture, service } = await setup('late-enrich');
  try {
    const placeId = syntheticPlaceId();
    const otherPlaceId = syntheticPlaceId();
    const late = await fixture.addObservation({
      placeId,
      companyName: 'Late Enrichment Cafe',
      website: null,
      phone: null,
      address: null,
      category: 'Cafe',
      latitude: 31.63,
      longitude: -8.01
    });
    const child = await fixture.addObservation({
      listingId: `late-child-${randomUUID()}`,
      companyName: 'Annex Kiosk Z9',
      website: null,
      phone: null,
      address: null,
      category: 'Cafe',
      latitude: 31.63,
      longitude: -8.01
    });
    const sharedWebsite = 'https://late-enrichment.example/contact';
    const other = await fixture.addObservation({
      placeId: otherPlaceId,
      companyName: 'Unrelated Bakery',
      website: sharedWebsite,
      phone: null,
      address: '50 Far Street',
      category: 'Bakery',
      latitude: 48.85,
      longitude: 2.35
    });

    const initial = await runJob({ service, repository, fixture, mode: 'backfill' });
    assert.equal(initial.status, 'completed');
    const before = await pool.query(
      `SELECT observation_id, business_id, website_url_normalized
       FROM deduplication.source_observations WHERE source_business_id = $1`,
      [late.businessId]
    );
    assert.equal(before.rows.length, 1);
    assert.equal(before.rows[0].website_url_normalized, null);
    const observationId = before.rows[0].observation_id;
    const childObservation = await pool.query(
      `SELECT observation_id, business_id FROM deduplication.source_observations WHERE source_business_id = $1`,
      [child.businessId]
    );
    const lateBusinessId = before.rows[0].business_id;
    const childBusinessId = childObservation.rows[0].business_id;
    const client = await pool.connect();
    let merge;
    try {
      await client.query('BEGIN');
      merge = await repository.mergeClusters(
        client, initial.job_id, lateBusinessId, childBusinessId,
        { score: 1, reason: 'test_merge', evidence: { rule: 'TEST_FORCED' } },
        DEFAULT_THRESHOLDS
      );
      await client.query('COMMIT');
    } finally {
      client.release();
    }
    assert.equal(merge.merged, true);
    const mergedCount = Number((await pool.query(
      `SELECT observation_count FROM deduplication.businesses WHERE business_id = $1`,
      [lateBusinessId]
    )).rows[0].observation_count);

    await pool.query(
      `UPDATE maps_worker.businesses
       SET website = $2, phone_number = $3, address = $4, business_category = $5,
           raw_details = COALESCE(raw_details, '{}'::jsonb) || $6::jsonb
       WHERE business_id = $1`,
      [
        late.businessId,
        sharedWebsite,
        '+1 202 555 0177',
        '1 Rue Late',
        'Restaurant',
        JSON.stringify({ detailEnrichment: { status: 'website_found' } })
      ]
    );

    const cursorJob = {
      mode: 'incremental',
      batch_size: 100,
      filters: { planId: fixture.planId },
      checkpoint: { createdAt: '2999-01-01T00:00:00.000Z', businessId: 'ffffffff-ffff-ffff-ffff-ffffffffffff' }
    };
    const claimed = await repository.claimSourceBatch(cursorJob);
    assert.ok(claimed.some((row) => row.business_id === late.businessId));

    const enriched = await runJob({ service, repository, fixture, mode: 'incremental' });
    assert.equal(enriched.status, 'completed');
    assert.ok(enriched.metrics.outcomes.observation_enriched >= 1);
    assert.equal(enriched.metrics.websiteLinksCreated, 1);

    const after = await pool.query(
      `SELECT observation_id, business_id, website_url_normalized, category_raw, raw_details
       FROM deduplication.source_observations WHERE observation_id = $1`,
      [observationId]
    );
    assert.equal(after.rows.length, 1);
    assert.equal(after.rows[0].business_id, lateBusinessId);
    assert.equal(after.rows[0].website_url_normalized, 'https://late-enrichment.example/contact');
    assert.equal(after.rows[0].category_raw, 'Restaurant');
    assert.equal(after.rows[0].raw_details.detailEnrichment.status, 'website_found');
    const childAfter = await pool.query(
      `SELECT observation_id, business_id FROM deduplication.source_observations WHERE source_business_id = $1`,
      [child.businessId]
    );
    assert.equal(childAfter.rows[0].observation_id, childObservation.rows[0].observation_id);
    assert.equal(childAfter.rows[0].business_id, childBusinessId);

    const root = await pool.query(
      `SELECT observation_count, website_url_primary, phone_primary, address, category, conflicts, updated_at
       FROM deduplication.businesses WHERE business_id = $1`,
      [lateBusinessId]
    );
    assert.equal(Number(root.rows[0].observation_count), mergedCount);
    assert.equal(root.rows[0].website_url_primary, 'https://late-enrichment.example/contact');
    assert.equal(root.rows[0].category, 'Cafe');
    assert.equal(root.rows[0].conflicts.filter((item) => item.type === 'category' && item.existing === 'Cafe' && item.incoming === 'Restaurant').length, 1);
    assert.equal(root.rows[0].address, '1 Rue Late');
    const links = await pool.query(
      `SELECT bw.business_id, w.observation_count
       FROM deduplication.business_websites bw
       JOIN deduplication.websites w ON w.website_id = bw.website_id
       WHERE w.normalized_url = $1`,
      ['https://late-enrichment.example/contact']
    );
    assert.equal(links.rows.length, 2);
    assert.equal(Number(links.rows[0].observation_count), 2);
    const otherBusinessId = (await pool.query(
      `SELECT business_id FROM deduplication.source_observations WHERE source_business_id = $1`,
      [other.businessId]
    )).rows[0].business_id;
    const activeRoots = await pool.query(
      `SELECT business_id FROM deduplication.businesses
       WHERE business_id = ANY($1::uuid[]) AND status = 'active'`,
      [[lateBusinessId, childBusinessId, otherBusinessId]]
    );
    assert.equal(activeRoots.rows.length, 2);
    const decisions = await pool.query(
      `SELECT COUNT(*)::int AS total FROM deduplication.merge_decisions
       WHERE action = 'merge' AND (target_business_id = $1 OR merged_business_id = $1)`,
      [lateBusinessId]
    );
    assert.equal(decisions.rows[0].total, 1);

    const repeated = await runJob({ service, repository, fixture, mode: 'incremental' });
    assert.equal(repeated.status, 'completed');
    assert.equal(repeated.metrics.processed, 0);
    const counts = await pool.query(
      `SELECT b.observation_count AS businesses, w.observation_count AS websites, b.updated_at
       FROM deduplication.businesses b
       JOIN deduplication.business_websites bw ON bw.business_id = b.business_id
       JOIN deduplication.websites w ON w.website_id = bw.website_id
       WHERE b.business_id = $1`,
      [lateBusinessId]
    );
    assert.equal(Number(counts.rows[0].businesses), mergedCount);
    assert.equal(Number(counts.rows[0].websites), 2);
    assert.equal(new Date(counts.rows[0].updated_at).toISOString(), new Date(root.rows[0].updated_at).toISOString());

    const jobId = randomUUID();
    fixture.jobIds.push(jobId);
    await pool.query(
      `UPDATE maps_worker.businesses
       SET raw_details = COALESCE(raw_details, '{}'::jsonb) || '{"detailEnrichment":{"status":"website_found","retry":1}}'::jsonb
       WHERE business_id = $1`,
      [late.businessId]
    );
    const refreshJob = await repository.createJob({
      jobId, mode: 'incremental', filters: { planId: fixture.planId }, batchSize: 10
    });
    const stale = await repository.claimSourceBatch(refreshJob.job);
    const sourceRow = stale.find((row) => row.business_id === late.businessId);
    assert.ok(sourceRow);
    const normalized = normalizeSourceRow(sourceRow);
    await Promise.all([
      repository.ingestSourceRow(sourceRow, normalized, jobId, DEFAULT_THRESHOLDS),
      repository.ingestSourceRow(sourceRow, normalized, jobId, DEFAULT_THRESHOLDS)
    ]);
    const concurrent = await pool.query(
      `SELECT b.observation_count AS businesses, w.observation_count AS websites,
              (SELECT COUNT(*)::int FROM deduplication.source_observations WHERE source_business_id = $2) AS observations
       FROM deduplication.businesses b
       JOIN deduplication.business_websites bw ON bw.business_id = b.business_id
       JOIN deduplication.websites w ON w.website_id = bw.website_id
       WHERE b.business_id = $1`,
      [lateBusinessId, late.businessId]
    );
    assert.equal(Number(concurrent.rows[0].businesses), mergedCount);
    assert.equal(Number(concurrent.rows[0].websites), 2);
    assert.equal(concurrent.rows[0].observations, 1);
    const categoryAfter = await pool.query(
      `SELECT category, conflicts FROM deduplication.businesses WHERE business_id = $1`,
      [lateBusinessId]
    );
    assert.equal(categoryAfter.rows[0].category, 'Cafe');
    assert.equal(categoryAfter.rows[0].conflicts.filter((item) => item.type === 'category').length, 1);
  } finally {
    await fixture.cleanup();
    await pool.end();
  }
});

test('incremental eligibility converges across batches without hiding a later website', { skip }, async () => {
  const { pool, repository, fixture, service } = await setup('converge');
  try {
    const noop = await fixture.addObservation({
      companyName: 'Snapshot Noop',
      website: null,
      address: '1 Main Street',
      category: 'Cafe',
      latitude: 31.63,
      longitude: -8.01
    });
    const unicode = await fixture.addObservation({
      companyName: 'Unicode Cafe',
      website: null,
      address: '1 Main Street',
      category: 'Cafe',
      latitude: 31.63,
      longitude: -8.01
    });
    const later = await fixture.addObservation({
      companyName: 'Later Website',
      website: null,
      address: null,
      category: 'Cafe',
      latitude: 31.7,
      longitude: -8.1
    });
    const initial = await runJob({ service, repository, fixture, mode: 'backfill' });
    assert.equal(initial.status, 'completed');
    const beforeIds = await pool.query(
      `SELECT source_business_id, observation_id, business_id
       FROM deduplication.source_observations
       WHERE source_business_id = ANY($1::uuid[])`,
      [[noop.businessId, unicode.businessId, later.businessId]]
    );
    assert.equal(beforeIds.rows.length, 3);

    const unicodeAddress = `Caf${String.fromCharCode(0x00e9)}${String.fromCharCode(1)}  Street`;
    await pool.query(
      `UPDATE maps_worker.businesses
       SET raw_details = COALESCE(raw_details, '{}'::jsonb) || '{"detailEnrichment":{"status":"website_absent"}}'::jsonb
       WHERE business_id = $1`,
      [noop.businessId]
    );
    await pool.query(
      `UPDATE maps_worker.businesses SET address = $2 WHERE business_id = $1`,
      [unicode.businessId, unicodeAddress]
    );
    await pool.query(
      `UPDATE maps_worker.businesses SET website = $2 WHERE business_id = $1`,
      [later.businessId, 'https://later-sync.example/contact']
    );

    const first = await runJob({ service, repository, fixture, mode: 'incremental', batchSize: 1 });
    assert.equal(first.status, 'completed');
    assert.equal(first.metrics.processed, 3);
    assert.equal(first.metrics.skipped, 1);
    assert.equal(first.metrics.outcomes.observation_enriched, 2);
    assert.equal(first.metrics.websiteLinksCreated, 1);
    const afterIds = await pool.query(
      `SELECT source_business_id, observation_id, business_id, raw_payload->'eligibilitySnapshot' AS snapshot
       FROM deduplication.source_observations
       WHERE source_business_id = ANY($1::uuid[])`,
      [[noop.businessId, unicode.businessId, later.businessId]]
    );
    for (const before of beforeIds.rows) {
      const after = afterIds.rows.find((row) => row.source_business_id === before.source_business_id);
      assert.equal(after.observation_id, before.observation_id);
      assert.equal(after.business_id, before.business_id);
    }
    const unicodeBusinessId = beforeIds.rows.find((row) => row.source_business_id === unicode.businessId).business_id;
    const canonical = await pool.query(
      `SELECT address, conflicts FROM deduplication.businesses WHERE business_id = $1`,
      [unicodeBusinessId]
    );
    assert.equal(canonical.rows[0].address, '1 Main Street');
    assert.equal(canonical.rows[0].conflicts.filter((item) => item.type === 'address').length, 1);
    const unicodeSnapshot = afterIds.rows.find((row) => row.source_business_id === unicode.businessId).snapshot;
    assert.equal(unicodeSnapshot.address, unicodeAddress);
    const quiet = await repository.claimSourceBatch({
      mode: 'incremental', batch_size: 1, filters: { planId: fixture.planId }, checkpoint: {}
    });
    assert.equal(quiet.length, 0);

    const second = await runJob({ service, repository, fixture, mode: 'incremental', batchSize: 1 });
    assert.equal(second.status, 'completed');
    assert.equal(second.metrics.processed, 0);

    const websiteCountBefore = Number((await pool.query(
      `SELECT observation_count FROM deduplication.websites WHERE normalized_url = $1`,
      ['https://later-sync.example/contact']
    )).rows[0].observation_count);
    await pool.query(
      `UPDATE maps_worker.businesses SET website = $2 WHERE business_id = $1`,
      [later.businessId, 'https://www.later-sync.example/contact?utm_source=map']
    );
    const rawWebsite = await runJob({ service, repository, fixture, mode: 'incremental', batchSize: 1 });
    assert.equal(rawWebsite.status, 'completed');
    assert.equal(rawWebsite.metrics.processed, 1);
    assert.equal(rawWebsite.metrics.skipped, 1);
    assert.equal(rawWebsite.metrics.websiteLinksCreated, 0);
    const websiteCountAfter = Number((await pool.query(
      `SELECT observation_count FROM deduplication.websites WHERE normalized_url = $1`,
      ['https://later-sync.example/contact']
    )).rows[0].observation_count);
    assert.equal(websiteCountAfter, websiteCountBefore);
    assert.equal((await runJob({ service, repository, fixture, mode: 'incremental', batchSize: 1 })).metrics.processed, 0);

    const child = await fixture.addObservation({
      listingId: `converge-child-${randomUUID()}`,
      companyName: 'Unicode Annex',
      website: null,
      address: null,
      category: 'Cafe',
      latitude: 31.63,
      longitude: -8.01
    });
    const childJob = await runJob({ service, repository, fixture, mode: 'backfill', batchSize: 1 });
    assert.equal(childJob.status, 'completed');
    const childObservation = (await pool.query(
      `SELECT observation_id, business_id FROM deduplication.source_observations WHERE source_business_id = $1`,
      [child.businessId]
    )).rows[0];
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      const merge = await repository.mergeClusters(
        client, childJob.job_id, unicodeBusinessId, childObservation.business_id,
        { score: 1, reason: 'test_merge', evidence: { rule: 'TEST_FORCED' } },
        DEFAULT_THRESHOLDS
      );
      await client.query('COMMIT');
      assert.equal(merge.merged, true);
    } finally {
      client.release();
    }
    await pool.query(
      `UPDATE deduplication.businesses SET source_coverage_ids = '[]'::jsonb WHERE business_id = $1`,
      [unicodeBusinessId]
    );
    const provenance = await runJob({ service, repository, fixture, mode: 'incremental', batchSize: 1 });
    assert.equal(provenance.status, 'completed');
    assert.ok(provenance.metrics.processed >= 1);
    const restored = await pool.query(
      `SELECT source_coverage_ids FROM deduplication.businesses WHERE business_id = $1`,
      [unicodeBusinessId]
    );
    assert.ok(restored.rows[0].source_coverage_ids.includes(fixture.coverageId));
    const childAfter = await pool.query(
      `SELECT observation_id, business_id FROM deduplication.source_observations WHERE source_business_id = $1`,
      [child.businessId]
    );
    assert.equal(childAfter.rows[0].observation_id, childObservation.observation_id);
    assert.equal(childAfter.rows[0].business_id, childObservation.business_id);
    assert.equal((await runJob({ service, repository, fixture, mode: 'incremental', batchSize: 1 })).metrics.processed, 0);

    await pool.query(
      `UPDATE maps_worker.businesses
       SET raw_details = COALESCE(raw_details, '{}'::jsonb) || '{"detailEnrichment":{"status":"website_found","pass":2}}'::jsonb
       WHERE business_id = $1`,
      [later.businessId]
    );
    const claimed = await repository.claimSourceBatch({
      mode: 'incremental', batch_size: 1, filters: { planId: fixture.planId }, checkpoint: {
        createdAt: '2999-01-01T00:00:00.000Z', businessId: 'ffffffff-ffff-ffff-ffff-ffffffffffff'
      }
    });
    const sourceRow = claimed.find((row) => row.business_id === later.businessId);
    assert.ok(sourceRow);
    const normalized = normalizeSourceRow(sourceRow);
    const jobId = randomUUID();
    fixture.jobIds.push(jobId);
    await Promise.all([
      repository.ingestSourceRow(sourceRow, normalized, jobId, DEFAULT_THRESHOLDS),
      repository.ingestSourceRow(sourceRow, normalized, jobId, DEFAULT_THRESHOLDS)
    ]);
    const concurrent = await pool.query(
      `SELECT COUNT(*)::int AS observations
       FROM deduplication.source_observations WHERE source_business_id = $1`,
      [later.businessId]
    );
    assert.equal(concurrent.rows[0].observations, 1);
    assert.equal(Number((await pool.query(
      `SELECT observation_count FROM deduplication.websites WHERE normalized_url = $1`,
      ['https://later-sync.example/contact']
    )).rows[0].observation_count), websiteCountBefore);
    assert.equal((await repository.claimSourceBatch({
      mode: 'incremental', batch_size: 1, filters: { planId: fixture.planId }, checkpoint: {}
    })).length, 0);
  } finally {
    await fixture.cleanup();
    await pool.end();
  }
});
