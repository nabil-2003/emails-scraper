'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const { randomUUID, createHash } = require('node:crypto');
const { Pool } = require('pg');
const { runMigrations, Repository } = require('../src/repository');
const { GeoNamesQuotaManager } = require('../src/geonames-quota');
const { createGeoNamesClient, GeoNamesError } = require('../src/geonames');
const { createDiscoveryService } = require('../src/service');
const { createApp } = require('../src/app');

const databaseUrl = process.env.GEONAMES_RECOVERY_TEST_DATABASE_URL;

function config(username, limits = {}) {
  return {
    geonamesUsername: username,
    geonamesBaseUrl: 'https://unused.invalid',
    geonamesTimeoutMs: 1000,
    geonamesPageSize: 1,
    geonamesMaxStartRow: 2,
    geonamesRateIntervalMs: 0,
    geonamesRetryAttempts: 0,
    geonamesRetryBaseMs: 1,
    geonamesHourlyCreditLimit: limits.hourly ?? 1000,
    geonamesDailyCreditLimit: limits.daily ?? 10000,
    geonamesQuotaCleanupBatchSize: 100
  };
}

function createService(pool, username, fetchImpl, limits) {
  const settings = config(username, limits);
  const repository = new Repository(pool);
  const quota = new GeoNamesQuotaManager(pool, settings);
  const geonames = createGeoNamesClient(
    settings,
    fetchImpl,
    (resolve) => resolve(),
    quota
  );
  const logger = { info() {}, warn() {}, error() {} };
  const service = createDiscoveryService({
    repository,
    geonames,
    config: settings,
    logger
  });
  return { repository, quota, geonames, service, config: settings };
}

function success(payload) {
  return new Response(JSON.stringify(payload), { status: 200 });
}

function quotaResponse(code, retryAfter = null) {
  return new Response(JSON.stringify({
    status: {
      value: code,
      message: `mock GeoNames quota code ${code}`
    }
  }), {
    status: 200,
    headers: retryAfter ? { 'retry-after': retryAfter } : undefined
  });
}

function countryInfo(countryCode) {
  return {
    geonames: [{
      countryCode,
      countryName: countryCode,
      north: 55,
      south: 45,
      east: 15,
      west: 0
    }]
  };
}

function place(id, countryCode) {
  return {
    geonameId: id,
    name: `Place ${id}`,
    toponymName: `Place ${id}`,
    countryCode,
    countryName: countryCode,
    lat: '50',
    lng: '5',
    population: 100,
    fcl: 'P',
    fcode: 'PPL',
    adminCode1: '00'
  };
}

function emptyCountryFetch(calls = []) {
  return async (url) => {
    const parsed = new URL(url);
    const params = parsed.searchParams;
    calls.push({
      path: parsed.pathname,
      startRow: Number(params.get('startRow') || 0),
      featureCode: params.get('featureCode'),
      adminCode1: params.get('adminCode1')
    });
    if (parsed.pathname.endsWith('/countryInfoJSON')) {
      return success(countryInfo(params.get('country')));
    }
    if (parsed.pathname.endsWith('/searchJSON')) {
      return success({ totalResultsCount: 0, geonames: [] });
    }
    throw new Error(`Unexpected mocked endpoint ${parsed.pathname}`);
  };
}

async function waitForJob(repository, jobId, predicate, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const job = await repository.getJob(jobId);
    if (predicate(job)) return job;
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  const job = await repository.getJob(jobId);
  throw new Error(`Timed out waiting for job ${jobId}; current status: ${job?.status}`);
}

async function waitForCityJob(repository, jobId, predicate, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const job = await repository.getCityJob(jobId);
    if (predicate(job)) return job;
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  const job = await repository.getCityJob(jobId);
  throw new Error(`Timed out waiting for city job ${jobId}; current status: ${job?.status}`);
}

async function expireWait(pool, username, jobId, cityJob = false) {
  const accountKey = createHash('sha256').update(username).digest('hex');
  await pool.query(
    `UPDATE geonames_credit_reservations
     SET reserved_at = clock_timestamp() - INTERVAL '61 minutes'
     WHERE account_key = $1`,
    [accountKey]
  );
  await pool.query(
    `UPDATE geonames_account_cooldowns
     SET retry_at = clock_timestamp() - INTERVAL '1 second'
     WHERE account_key = $1`,
    [accountKey]
  );
  await pool.query(
    `UPDATE ${cityJob ? 'city_discovery_jobs' : 'discovery_jobs'}
     SET quota_retry_at = clock_timestamp() - INTERVAL '1 second'
     WHERE id = $1 AND status = 'waiting_quota'`,
    [jobId]
  );
}

async function createPublishedJob(repository, pool, countryCode) {
  const id = randomUUID();
  const created = await repository.createOrGetJob({
    id,
    countryCode,
    countryName: countryCode,
    refresh: false
  });
  await repository.finishJob({
    jobId: created.job.id,
    countryCode,
    status: 'complete',
    reconciliation: { providerReportedTotal: 1, countsAloneEstablishCompleteness: false }
  });
  await pool.query(
    `INSERT INTO populated_places
      (discovery_job_id, country_code, geoname_id, name, latitude, longitude,
       feature_class, feature_code, provider_record)
     VALUES ($1, $2, $3, $4, 50, 5, 'P', 'PPL', '{}'::jsonb)`,
    [created.job.id, countryCode, 1, `Prior ${countryCode}`]
  );
  await pool.query(
    'UPDATE discovery_jobs SET valid_locations = 1 WHERE id = $1',
    [created.job.id]
  );
  return created.job.id;
}

test('M01 quota waits recover durably from committed country and city checkpoints', {
  skip: databaseUrl ? false : 'Set GEONAMES_RECOVERY_TEST_DATABASE_URL to isolated PostgreSQL'
}, async (t) => {
  const schema = `geo_recovery_${randomUUID().replaceAll('-', '')}`;
  const adminPool = new Pool({ connectionString: databaseUrl });
  await adminPool.query(`CREATE SCHEMA ${schema}`);
  const options = { connectionString: databaseUrl, max: 12, options: `-c search_path=${schema}` };
  const poolA = new Pool(options);
  const poolB = new Pool(options);
  t.after(async () => {
    await Promise.all([poolA.end(), poolB.end()]);
    await adminPool.query(`DROP SCHEMA ${schema} CASCADE`);
    await adminPool.end();
  });
  await runMigrations(poolA);
  const repository = new Repository(poolA);

  await t.test('local denial before the first request waits and recovers on the same job', async (t) => {
    const username = 'local-first-request';
    const settings = config(username, { hourly: 1, daily: 10 });
    const quota = new GeoNamesQuotaManager(poolA, settings);
    assert.equal((await quota.admit(username)).allowed, true);
    const fetches = [];
    const first = createService(poolA, username, emptyCountryFetch(fetches), { hourly: 1, daily: 10 });
    const accepted = await first.service.discover({ country: 'PT' });
    const waiting = await waitForJob(
      repository,
      accepted.jobId,
      (job) => job.status === 'waiting_quota'
    );
    assert.equal(fetches.length, 0);
    assert.equal(waiting.phase, 'country_metadata');
    assert.equal(waiting.error, null);
    assert.equal(waiting.finished_at, null);
    const app = createApp({
      repository,
      service: first.service,
      config: first.config,
      logger: false
    });
    const response = await app.inject({
      method: 'GET',
      url: `/discover/${accepted.jobId}/status`
    });
    assert.equal(response.json().status, 'waiting_quota');
    assert.equal(typeof response.json().quotaWait.retryAt, 'string');
    await app.listen({ host: '127.0.0.1', port: 0 });
    t.after(() => app.close());
    await first.service.shutdown();

    const accountKey = createHash('sha256').update(username).digest('hex');
    await poolA.query(
      `UPDATE geonames_credit_reservations
       SET reserved_at = clock_timestamp() - INTERVAL '61 minutes'
       WHERE account_key = $1`,
      [accountKey]
    );
    await poolA.query(
      `UPDATE discovery_jobs
       SET quota_retry_at = clock_timestamp() + INTERVAL '100 milliseconds'
       WHERE id = $1`,
      [accepted.jobId]
    );
    const recoveredFetch = async (url) => {
      const response = await emptyCountryFetch(fetches)(url);
      await poolA.query(
        `UPDATE geonames_credit_reservations
         SET reserved_at = clock_timestamp() - INTERVAL '61 minutes'
         WHERE account_key = $1`,
        [accountKey]
      );
      return response;
    };
    const recovered = createService(poolA, username, recoveredFetch, { hourly: 1, daily: 10 });
    await recovered.service.resumePendingJobs();
    const complete = await waitForJob(
      repository,
      accepted.jobId,
      (job) => job.status === 'complete'
    );
    assert.equal(complete.id, accepted.jobId);
    assert.equal(fetches.length, 4);
    await recovered.service.shutdown();
  });

  await t.test('local exhaustion after a committed page resumes at its stored row and preserves publication', async () => {
    const countryCode = 'NL';
    const username = 'local-after-page';
    const previousPublishedId = await createPublishedJob(repository, poolA, countryCode);
    const calls = [];
    let responseAttempts = 0;
    const fetch = async (url) => {
      const parsed = new URL(url);
      const params = parsed.searchParams;
      const startRow = Number(params.get('startRow') || 0);
      calls.push({ path: parsed.pathname, startRow, adminCode1: params.get('adminCode1') });
      if (parsed.pathname.endsWith('/countryInfoJSON')) return success(countryInfo(countryCode));
      if (params.get('featureCode') === 'ADM1') return success({ totalResultsCount: 0, geonames: [] });
      if (params.get('adminCode1') === '00') {
        return success({
          totalResultsCount: 2,
          geonames: [place(101 + startRow, countryCode)]
        });
      }
      if (params.get('featureClass') === 'P' && !params.get('adminCode1')) {
        return success({ totalResultsCount: 2, geonames: [] });
      }
      throw new Error('Unexpected mocked country request');
    };
    const active = createService(poolA, username, async (url, options) => {
      responseAttempts += 1;
      return fetch(url, options);
    }, { hourly: 4, daily: 100 });
    const accepted = await active.service.discover({ country: countryCode, refresh: true });
    const waiting = await waitForJob(
      repository,
      accepted.jobId,
      (job) => job.status === 'waiting_quota'
    );
    const checkpoint = await poolA.query(
      `SELECT next_start_row, raw_records FROM discovery_partitions
       WHERE discovery_job_id = $1 AND partition_type = 'administrative'`,
      [accepted.jobId]
    );
    assert.equal(checkpoint.rows[0].next_start_row, '1');
    assert.equal(checkpoint.rows[0].raw_records, '1');
    assert.equal(waiting.quota_reason, 'PROVIDER_QUOTA_WAIT');
    assert.equal(await poolA.query(
      'SELECT published_job_id FROM countries WHERE country_code = $1',
      [countryCode]
    ).then((result) => result.rows[0].published_job_id), previousPublishedId);
    const readable = await active.service.getPublishedPlaces(countryCode, 10, 0);
    assert.equal(readable.places[0].name, `Prior ${countryCode}`);
    await active.service.shutdown();

    calls.length = 0;
    await expireWait(poolA, username, accepted.jobId);
    const recovered = createService(poolA, username, fetch, { hourly: 4, daily: 100 });
    await recovered.service.resumePendingJobs();
    const complete = await waitForJob(
      repository,
      accepted.jobId,
      (job) => job.status === 'complete'
    );
    assert.equal(complete.id, accepted.jobId);
    assert.deepEqual(calls
      .filter((call) => call.adminCode1 === '00')
      .map((call) => call.startRow), [1]);
    assert.ok(responseAttempts >= 4);
    await recovered.service.shutdown();
  });

  await t.test('provider code 19 during partition pagination persists cooldown and resumes exact cursor', async () => {
    const countryCode = 'IT';
    const username = 'provider-hourly-country';
    const previousPublishedId = await createPublishedJob(repository, poolA, countryCode);
    let quotaSent = false;
    const calls = [];
    const fetch = async (url) => {
      const parsed = new URL(url);
      const params = parsed.searchParams;
      const startRow = Number(params.get('startRow') || 0);
      calls.push({ path: parsed.pathname, startRow, adminCode1: params.get('adminCode1') });
      if (parsed.pathname.endsWith('/countryInfoJSON')) return success(countryInfo(countryCode));
      if (params.get('featureCode') === 'ADM1') return success({ totalResultsCount: 0, geonames: [] });
      if (params.get('adminCode1') === '00') {
        if (startRow === 1 && !quotaSent) {
          quotaSent = true;
          return quotaResponse(19);
        }
        return success({
          totalResultsCount: 2,
          geonames: [place(201 + startRow, countryCode)]
        });
      }
      if (params.get('featureClass') === 'P' && !params.get('adminCode1')) {
        return success({ totalResultsCount: 2, geonames: [] });
      }
      throw new Error('Unexpected mocked country request');
    };
    const first = createService(poolA, username, fetch);
    const accepted = await first.service.discover({ country: countryCode, refresh: true });
    const waiting = await waitForJob(
      repository,
      accepted.jobId,
      (job) => job.status === 'waiting_quota'
    );
    assert.equal(waiting.quota_reason, 'PROVIDER_QUOTA_EXCEEDED');
    assert.equal(waiting.quota_period, 'hourly');
    assert.equal(waiting.quota_provider_code, 19);
    const cooldown = await poolA.query(
      `SELECT retry_at, quota_period, provider_code FROM geonames_account_cooldowns
       WHERE account_key = $1`,
      [createHash('sha256').update(username).digest('hex')]
    );
    assert.equal(cooldown.rows[0].quota_period, 'hourly');
    assert.equal(cooldown.rows[0].provider_code, 19);
    const reservations = await poolA.query(
      `SELECT COUNT(*)::integer AS count FROM geonames_credit_reservations
       WHERE account_key = $1`,
      [createHash('sha256').update(username).digest('hex')]
    );
    assert.ok(reservations.rows[0].count > 0);
    const cooldownClock = await poolA.query(
      `SELECT retry_at > clock_timestamp() + INTERVAL '59 minutes' AS conservative
       FROM geonames_account_cooldowns WHERE account_key = $1`,
      [createHash('sha256').update(username).digest('hex')]
    );
    assert.equal(cooldownClock.rows[0].conservative, true);
    const priorData = await first.service.getPublishedPlaces(countryCode, 10, 0);
    assert.equal(priorData.places[0].name, `Prior ${countryCode}`);
    await first.service.shutdown();

    calls.length = 0;
    await expireWait(poolA, username, accepted.jobId);
    const recoveredA = createService(poolA, username, fetch);
    const recoveredB = createService(poolB, username, fetch);
    await Promise.all([
      recoveredA.service.resumePendingJobs(),
      recoveredB.service.resumePendingJobs()
    ]);
    const complete = await waitForJob(
      repository,
      accepted.jobId,
      (job) => job.status === 'complete'
    );
    assert.equal(complete.id, accepted.jobId);
    assert.deepEqual(calls
      .filter((call) => call.adminCode1 === '00')
      .map((call) => call.startRow), [1]);
    await recoveredA.service.shutdown();
    await recoveredB.service.shutdown();
    assert.notEqual(
      (await poolA.query('SELECT published_job_id FROM countries WHERE country_code = $1', [countryCode]))
        .rows[0].published_job_id,
      previousPublishedId
    );
  });

  await t.test('administrative pagination resumes after an atomic page/cursor commit', async () => {
    const countryCode = 'DE';
    const username = 'admin-cursor';
    let quotaSent = false;
    const adminRows = [];
    const fetch = async (url) => {
      const parsed = new URL(url);
      const params = parsed.searchParams;
      const startRow = Number(params.get('startRow') || 0);
      if (parsed.pathname.endsWith('/countryInfoJSON')) return success(countryInfo(countryCode));
      if (params.get('featureCode') === 'ADM1') {
        adminRows.push(startRow);
        if (startRow === 1 && !quotaSent) {
          quotaSent = true;
          return quotaResponse(19);
        }
        return success({
          totalResultsCount: 2,
          geonames: [{
            geonameId: 300 + startRow,
            name: `Region ${startRow}`,
            countryCode,
            countryName: countryCode,
            fcl: 'A',
            fcode: 'ADM1',
            adminCode1: `0${startRow + 1}`
          }]
        });
      }
      return success({ totalResultsCount: 0, geonames: [] });
    };
    const first = createService(poolA, username, fetch);
    const accepted = await first.service.discover({ country: countryCode });
    await waitForJob(repository, accepted.jobId, (job) => job.status === 'waiting_quota');
    const cursor = await repository.getAdministrativeCursor(
      accepted.jobId,
      'ADM1:{}'
    );
    assert.equal(cursor.next_start_row, '1');
    assert.equal(cursor.complete, false);
    assert.equal((await repository.getAdministrativeRegions(
      accepted.jobId,
      'ADM1:{}'
    )).length, 1);
    await first.service.shutdown();

    adminRows.length = 0;
    await expireWait(poolA, username, accepted.jobId);
    const resumed = createService(poolA, username, fetch);
    await resumed.service.resumePendingJobs();
    await waitForJob(repository, accepted.jobId, (job) => job.status === 'complete');
    assert.deepEqual(adminRows, [1]);
    assert.equal((await repository.getAdministrativeRegions(
      accepted.jobId,
      'ADM1:{}'
    )).length, 2);
    await resumed.service.shutdown();
  });

  await t.test('spatial pagination resumes without republishing during quota wait', async () => {
    const countryCode = 'FR';
    const username = 'spatial-cursor';
    const previousPublishedId = await createPublishedJob(repository, poolA, countryCode);
    let quotaSent = false;
    const spatialRows = [];
    const fetch = async (url) => {
      const parsed = new URL(url);
      const params = parsed.searchParams;
      const startRow = Number(params.get('startRow') || 0);
      if (parsed.pathname.endsWith('/countryInfoJSON')) return success(countryInfo(countryCode));
      if (parsed.pathname.endsWith('/searchJSON') &&
          params.has('north') && params.has('south')) {
        spatialRows.push(startRow);
        if (startRow === 1 && !quotaSent) {
          quotaSent = true;
          return quotaResponse(19);
        }
        return success({
          totalResultsCount: 2,
          geonames: [place(401 + startRow, countryCode)]
        });
      }
      if (params.get('featureClass') === 'P' && !params.get('adminCode1')) {
        return success({ totalResultsCount: 2, geonames: [] });
      }
      return success({ totalResultsCount: 0, geonames: [] });
    };
    const first = createService(poolA, username, fetch);
    const accepted = await first.service.discover({ country: countryCode, refresh: true });
    const waiting = await waitForJob(
      repository,
      accepted.jobId,
      (job) => job.status === 'waiting_quota'
    );
    assert.equal(waiting.phase, 'spatial_reconciliation');
    const spatialCursor = await poolA.query(
      `SELECT next_start_row FROM discovery_partitions
       WHERE discovery_job_id = $1 AND partition_type = 'spatial'`,
      [accepted.jobId]
    );
    assert.equal(spatialCursor.rows[0].next_start_row, '1');
    assert.equal((await first.service.getPublishedPlaces(countryCode, 10, 0)).jobId,
      previousPublishedId);
    await first.service.shutdown();

    spatialRows.length = 0;
    await expireWait(poolA, username, accepted.jobId);
    const resumed = createService(poolA, username, fetch);
    await resumed.service.resumePendingJobs();
    const complete = await waitForJob(
      repository,
      accepted.jobId,
      (job) => job.status === 'complete'
    );
    assert.equal(complete.id, accepted.jobId);
    assert.deepEqual(spatialRows, [1]);
    await resumed.service.shutdown();
  });

  await t.test('city candidate pagination waits durably and never caches the interrupted result', async (t) => {
    const username = 'city-candidate-cursor';
    let quotaSent = false;
    const starts = [];
    const fetch = async (url) => {
      const parsed = new URL(url);
      const params = parsed.searchParams;
      const startRow = Number(params.get('startRow') || 0);
      starts.push(startRow);
      if (startRow === 1 && !quotaSent) {
        quotaSent = true;
        return quotaResponse(19);
      }
      const id = 501 + startRow;
      return success({
        totalResultsCount: 2,
        geonames: [{
          geonameId: id,
          name: 'Springfield',
          countryCode: 'NL',
          countryName: 'Netherlands',
          lat: '52',
          lng: '5',
          fcl: 'P',
          fcode: 'PPL'
        }]
      });
    };
    const first = createService(poolA, username, fetch);
    const result = await first.service.discoverCity({ city: 'Springfield', country: 'NL' });
    assert.equal(result.status, 'waiting_quota');
    const waiting = await waitForCityJob(
      repository,
      result.jobId,
      (job) => job.status === 'waiting_quota'
    );
    assert.equal(waiting.quota_provider_code, 19);
    assert.equal(waiting.candidate_next_start, '1');
    assert.equal(await repository.getCitySearch('NL', 'springfield'), null);
    const app = createApp({
      repository,
      service: first.service,
      config: first.config,
      logger: false
    });
    const response = await app.inject({
      method: 'GET',
      url: `/discover/city/${result.jobId}/status`
    });
    assert.equal(response.json().status, 'waiting_quota');
    assert.equal(typeof response.json().quotaWait.retryAt, 'string');
    await app.close();
    await first.service.shutdown();

    starts.length = 0;
    await expireWait(poolA, username, result.jobId, true);
    const resumed = createService(poolA, username, fetch);
    await resumed.service.resumePendingJobs();
    const completed = await waitForCityJob(
      repository,
      result.jobId,
      (job) => job.status === 'complete'
    );
    assert.equal(completed.id, result.jobId);
    assert.deepEqual(starts, [1]);
    const cached = await repository.getCitySearch('NL', 'springfield');
    assert.equal(cached.status, 'ambiguous');
    assert.equal(cached.result.candidateCount, 2);
    await resumed.service.shutdown();
  });

  await t.test('city child pages resume at the child cursor without repeating city details', async () => {
    const username = 'city-child-cursor';
    const childStarts = [];
    let quotaSent = false;
    let detailCalls = 0;
    const fetch = async (url) => {
      const parsed = new URL(url);
      const params = parsed.searchParams;
      const startRow = Number(params.get('startRow') || 0);
      if (parsed.pathname.endsWith('/searchJSON')) {
        return success({
          totalResultsCount: 1,
          geonames: [{
            geonameId: 601,
            name: 'Amsterdam',
            countryCode: 'NL',
            countryName: 'Netherlands',
            lat: '52',
            lng: '5',
            fcl: 'P',
            fcode: 'PPL'
          }]
        });
      }
      if (parsed.pathname.endsWith('/getJSON')) {
        detailCalls += 1;
        return success({
          geonameId: 601,
          name: 'Amsterdam',
          countryCode: 'NL',
          countryName: 'Netherlands',
          lat: '52',
          lng: '5',
          fcl: 'P',
          fcode: 'PPL'
        });
      }
      if (parsed.pathname.endsWith('/childrenJSON')) {
        childStarts.push(startRow);
        if (startRow === 1 && !quotaSent) {
          quotaSent = true;
          return quotaResponse(19);
        }
        return success({
          totalResultsCount: 2,
          geonames: [{
            ...place(610 + startRow, 'NL'),
            fcode: 'PPLX'
          }]
        });
      }
      throw new Error(`Unexpected mocked city endpoint ${parsed.pathname}`);
    };
    const first = createService(poolA, username, fetch);
    const result = await first.service.discoverCity({ city: 'Amsterdam', country: 'NL' });
    const waiting = await waitForCityJob(
      repository,
      result.jobId,
      (job) => job.status === 'waiting_quota'
    );
    assert.equal(waiting.phase, 'children');
    assert.equal(waiting.child_next_start, '1');
    assert.equal(await repository.getCitySearch('NL', 'amsterdam'), null);
    await first.service.shutdown();

    childStarts.length = 0;
    await expireWait(poolA, username, result.jobId, true);
    const resumed = createService(poolA, username, fetch);
    await resumed.service.resumePendingJobs();
    const complete = await waitForCityJob(
      repository,
      result.jobId,
      (job) => job.status === 'complete'
    );
    assert.equal(complete.id, result.jobId);
    assert.deepEqual(childStarts, [1]);
    assert.equal(detailCalls, 1);
    assert.equal((await repository.getCitySearch('NL', 'amsterdam')).result.neighborhoods.length, 2);
    await resumed.service.shutdown();
  });

  await t.test('provider codes 18 and 20 persist shared daily and weekly cooldowns', async () => {
    for (const [code, period, retryAfter] of [
      [18, 'daily', '3600'],
      [20, 'weekly', '864000']
    ]) {
      const username = `provider-${code}-cooldown`;
      const primary = createService(poolA, username, async () =>
        quotaResponse(code, retryAfter));
      let attempts = 0;
      const client = createGeoNamesClient(
        primary.config,
        async () => {
          attempts += 1;
          return quotaResponse(code, retryAfter);
        },
        (resolve) => resolve(),
        primary.quota
      );
      await assert.rejects(
        client.search({ country: 'NL' }, 0, 1),
        (error) => error instanceof GeoNamesError &&
          error.providerCode === code &&
          error.quotaPeriod === period &&
          error.code === 'PROVIDER_QUOTA_EXCEEDED'
      );
      assert.equal(attempts, 1);
      const second = new GeoNamesQuotaManager(poolB, primary.config);
      const blocked = await second.admit(username);
      assert.equal(blocked.allowed, false);
      assert.equal(blocked.reason, 'mock GeoNames quota code ' + code);
      const status = await second.getStatus(username);
      assert.equal(status.providerCooldown.period, period);
      const duration = await poolA.query(
        `SELECT EXTRACT(EPOCH FROM (retry_at - clock_timestamp())) * 1000 AS remaining_ms
         FROM geonames_account_cooldowns WHERE account_key = $1`,
        [createHash('sha256').update(username).digest('hex')]
      );
      const minimumMs = period === 'daily' ? 23 * 60 * 60 * 1000 : 9 * 24 * 60 * 60 * 1000;
      assert.ok(Number(duration.rows[0].remaining_ms) >= minimumMs);
    }
  });

  await t.test('a quota-wait job survives a real process exit and concurrent recovery claims once', async () => {
    const countryCode = 'ES';
    const username = 'child-process-restart';
    const created = await repository.createOrGetJob({
      id: randomUUID(),
      countryCode,
      countryName: countryCode,
      refresh: false
    });
    const childScript = `
      const { Pool } = require('pg');
      const { Repository } = require(process.env.REPOSITORY_PATH);
      const { GeoNamesQuotaManager } = require(process.env.QUOTA_PATH);
      const { createGeoNamesClient } = require(process.env.GEONAMES_PATH);
      const { createDiscoveryService } = require(process.env.SERVICE_PATH);
      (async () => {
        const pool = new Pool({
          connectionString: process.env.GEONAMES_RECOVERY_TEST_DATABASE_URL,
          options: '-c search_path=' + process.env.GEONAMES_RECOVERY_TEST_SCHEMA
        });
        const repository = new Repository(pool);
        const config = ${JSON.stringify(config(username))};
        const quota = new GeoNamesQuotaManager(pool, config);
        const geonames = createGeoNamesClient(config, async () =>
          new Response(JSON.stringify({ status: { value: 19, message: 'hourly quota' } })),
        (resolve) => resolve(), quota);
        const service = createDiscoveryService({
          repository, geonames, config,
          logger: { info() {}, warn() {}, error() {} }
        });
        await service.resumePendingJobs();
        const until = Date.now() + 5000;
        let job;
        do {
          job = await repository.getJob(process.env.RECOVERY_JOB_ID);
          if (job.status === 'waiting_quota') break;
          await new Promise((resolve) => setTimeout(resolve, 5));
        } while (Date.now() < until);
        if (job.status !== 'waiting_quota') throw new Error('child did not persist quota wait');
        await service.shutdown();
        console.log(JSON.stringify({ id: job.id, phase: job.phase, status: job.status }));
        await pool.end();
      })().catch((error) => { console.error(error); process.exitCode = 1; });
    `;
    const output = execFileSync(process.execPath, ['-e', childScript], {
      cwd: process.cwd(),
      encoding: 'utf8',
      env: {
        ...process.env,
        GEONAMES_RECOVERY_TEST_DATABASE_URL: databaseUrl,
        GEONAMES_RECOVERY_TEST_SCHEMA: schema,
        RECOVERY_JOB_ID: created.job.id,
        REPOSITORY_PATH: require.resolve('../src/repository'),
        QUOTA_PATH: require.resolve('../src/geonames-quota'),
        GEONAMES_PATH: require.resolve('../src/geonames'),
        SERVICE_PATH: require.resolve('../src/service')
      }
    });
    assert.deepEqual(JSON.parse(output.trim()), {
      id: created.job.id,
      phase: 'country_metadata',
      status: 'waiting_quota'
    });
    await expireWait(poolA, username, created.job.id);
    const calls = [];
    const first = createService(poolA, username, async (url) => {
      calls.push(new URL(url).pathname);
      await new Promise((resolve) => setTimeout(resolve, 15));
      return emptyCountryFetch()(url);
    });
    const second = createService(poolB, username, async (url) => {
      calls.push(new URL(url).pathname);
      return emptyCountryFetch()(url);
    });
    await Promise.all([
      first.service.resumePendingJobs(),
      second.service.resumePendingJobs()
    ]);
    const complete = await waitForJob(
      repository,
      created.job.id,
      (job) => job.status === 'complete'
    );
    assert.equal(complete.id, created.job.id);
    assert.equal(calls.length, 4);
    assert.equal(calls.filter((path) => path.endsWith('/countryInfoJSON')).length, 1);
    await first.service.shutdown();
    await second.service.shutdown();
  });
});
