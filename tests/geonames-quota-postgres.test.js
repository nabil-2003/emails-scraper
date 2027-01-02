'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const { createHash, randomUUID } = require('node:crypto');
const { performance } = require('node:perf_hooks');
const { Pool } = require('pg');
const { runMigrations } = require('../src/repository');
const { GeoNamesQuotaManager } = require('../src/geonames-quota');
const { createGeoNamesClient, GeoNamesQuotaWaitError } = require('../src/geonames');
const { createCityDiscovery } = require('../src/city-discovery');
const { createApp } = require('../src/app');

const databaseUrl = process.env.GEONAMES_QUOTA_TEST_DATABASE_URL;

function quotaConfig(hourly = 1000, daily = 10000, cleanupBatch = 1000) {
  return {
    geonamesHourlyCreditLimit: hourly,
    geonamesDailyCreditLimit: daily,
    geonamesQuotaCleanupBatchSize: cleanupBatch
  };
}

function accountKey(username) {
  return createHash('sha256').update(username).digest('hex');
}

function createGeoNamesConfig(username, manager, retryAttempts = 0) {
  return {
    geonamesUsername: username,
    geonamesBaseUrl: 'https://unused.invalid',
    geonamesTimeoutMs: 1000,
    geonamesPageSize: 10,
    geonamesMaxStartRow: 5000,
    geonamesRateIntervalMs: 0,
    geonamesRetryAttempts: retryAttempts,
    geonamesRetryBaseMs: 1,
    geonamesQuotaManager: manager
  };
}

test('GeoNames quota accounting is persistent and concurrency-safe in PostgreSQL', {
  skip: databaseUrl ? false : 'Set GEONAMES_QUOTA_TEST_DATABASE_URL to an isolated PostgreSQL database'
}, async (t) => {
  const schema = `geo_quota_${randomUUID().replaceAll('-', '')}`;
  const adminPool = new Pool({ connectionString: databaseUrl });
  await adminPool.query(`CREATE SCHEMA ${schema}`);
  const poolOptions = {
    connectionString: databaseUrl,
    max: 12,
    options: `-c search_path=${schema}`
  };
  const poolA = new Pool(poolOptions);
  const poolB = new Pool(poolOptions);

  t.after(async () => {
    await Promise.all([poolA.end(), poolB.end()]);
    await adminPool.query(`DROP SCHEMA ${schema} CASCADE`);
    await adminPool.end();
  });

  await runMigrations(poolA);

  const defaultManager = new GeoNamesQuotaManager(poolA, quotaConfig());
  const benchmarkStarted = performance.now();
  for (let index = 0; index < 1000; index += 1) {
    const admission = await defaultManager.admit('exact-hourly-limit');
    assert.equal(admission.allowed, true);
  }
  const benchmarkMs = performance.now() - benchmarkStarted;
  const hourlyDenied = await defaultManager.admit('exact-hourly-limit');
  assert.equal(hourlyDenied.allowed, false);
  assert.equal(hourlyDenied.limitingWindow, 'hourly');
  assert.ok(Date.parse(hourlyDenied.retryAt) > Date.parse(hourlyDenied.serverTime));
  assert.deepEqual(hourlyDenied.hourly, {
    limit: 1000,
    consumed: 1000,
    remaining: 0
  });
  console.log(JSON.stringify({
    benchmark: '1000 PostgreSQL quota admissions',
    elapsedMs: Number(benchmarkMs.toFixed(2)),
    averageAdmissionMs: Number((benchmarkMs / 1000).toFixed(3)),
    admissionsPerSecond: Number((1000 / (benchmarkMs / 1000)).toFixed(1))
  }));

  const dailyManager = new GeoNamesQuotaManager(poolA, quotaConfig(10, 2));
  assert.equal((await dailyManager.admit('daily-limit')).allowed, true);
  assert.equal((await dailyManager.admit('daily-limit')).allowed, true);
  const dailyDenied = await dailyManager.admit('daily-limit');
  assert.equal(dailyDenied.allowed, false);
  assert.equal(dailyDenied.limitingWindow, 'daily');
  assert.equal(dailyDenied.hourly.remaining, 8);
  assert.equal(dailyDenied.daily.remaining, 0);

  const intersectingUsername = 'both-windows-limit';
  const seededWindows = await poolA.query(
    `INSERT INTO geonames_credit_reservations (account_key, reserved_at)
     VALUES
       ($1, clock_timestamp() - INTERVAL '20 minutes'),
       ($1, clock_timestamp() - INTERVAL '10 minutes'),
       ($1, clock_timestamp() - INTERVAL '23 hours')
     RETURNING reserved_at`,
    [accountKey(intersectingUsername)]
  );
  const sortedReservations = seededWindows.rows
    .map((row) => row.reserved_at.getTime())
    .sort((left, right) => left - right);
  const intersectionManager = new GeoNamesQuotaManager(poolA, quotaConfig(2, 3));
  const intersectingDenied = await intersectionManager.admit(intersectingUsername);
  const hourlyEligibleAt = sortedReservations[1] + 60 * 60 * 1000;
  const dailyEligibleAt = sortedReservations[0] + 24 * 60 * 60 * 1000;
  assert.equal(intersectingDenied.limitingWindow, 'daily');
  assert.equal(Date.parse(intersectingDenied.retryAt), dailyEligibleAt);
  assert.ok(dailyEligibleAt > hourlyEligibleAt);

  const expirationUsername = 'expired-credits';
  await poolA.query(
    `INSERT INTO geonames_credit_reservations (account_key, reserved_at)
     VALUES
       ($1, clock_timestamp() - INTERVAL '61 minutes'),
       ($1, clock_timestamp() - INTERVAL '25 hours')`,
    [accountKey(expirationUsername)]
  );
  const expirationManager = new GeoNamesQuotaManager(poolA, quotaConfig(1, 2));
  const beforeExpirationAdmission = await expirationManager.getStatus(expirationUsername);
  assert.equal(beforeExpirationAdmission.hourly.consumed, 0);
  assert.equal(beforeExpirationAdmission.daily.consumed, 1);
  assert.equal((await expirationManager.admit(expirationUsername)).allowed, true);

  const concurrencyConfig = quotaConfig(7, 20);
  const concurrencyManagerA = new GeoNamesQuotaManager(poolA, concurrencyConfig);
  const concurrencyManagerB = new GeoNamesQuotaManager(poolB, concurrencyConfig);
  const concurrentResults = await Promise.all(Array.from({ length: 28 }, (_, index) =>
    (index % 2 ? concurrencyManagerA : concurrencyManagerB).admit('shared-concurrent-account')
  ));
  assert.equal(concurrentResults.filter((result) => result.allowed).length, 7);
  assert.equal(concurrentResults.filter((result) => !result.allowed).length, 21);
  const sharedStatus = await concurrencyManagerB.getStatus('shared-concurrent-account');
  assert.equal(sharedStatus.hourly.consumed, 7);

  const dailyConcurrencyConfig = quotaConfig(20, 5);
  const dailyConcurrency = await Promise.all(Array.from({ length: 20 }, (_, index) =>
    (index % 2 ? new GeoNamesQuotaManager(poolA, dailyConcurrencyConfig)
      : new GeoNamesQuotaManager(poolB, dailyConcurrencyConfig))
      .admit('daily-concurrent-account')
  ));
  assert.equal(dailyConcurrency.filter((result) => result.allowed).length, 5);
  assert.equal(
    (await new GeoNamesQuotaManager(poolA, dailyConcurrencyConfig)
      .getStatus('daily-concurrent-account')).daily.consumed,
    5
  );

  const independentManager = new GeoNamesQuotaManager(poolA, quotaConfig(1, 1));
  assert.equal((await independentManager.admit('account-one')).allowed, true);
  assert.equal((await independentManager.admit('account-two')).allowed, true);
  assert.equal((await independentManager.admit('account-one')).allowed, false);
  assert.equal((await independentManager.admit('account-two')).allowed, false);

  const restartUsername = 'restart-persistent-account';
  const beforeRestart = new GeoNamesQuotaManager(poolA, quotaConfig(1, 2));
  assert.equal((await beforeRestart.admit(restartUsername)).allowed, true);
  const afterRestart = new GeoNamesQuotaManager(poolB, quotaConfig(1, 2));
  assert.equal((await afterRestart.getStatus(restartUsername)).hourly.consumed, 1);
  assert.equal((await afterRestart.admit(restartUsername)).allowed, false);

  const subprocessUsername = 'process-restart-account';
  const childScript = `
    const { Pool } = require('pg');
    const { GeoNamesQuotaManager } = require(process.env.GEONAMES_QUOTA_MANAGER_PATH);
    (async () => {
      const pool = new Pool({
        connectionString: process.env.GEONAMES_QUOTA_TEST_DATABASE_URL,
        options: '-c search_path=' + process.env.GEONAMES_QUOTA_TEST_SCHEMA
      });
      try {
        const manager = new GeoNamesQuotaManager(pool, {
          geonamesHourlyCreditLimit: 1,
          geonamesDailyCreditLimit: 2,
          geonamesQuotaCleanupBatchSize: 10
        });
        const admission = await manager.admit(process.env.GEONAMES_QUOTA_TEST_USERNAME);
        console.log(JSON.stringify({ allowed: admission.allowed }));
      } finally {
        await pool.end();
      }
    })().catch((error) => {
      console.error(error);
      process.exitCode = 1;
    });
  `;
  const childResult = execFileSync(process.execPath, ['-e', childScript], {
    encoding: 'utf8',
    env: {
      ...process.env,
      GEONAMES_QUOTA_MANAGER_PATH: require.resolve('../src/geonames-quota'),
      GEONAMES_QUOTA_TEST_SCHEMA: schema,
      GEONAMES_QUOTA_TEST_USERNAME: subprocessUsername
    }
  });
  assert.deepEqual(JSON.parse(childResult.trim()), { allowed: true });
  const afterProcessRestart = new GeoNamesQuotaManager(poolA, quotaConfig(1, 2));
  assert.equal((await afterProcessRestart.getStatus(subprocessUsername)).hourly.consumed, 1);
  assert.equal((await afterProcessRestart.admit(subprocessUsername)).allowed, false);

  const quotaLogs = [];
  const loggingManager = new GeoNamesQuotaManager(
    poolA,
    quotaConfig(1, 2),
    { warn: (fields, message) => quotaLogs.push({ fields, message }) }
  );
  const loggingUsername = 'never-log-this-account';
  await loggingManager.admit(loggingUsername);
  await loggingManager.admit(loggingUsername);
  await loggingManager.admit(loggingUsername);
  assert.equal(quotaLogs.length, 1);
  assert.equal(quotaLogs[0].fields.event, 'geonames.quota_admission_denied');
  assert.equal(quotaLogs[0].fields.hourlyConsumed, 1);
  assert.equal(quotaLogs[0].fields.hourlyRemaining, 0);
  assert.equal(typeof quotaLogs[0].fields.nextEligibleAt, 'string');
  assert.equal(JSON.stringify(quotaLogs).includes(loggingUsername), false);

  const retryManager = new GeoNamesQuotaManager(poolA, quotaConfig(2, 5));
  let retryAttempts = 0;
  const retryConfig = createGeoNamesConfig('transport-retries', retryManager, 1);
  const retryClient = createGeoNamesClient(retryConfig, async () => {
    retryAttempts += 1;
    return retryAttempts === 1
      ? new Response(JSON.stringify({ totalResultsCount: 0, geonames: [] }), { status: 503 })
      : new Response(JSON.stringify({ totalResultsCount: 0, geonames: [] }), { status: 200 });
  }, (resolve) => resolve());
  await retryClient.search({ country: 'NL' }, 0, 10);
  assert.equal(retryAttempts, 2);
  assert.equal((await retryManager.getStatus('transport-retries')).hourly.consumed, 2);

  const callbackUsername = 'pre-request-callback-failure';
  const callbackManager = new GeoNamesQuotaManager(poolA, quotaConfig(2, 5));
  let callbackFailureFetches = 0;
  const callbackFailureClient = createGeoNamesClient(
    createGeoNamesConfig(callbackUsername, callbackManager),
    async () => {
      callbackFailureFetches += 1;
      throw new Error('Failed request counter must prevent fetch');
    }
  );
  await assert.rejects(
    callbackFailureClient.search({ country: 'NL' }, 0, 10, {
      onRequest: async () => { throw new Error('Failed request counter'); }
    }),
    /Failed request counter/
  );
  assert.equal(callbackFailureFetches, 0);
  assert.equal((await callbackManager.getStatus(callbackUsername)).hourly.consumed, 0);

  const endpointUsername = 'all-used-endpoints';
  const endpointManager = new GeoNamesQuotaManager(poolA, quotaConfig(10, 10));
  const endpointClient = createGeoNamesClient(
    createGeoNamesConfig(endpointUsername, endpointManager),
    async (url) => {
      switch (new URL(url).pathname) {
        case '/searchJSON':
          return new Response(JSON.stringify({ totalResultsCount: 0, geonames: [] }));
        case '/countryInfoJSON':
          return new Response(JSON.stringify({ geonames: [{ countryCode: 'NL' }] }));
        case '/getJSON':
          return new Response(JSON.stringify({ geonameId: 123 }));
        case '/childrenJSON':
          return new Response(JSON.stringify({ totalResultsCount: 0, geonames: [] }));
        default:
          throw new Error('Unexpected mocked GeoNames endpoint');
      }
    }
  );
  await endpointClient.search({ country: 'NL' }, 0, 10);
  await endpointClient.countryInfo('NL');
  await endpointClient.getGeoname(123);
  await endpointClient.children(123, 0, 10);
  assert.equal((await endpointManager.getStatus(endpointUsername)).hourly.consumed, 4);

  const cacheUsername = 'cached-city';
  const cacheManager = new GeoNamesQuotaManager(poolA, quotaConfig());
  let cacheFetches = 0;
  const cacheClient = createGeoNamesClient(
    createGeoNamesConfig(cacheUsername, cacheManager),
    async () => {
      cacheFetches += 1;
      throw new Error('Cached city lookup must not reach GeoNames');
    }
  );
  const cachedCityDiscovery = createCityDiscovery({
    repository: {
      getCitySearch: async () => ({
        result: { status: 'not_found', city: 'Nowhere' },
        provider_request_count: 1,
        fetched_at: new Date()
      })
    },
    geonames: cacheClient,
    config: createGeoNamesConfig(cacheUsername, cacheManager)
  });
  assert.equal((await cachedCityDiscovery.discover({ city: 'Nowhere' })).cache.hit, true);
  assert.equal(cacheFetches, 0);
  assert.equal((await cacheManager.getStatus(cacheUsername)).hourly.consumed, 0);

  const deniedUsername = 'denied-no-fetch';
  const deniedManager = new GeoNamesQuotaManager(poolA, quotaConfig(1, 2));
  assert.equal((await deniedManager.admit(deniedUsername)).allowed, true);
  let deniedFetches = 0;
  const deniedClient = createGeoNamesClient(
    createGeoNamesConfig(deniedUsername, deniedManager),
    async () => {
      deniedFetches += 1;
      throw new Error('Denied request must not reach GeoNames');
    }
  );
  await assert.rejects(
    deniedClient.search({ country: 'NL' }, 0, 10),
    (error) => error instanceof GeoNamesQuotaWaitError &&
      error.limitingWindow === 'hourly' &&
      Date.parse(error.retryAt) > Date.parse(error.serverTime)
  );
  assert.equal(deniedFetches, 0);

  const quotaStatusApp = createApp({
    repository: { ping: async () => {} },
    service: { getQuotaStatus: () => defaultManager.getStatus('exact-hourly-limit') },
    config: { geonamesUsername: 'test-user' },
    logger: false
  });
  await quotaStatusApp.ready();
  const quotaStatusResponse = await quotaStatusApp.inject({ method: 'GET', url: '/quota' });
  assert.equal(quotaStatusResponse.statusCode, 200);
  assert.equal(quotaStatusResponse.json().hourly.consumed, 1000);
  assert.equal(quotaStatusResponse.json().hourly.remaining, 0);
  await quotaStatusApp.close();

  const cleanupUsername = 'bounded-cleanup';
  await poolA.query(
    `INSERT INTO geonames_credit_reservations (account_key, reserved_at)
     VALUES
       ($1, clock_timestamp() - INTERVAL '25 hours'),
       ($1, clock_timestamp() - INTERVAL '26 hours'),
       ($1, clock_timestamp() - INTERVAL '27 hours'),
       ($1, clock_timestamp() - INTERVAL '23 hours')`,
    [accountKey(cleanupUsername)]
  );
  const cleanupManager = new GeoNamesQuotaManager(poolA, quotaConfig(10, 10, 1));
  assert.equal((await cleanupManager.admit(cleanupUsername)).allowed, true);
  const staleRows = await poolA.query(
    `SELECT COUNT(*)::integer AS count FROM geonames_credit_reservations
     WHERE account_key = $1
       AND reserved_at <= clock_timestamp() - INTERVAL '24 hours'`,
    [accountKey(cleanupUsername)]
  );
  assert.equal(staleRows.rows[0].count, 2);
  const cleanupStatus = await cleanupManager.getStatus(cleanupUsername);
  assert.equal(cleanupStatus.daily.consumed, 2);

  const brokenSchema = `geo_quota_missing_${randomUUID().replaceAll('-', '')}`;
  const brokenPool = new Pool({
    connectionString: databaseUrl,
    max: 1,
    options: `-c search_path=${brokenSchema}`
  });
  t.after(() => brokenPool.end());
  const brokenManager = new GeoNamesQuotaManager(brokenPool, quotaConfig());
  let databaseFailureFetches = 0;
  const databaseFailureClient = createGeoNamesClient(
    createGeoNamesConfig('database-failure', brokenManager),
    async () => {
      databaseFailureFetches += 1;
      throw new Error('Database failure must fail closed');
    }
  );
  await assert.rejects(
    databaseFailureClient.search({ country: 'NL' }, 0, 10),
    /geonames_credit_reservations/
  );
  assert.equal(databaseFailureFetches, 0);
});
