'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { Pool } = require('pg');
const { Repository, runMigrations } = require('../src/repository');
const { createGeoNamesClient } = require('../src/geonames');
const { createDiscoveryService } = require('../src/service');
const { createApp } = require('../src/app');
const { loadConfig } = require('../src/config');

test('GeoNames code 19 persists a shared cooldown and resumes the same job from its page checkpoint',
  { skip: !process.env.T16_DATABASE_URL }, async () => {
    const schema = `t16_${randomUUID().replaceAll('-', '')}`;
    const admin = new Pool({ connectionString: process.env.T16_DATABASE_URL });
    await admin.query(`CREATE SCHEMA ${schema}`);
    const pool = new Pool({ connectionString: process.env.T16_DATABASE_URL,
      options: `-c search_path=${schema}`, max: 8 });
    const config = loadConfig({ DATABASE_URL: process.env.T16_DATABASE_URL,
      GEONAMES_USERNAME: 't16-shared-account', GEONAMES_BASE_URL: 'https://fixture.invalid',
      GEONAMES_PAGE_SIZE: '1', GEONAMES_MAX_START_ROW: '10',
      GEONAMES_RATE_INTERVAL_MS: '0', GEONAMES_RETRY_ATTEMPTS: '0' });
    let instant = new Date('2026-01-01T00:00:00.000Z');
    const clock = { now: () => instant };
    const calls = [];
    let quotas = 2;
    let adminQuota = 0;
    let multipleAdmins = false;
    const place = (id) => ({ geonameId: id, name: `Place ${id}`, countryCode: 'AD',
      countryName: 'Andorra', fcl: 'P', fcode: 'PPL', lat: '1', lng: '1',
      adminCode1: '01', population: '10' });
    const region = { geonameId: 9001, name: 'Region', countryCode: 'AD', fcl: 'A',
      fcode: 'ADM1', adminCode1: '01' };
    const transport = async (url) => {
      const request = new URL(url);
      const params = request.searchParams;
      calls.push({ endpoint: request.pathname, start: Number(params.get('startRow')),
        featureCode: params.get('featureCode'), adminCode1: params.get('adminCode1'),
        country: params.get('country') });
      let payload;
      if (request.pathname.endsWith('/countryInfoJSON')) {
        payload = { geonames: [{ countryCode: params.get('country'), countryName: 'Andorra',
          north: 2, south: 0, east: 2, west: 0 }] };
      } else if (params.get('country') !== 'AD') {
        payload = { totalResultsCount: 0, geonames: [] };
      } else if (params.get('featureCode') === 'ADM1') {
        const start = Number(params.get('startRow'));
        if (start === 1 && adminQuota > 0) {
          adminQuota -= 1;
          payload = { status: { value: 19, message: 'request rejected' } };
        } else {
          const rows = multipleAdmins
            ? [region, { ...region, geonameId: 9002, adminCode1: '02' }]
            : [region];
          payload = { totalResultsCount: rows.length,
            geonames: rows.slice(start, start + Number(params.get('maxRows'))) };
        }
      } else if (params.get('featureCode')) {
        payload = { totalResultsCount: 0, geonames: [] };
      } else if (params.get('adminCode1') === '01') {
        if (Number(params.get('startRow')) === 1 && quotas > 0) {
          quotas -= 1;
          payload = { status: { value: 19, message: 'request rejected' } };
        } else {
          const rows = [place(101), place(102)];
          const start = Number(params.get('startRow'));
          payload = { totalResultsCount: 2,
            geonames: rows.slice(start, start + Number(params.get('maxRows'))) };
        }
      } else if (params.get('adminCode1') === '00') {
        payload = { totalResultsCount: 0, geonames: [] };
      } else {
        payload = { totalResultsCount: 2, geonames: [place(101)] };
      }
      return { ok: true, status: 200, json: async () => payload };
    };
    const repository = new Repository(pool);
    const logger = { info() {}, warn() {}, error() {} };
    const makeService = () => {
      const geonames = createGeoNamesClient(config, transport, setTimeout, { repository, clock });
      return createDiscoveryService({ repository, geonames, config, logger, clock });
    };
    let service;
    try {
      await runMigrations(pool);
      service = makeService();
      const submitted = await service.discover({ country: 'AD' });
      const status = await waitFor(service, submitted.jobId, 'waiting_provider');
      assert.equal(status.retryAt.getTime(), instant.getTime() + 3_600_000);
      assert.equal(status.pendingPartitions, 1);
      assert.equal(status.retrievedValidLocations, 1);
      const checkpoint = await pool.query(
        `SELECT next_start_row, status FROM discovery_partitions
         WHERE discovery_job_id = $1 AND query->>'adminCode1' = '01' AND query->>'featureClass' = 'P'`,
        [submitted.jobId]);
      assert.equal(Number(checkpoint.rows[0].next_start_row), 1);
      assert.notEqual(checkpoint.rows[0].status, 'failed');
      const before = calls.length;
      const other = await service.discover({ country: 'FR' });
      assert.equal(other.status, 'waiting_provider');
      assert.equal((await service.getStatus(other.jobId)).retryAt.getTime(), status.retryAt.getTime());
      const separateQuota = await repository.createOrGetJob({ id: randomUUID(),
        countryCode: 'BE', countryName: 'Belgium', refresh: false,
        providerKey: 'other-geonames-account' });
      assert.equal(separateQuota.job.status, 'queued');
      assert.equal((await repository.listResumableJobs('other-geonames-account', clock.now()))
        .some((job) => job.id === separateQuota.job.id), true);
      assert.equal(await repository.getProviderCooldown('other-geonames-account', clock.now()), null);
      assert.equal(await service.resumePendingJobs(), 0);
      await assert.rejects(() => createGeoNamesClient(config, transport, setTimeout,
        { repository, clock }).search({ country: 'FR', featureClass: 'P' }),
      (error) => error.code === 'PROVIDER_QUOTA_EXCEEDED' &&
        error.retryAt.getTime() === status.retryAt.getTime());
      assert.equal(calls.length, before);
      const cityApp = createApp({ repository, service, config, logger: false });
      const cityWaiting = await cityApp.inject({ method: 'POST', url: '/discover/city',
        payload: { country: 'AD', city: 'Andorra la Vella' } });
      assert.equal(cityWaiting.statusCode, 503);
      assert.equal(cityWaiting.json().error, 'PROVIDER_QUOTA_EXCEEDED');
      assert.equal(new Date(cityWaiting.json().retryAt).getTime(), status.retryAt.getTime());
      await cityApp.close();

      await service.shutdown();
      service = makeService();
      assert.equal(await service.resumePendingJobs(), 0);
      instant = new Date(status.retryAt.getTime() + 1);
      assert.equal(await service.resumePendingJobs(), 2);
      const second = await waitFor(service, submitted.jobId, 'waiting_provider',
        (value) => value.retryAt > status.retryAt);
      assert.equal(second.retryAt.getTime(), instant.getTime() + 3_600_000);
      assert.equal(second.retrievedValidLocations, 1);
      await service.shutdown();
      service = makeService();
      // FR can finish before AD establishes the second shared cooldown.
      // Both interleavings are valid; only unfinished jobs need rescheduling.
      const otherAlreadyComplete = (await repository.getJob(other.jobId)).status === 'complete';
      instant = new Date(second.retryAt.getTime() + 1);
      assert.equal(await service.resumePendingJobs(), otherAlreadyComplete ? 1 : 2);
      const complete = await waitFor(service, submitted.jobId, 'complete');
      await waitFor(service, other.jobId, 'complete');
      assert.equal(complete.publishedJobId, submitted.jobId);
      assert.equal(complete.retrievedValidLocations, 2);
      assert.equal((await repository.getPublishedCountry('AD')).published_job_id, submitted.jobId);
      assert.equal((await service.discover({ country: 'AD' })).cached, true);
      assert.equal(calls.filter((call) => call.country === 'AD' && call.featureCode === null &&
        call.adminCode1 === '01' && call.start === 0).length, 1);
      const app = createApp({ repository, service, config, logger: false });
      const published = await app.inject({ method: 'GET', url: '/countries/AD/places' });
      assert.equal(published.statusCode, 200);
      assert.equal(published.json().total, 2);
      await app.close();

      multipleAdmins = true;
      adminQuota = 1;
      const refresh = await service.discover({ country: 'AD', refresh: true });
      assert.equal(refresh.cached, false);
      const adminWaiting = await waitFor(service, refresh.jobId, 'waiting_provider');
      assert.equal((await service.discover({ country: 'AD' })).jobId, submitted.jobId);
      const adminPage = await pool.query(
        'SELECT next_start_row FROM administrative_region_pages WHERE discovery_job_id = $1',
        [refresh.jobId]);
      assert.equal(Number(adminPage.rows[0].next_start_row), 1);
      await service.shutdown();
      service = makeService();
      instant = new Date(adminWaiting.retryAt.getTime() + 1);
      assert.equal(await service.resumePendingJobs(), 1);
      const refreshed = await waitFor(service, refresh.jobId, 'complete');
      assert.equal(refreshed.publishedJobId, refresh.jobId);
      assert.equal(refreshed.retrievedValidLocations, 2);
      assert.equal(calls.filter((call) => call.country === 'AD' &&
        call.featureCode === 'ADM1' && call.start === 0).length, 2);
    } finally {
      if (service) await service.shutdown();
      await pool.end();
      await admin.query(`DROP SCHEMA ${schema} CASCADE`);
      await admin.end();
    }
  });

async function waitFor(service, jobId, target, predicate = () => true) {
  let latest;
  for (let attempt = 0; attempt < 200; attempt += 1) {
    const status = await service.getStatus(jobId);
    latest = status;
    if (status.status === target && predicate(status)) return status;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error(`Job ${jobId} did not reach ${target}: ${JSON.stringify(latest)}`);
}
