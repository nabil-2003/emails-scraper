'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs/promises');
const fsSync = require('node:fs');
const path = require('node:path');
const http = require('node:http');
const { execFileSync } = require('node:child_process');
const { randomUUID } = require('node:crypto');
const { Pool } = require('pg');
const { loadConfig } = require('../src/config');
const { EmailExtractorRepository, runMigrations } = require('../src/repository');
const { ExtractionService } = require('../src/service');
const { SsrfGuard } = require('../src/security');

const databaseUrl = process.env.T13_DATABASE_URL || process.env.DATABASE_URL;
const enabled = process.env.T13_ISOLATED_DATABASE === '1' && Boolean(databaseUrl);
const useChromium = process.env.T13_USE_CHROMIUM === '1';
const wait = ms => new Promise(resolve => setTimeout(resolve, ms));

function chromiumMemoryMiB() {
  const lines = execFileSync('ps', ['-eo', 'pid=,ppid=,rss=,comm='], { encoding: 'utf8' }).trim().split('\n');
  const processes = new Map(lines.map(line => {
    const [pid, ppid, rss, ...name] = line.trim().split(/\s+/);
    return [Number(pid), { ppid: Number(ppid), rss: Number(rss), name: name.join(' ') }];
  }));
  let totalKiB = 0;
  let proportionalKiB = 0;
  for (const [pid, entry] of processes) {
    if (!/chrom(e|ium)/i.test(entry.name)) continue;
    let parent = entry.ppid;
    while (parent && parent !== process.pid && processes.has(parent) && parent !== pid) {
      parent = processes.get(parent).ppid;
    }
    if (parent === process.pid) {
      totalKiB += entry.rss;
      try {
        const match = fsSync.readFileSync(`/proc/${pid}/smaps_rollup`, 'utf8').match(/^Pss:\s+(\d+) kB/m);
        if (match) proportionalKiB += Number(match[1]);
      } catch { /* A short-lived renderer may exit during the sample. */ }
    }
  }
  return { rssMiB: +(totalKiB / 1024).toFixed(2), pssMiB: +(proportionalKiB / 1024).toFixed(2) };
}

test('persisted extraction jobs recover incrementally across repeated real PostgreSQL workloads',
  { skip: !enabled, timeout: 90000 }, async () => {
    assert.equal(typeof global.gc, 'function', 'run this measurement with --expose-gc');
    const pool = new Pool({ connectionString: databaseUrl, max: 10 });
    const server = http.createServer(async (request, response) => {
      const pathname = new URL(request.url, 'http://localhost').pathname;
      const id = Number(pathname.split('/').pop());
      if (id === 40 && pathname.startsWith('/site/')) await wait(1200);
      const body = useChromium && id % 4 === 0
        ? `<html><body><div id="root"></div><script>setTimeout(() => { document.getElementById('root').innerHTML = '<a href="mailto:contact${id}@fixture.ma">Contact</a>'; }, 50)</script></body></html>`
        : `<html><body><h1>Clinic ${id}</h1><a href="mailto:contact${id}@fixture.ma">Contact</a>${'Clinic services. '.repeat(2000)}</body></html>`;
      response.writeHead(200, { 'content-type': 'text/html' });
      response.end(body);
    });
    await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
    const port = server.address().port;
    let service;
    const metrics = [];
    const jobIds = [];
    let peakJobs = 0;
    const simulatedLoad = { cpuRatio: 0.2, memoryRatio: 0.2, heapRatio: 0.2,
      latencyBudgetMs: 10000 };
    const sample = label => {
      global.gc();
      const m = process.memoryUsage();
      const chromiumMemory = chromiumMemoryMiB();
      const row = { label, heapMiB: +(m.heapUsed / 1048576).toFixed(2),
        rssMiB: +(m.rss / 1048576).toFixed(2), externalMiB: +(m.external / 1048576).toFixed(2),
        chromiumRssMiB: chromiumMemory.rssMiB, chromiumPssMiB: chromiumMemory.pssMiB,
        activeJobs: service?.jobLoops.size || 0, controls: service?.jobControls.size || 0 };
      metrics.push(row);
      return row;
    };
    try {
      await pool.query('CREATE SCHEMA IF NOT EXISTS deduplication');
      await pool.query(await fs.readFile(path.join(__dirname, '../../deduplication/db/migrations/001_deduplication.sql'), 'utf8'));
      await runMigrations(pool);
      const repo = new EmailExtractorRepository(pool);
      const config = loadConfig({ EXTRACTOR_ALLOW_PRIVATE_NETWORK: 'true',
        EXTRACTOR_HTTP_CONCURRENCY: '3', EXTRACTOR_HTTP_MIN_CONCURRENCY: '1',
        EXTRACTOR_DNS_CONCURRENCY: '2', EXTRACTOR_DNS_MIN_CONCURRENCY: '1',
        EXTRACTOR_BROWSER_CONCURRENCY: '1', EXTRACTOR_BROWSER_FALLBACK: 'false',
        EXTRACTOR_BROWSER_SETTLE_MS: '100',
        EXTRACTOR_MAX_DEPTH: '0', EXTRACTOR_ADAPTIVE_CONCURRENCY: 'false',
        EXTRACTOR_DOMAIN_MIN_DELAY_MS: '0', EXTRACTOR_CACHE_FRESHNESS_HOURS: '0' });
      config.browserFallback = useChromium;
      config.installChromiumDohPolicy = false;
      const dnsValidator = { pool: { maybeAdjust() {} }, snapshot: () => ({}),
        validateEmail: async email => ({ status: 'domain_valid', reason: 'mx_present',
          syntaxValid: true, domain: email.split('@')[1], dnsStatus: 'ok', mxStatus: 'present',
          mailRoute: 'mx', mxRecords: [{ priority: 10, exchange: 'mx.fixture.ma' }] }) };
      const createService = () => {
        const current = new ExtractionService({ repository: repo, config, maxConcurrentJobs: 2,
          guard: new SsrfGuard({ allowPrivateNetwork: true }), dnsValidator,
          loadProvider: () => simulatedLoad });
        current.httpPool.adaptive = true;
        current.httpPool.loadProvider = () => simulatedLoad;
        current.httpPool.intervalMs = 250;
        const dispatch = current.dispatchJobs.bind(current);
        current.dispatchJobs = async () => {
          await dispatch();
          peakJobs = Math.max(peakJobs, current.jobLoops.size);
        };
        return current;
      };
      const createWave = async (first, count) => {
        const ids = [];
        for (let index = first; index < first + count; index++) {
          const businessId = randomUUID();
          const websiteId = randomUUID();
          const url = `http://127.0.0.1:${port}/site/${index}`;
          await pool.query(`INSERT INTO deduplication.businesses
            (business_id, canonical_name, normalized_name, status) VALUES ($1,$2,$3,'active')`,
          [businessId, `Clinic ${index}`, `clinic ${index}`]);
          await pool.query(`INSERT INTO deduplication.websites
            (website_id, normalized_url, hostname, registered_domain, scheme, path)
            VALUES ($1,$2,'127.0.0.1','fixture.ma','http',$3)`,
          [websiteId, url, `/site/${index}`]);
          await pool.query(`INSERT INTO deduplication.business_websites
            (business_id, website_id, normalized_url) VALUES ($1,$2,$3)`, [businessId, websiteId, url]);
          const created = await service.createJob({ mode: 'backfill', filters: { websiteId } });
          ids.push(created.job.job_id);
          jobIds.push(created.job.job_id);
        }
        return ids;
      };
      const waitForWave = async ids => {
        const started = Date.now();
        for (;;) {
          const jobs = await pool.query('SELECT job_id, status FROM email_extractor.jobs WHERE job_id = ANY($1::uuid[])', [ids]);
          if (jobs.rows.every(row => row.status === 'completed') && jobs.rows.length === ids.length) break;
          if (Date.now() - started > 40000) throw new Error(`Wave stalled: ${JSON.stringify(jobs.rows)}`);
          await wait(50);
        }
        await service.waitForIdle(3000);
        assert.equal(service.jobLoops.size, 0);
        assert.equal(service.jobControls.size, 0);
      };
      sample('baseline');
      service = createService();
      const first = await createWave(0, 8);
      await service.start();
      const t0 = Date.now();
      await waitForWave(first);
      sample('wave1');
      await service.stop();
      service = createService();
      const second = await createWave(8, 8);
      await pool.query(`UPDATE email_extractor.website_tasks SET status = 'running',
        lease_owner = 'dead-worker', lease_expires_at = NOW() + INTERVAL '1 hour' WHERE job_id = $1`, [second[0]]);
      await pool.query(`UPDATE email_extractor.page_tasks SET status = 'running',
        lease_owner = 'dead-worker', lease_expires_at = NOW() + INTERVAL '1 hour' WHERE job_id = $1`, [second[0]]);
      await service.start();
      await waitForWave(second);
      sample('wave2-recovered');
      const third = await createWave(16, 8);
      await waitForWave(third);
      sample('wave3');
      const fourth = await createWave(24, 8);
      await waitForWave(fourth);
      sample('wave4');
      const fifth = await createWave(32, 8);
      await waitForWave(fifth);
      sample('wave5');
      const completed = await pool.query(`SELECT COUNT(*)::int AS count FROM email_extractor.jobs
        WHERE job_id = ANY($1::uuid[]) AND status = 'completed'`, [jobIds]);
      const pages = await pool.query(`SELECT COUNT(*)::int AS count FROM email_extractor.page_tasks
        WHERE job_id = ANY($1::uuid[]) AND status = 'completed'`, [jobIds]);
      const browserPages = await pool.query(`SELECT COUNT(*)::int AS count FROM email_extractor.page_tasks
        WHERE job_id = ANY($1::uuid[]) AND fetch_method = 'browser'`, [jobIds]);
      assert.equal(completed.rows[0].count, 40);
      assert.equal(pages.rows[0].count, 40);
      if (useChromium) {
        assert.ok(browserPages.rows[0].count > 0);
        assert.ok(metrics.slice(1, 6).some(row => row.chromiumRssMiB > 0));
      }
      assert.ok(peakJobs <= 2);
      assert.ok(metrics[5].heapMiB < metrics[1].heapMiB + 5,
        `retained heap grew across completed waves: ${JSON.stringify(metrics)}`);
      const jobsPerSecond = +(40 / ((Date.now() - t0) / 1000)).toFixed(2);
      const pauseWave = await createWave(40, 1);
      const pauseJobId = pauseWave[0];
      const pauseStarted = Date.now();
      let pageBeforePause;
      for (;;) {
        const row = await pool.query(`SELECT page_task_id, status, lease_generation
          FROM email_extractor.page_tasks WHERE job_id = $1`, [pauseJobId]);
        pageBeforePause = row.rows[0];
        if (pageBeforePause?.status === 'running') break;
        if (Date.now() - pauseStarted > 5000) throw new Error('Pause fixture was not admitted');
        await wait(10);
      }
      assert.equal((await service.pauseJob(pauseJobId)).status, 'paused');
      assert.equal(await service.waitForJob(pauseJobId, 5000), true);
      const pausedPage = await pool.query(`SELECT page_task_id, status FROM email_extractor.page_tasks
        WHERE job_id = $1`, [pauseJobId]);
      assert.equal(pausedPage.rows[0].page_task_id, pageBeforePause.page_task_id);
      assert.equal(pausedPage.rows[0].status, 'pending');
      await service.resumeJob(pauseJobId);
      await waitForWave(pauseWave);
      const resumedPage = await pool.query(`SELECT page_task_id, status, lease_generation
        FROM email_extractor.page_tasks WHERE job_id = $1`, [pauseJobId]);
      assert.equal(resumedPage.rows[0].page_task_id, pageBeforePause.page_task_id);
      assert.equal(resumedPage.rows[0].status, 'completed');
      assert.ok(Number(resumedPage.rows[0].lease_generation) > Number(pageBeforePause.lease_generation));
      simulatedLoad.heapRatio = 0.9;
      await wait(300);
      await service.dispatchJobs();
      const reducedCapacity = service.httpPool.snapshot().limit;
      assert.ok(reducedCapacity < config.httpConcurrency);
      const pressureWave = await createWave(41, 1);
      await wait(200);
      assert.equal((await repo.getJob(pressureWave[0])).status, 'queued');
      simulatedLoad.heapRatio = 0.2;
      const recoveryDeadline = Date.now() + service.httpPool.intervalMs * 4;
      while (service.httpPool.snapshot().limit <= reducedCapacity && Date.now() < recoveryDeadline) {
        await service.dispatchJobs();
        await wait(25);
      }
      assert.ok(service.httpPool.snapshot().limit > reducedCapacity,
        JSON.stringify({ reducedCapacity, pool: service.httpPool.snapshot(), simulatedLoad }));
      await waitForWave(pressureWave);
      await service.stop();
      const largeBusinessId = randomUUID();
      await pool.query(`INSERT INTO deduplication.businesses
        (business_id, canonical_name, normalized_name, status) VALUES ($1,'Large fixture','large fixture','active')`,
      [largeBusinessId]);
      for (let index = 0; index < 260; index++) {
        const websiteId = randomUUID();
        const url = `http://127.0.0.1:${port}/large/${index}`;
        await pool.query(`INSERT INTO deduplication.websites
          (website_id, normalized_url, hostname, registered_domain, scheme, path)
          VALUES ($1,$2,'127.0.0.1','fixture.ma','http',$3)`,
        [websiteId, url, `/large/${index}`]);
        await pool.query(`INSERT INTO deduplication.business_websites
          (business_id, website_id, normalized_url) VALUES ($1,$2,$3)`,
        [largeBusinessId, websiteId, url]);
      }
      sample('before-large-plan');
      const largePlan = await repo.createJob({ jobId: randomUUID(), mode: 'backfill',
        filters: { businessId: largeBusinessId }, batchSize: 100, maxAttempts: 3 });
      assert.equal(largePlan.websiteCount, 260);
      const planned = await pool.query(`SELECT COUNT(*)::int AS count FROM email_extractor.website_tasks
        WHERE job_id = $1`, [largePlan.job.job_id]);
      assert.equal(planned.rows[0].count, 260);
      sample('after-large-plan');
      assert.ok(metrics[7].heapMiB < metrics[6].heapMiB + 5);
      console.log(JSON.stringify({ t13MemoryMeasurements: metrics, completedJobs: 40,
        completedPages: pages.rows[0].count, peakJobs,
        browserPages: browserPages.rows[0].count,
        pauseResumeCheckpointPreserved: true,
        pressureAdmissionRecovered: true,
        plannedWebsites: largePlan.websiteCount,
        jobsPerSecond }));
    } finally {
      await service?.stop().catch(() => {});
      await new Promise(resolve => server.close(resolve));
      await pool.end();
    }
  });
