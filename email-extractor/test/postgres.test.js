'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const http = require('node:http');
const { Pool } = require('pg');
const { randomUUID } = require('node:crypto');

const { loadConfig } = require('../src/config');
const { EmailExtractorRepository, runMigrations } = require('../src/repository');
const { createExtractionService } = require('../src/service');
const { createApp } = require('../src/app');
const { SsrfGuard } = require('../src/security');
const { DnsValidator } = require('../src/dns');

const skip = !process.env.DATABASE_URL;
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function page(title, body, { head = '', lang = 'fr' } = {}) {
  return `<!doctype html><html lang="${lang}"><head><meta charset="utf-8"><title>${title}</title>${head}</head><body>${body}</body></html>`;
}

function fakeResolver() {
  return {
    async resolveMx(domain) {
      if (domain === 'nomx.ma') { const error = new Error('no mx'); error.code = 'ENODATA'; throw error; }
      if (domain === 'tempfail.ma') { const error = new Error('servfail'); error.code = 'ESERVFAIL'; throw error; }
      if (domain === 'invalid.ma') { const error = new Error('nx'); error.code = 'ENOTFOUND'; throw error; }
      if (domain === 'nullmx.ma') return [{ priority: 0, exchange: '' }];
      return [{ priority: 10, exchange: `mx.${domain}` }];
    },
    async resolve4(domain) {
      if (domain === 'nomx.ma') { const error = new Error('none'); error.code = 'ENODATA'; throw error; }
      const error = new Error('none'); error.code = 'ENODATA'; throw error;
    },
    async resolve6() {
      const error = new Error('none'); error.code = 'ENODATA'; throw error;
    }
  };
}

function testConfig(overrides = {}) {
  return loadConfig({
    EXTRACTOR_ALLOW_PRIVATE_NETWORK: 'true',
    EXTRACTOR_HTTP_CONCURRENCY: '6',
    EXTRACTOR_HTTP_MIN_CONCURRENCY: '1',
    EXTRACTOR_BROWSER_CONCURRENCY: '1',
    EXTRACTOR_DNS_CONCURRENCY: '4',
    EXTRACTOR_DOMAIN_CONCURRENCY: '4',
    EXTRACTOR_DOMAIN_MIN_DELAY_MS: '0',
    EXTRACTOR_RETRY_BASE_MS: '20',
    EXTRACTOR_MAX_RETRY_DELAY_MS: '100',
    EXTRACTOR_MAX_ATTEMPTS: '3',
    EXTRACTOR_REQUEST_TIMEOUT_MS: '4000',
    EXTRACTOR_CONNECT_TIMEOUT_MS: '1000',
    EXTRACTOR_MAX_PAGES_PER_WEBSITE: '10',
    EXTRACTOR_MAX_DEPTH: '2',
    EXTRACTOR_MAX_RESPONSE_BYTES: '30000',
    EXTRACTOR_CACHE_FRESHNESS_HOURS: '1',
    EXTRACTOR_BROWSER_FALLBACK: 'true',
    EXTRACTOR_BROWSER_NAVIGATION_TIMEOUT_MS: '8000',
    EXTRACTOR_BROWSER_SETTLE_MS: '100',
    EXTRACTOR_VALIDATION_RETRY_SECONDS: '300',
    EXTRACTOR_ADAPTIVE_CONCURRENCY: 'false',
    ...overrides
  });
}

function createService(pool, config, options = {}) {
  const repository = options.repository || new EmailExtractorRepository(pool);
  const guard = options.guard || new SsrfGuard({ allowPrivateNetwork: config.allowPrivateNetwork });
  const dnsValidator = options.dnsValidator || new DnsValidator({
    repository,
    config,
    resolver: fakeResolver()
  });
  const service = createExtractionService({
    repository,
    config,
    guard,
    dnsValidator,
    logger: options.logger || null,
    ...(options.serviceOptions || {})
  });
  return { repository, service };
}

async function waitFor(predicate, { timeoutMs = 30000, intervalMs = 40, label = 'condition' } = {}) {
  const started = Date.now();
  while (Date.now() - started < timeoutMs) {
    const value = await predicate();
    if (value) return value;
    await sleep(intervalMs);
  }
  throw new Error(`Timed out waiting for ${label}`);
}

async function waitForJobDone(repository, jobId, { timeoutMs = 40000, allowed = ['completed', 'failed', 'paused'] } = {}) {
  return waitFor(async () => {
    const job = await repository.getJob(jobId);
    if (job && allowed.includes(job.status)) return job;
    return null;
  }, { timeoutMs, label: `job ${jobId}` });
}

class Fixture {
  constructor(pool, label) {
    this.pool = pool;
    this.label = label;
    this.city = `Testville ${label} ${randomUUID().slice(0, 8)}`;
    this.sourceSessionId = randomUUID();
    this.businessIds = [];
    this.websiteIds = [];
    this.jobIds = [];
    this.domains = new Set();
  }

  async addBusiness(name, overrides = {}) {
    const businessId = randomUUID();
    await this.pool.query(
      `INSERT INTO deduplication.businesses
        (business_id, canonical_name, normalized_name, country_code, city, normalized_city,
         address, phone_primary, place_id_primary, place_id_reliable, latitude, longitude,
         category, source_coverage_ids, status)
       VALUES ($1, $2, $3, 'MA', $4, $5, $6, $7, $8, FALSE, 31.63, -8.0, $9, $10::jsonb, 'active')`,
      [
        businessId,
        name,
        name.toLowerCase(),
        this.city,
        this.city.toLowerCase().replace(/\s+/g, ' '),
        overrides.address || '12 Rue de Test, Marrakech',
        overrides.phone || '+212600000000',
        overrides.placeId || null,
        overrides.category || 'Dentist',
        JSON.stringify([this.sourceSessionId])
      ]
    );
    this.businessIds.push(businessId);
    return businessId;
  }

  async addWebsite(rawUrl, domain, businessIds, { isSocial = false } = {}) {
    const websiteId = randomUUID();
    const url = new URL(rawUrl);
    this.domains.add(domain);
    await this.pool.query(
      `INSERT INTO deduplication.websites
        (website_id, normalized_url, hostname, registered_domain, scheme, path, query,
         is_social, extraction_status, observation_count)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'pending', 1)`,
      [
        websiteId, rawUrl, url.hostname, domain, url.protocol.replace(':', ''),
        url.pathname || '/', url.search || null, Boolean(isSocial)
      ]
    );
    this.websiteIds.push(websiteId);
    for (const businessId of businessIds) {
      await this.pool.query(
        `INSERT INTO deduplication.business_websites
          (business_id, website_id, raw_url, normalized_url, is_primary)
         VALUES ($1, $2, $3, $4, TRUE)`,
        [businessId, websiteId, rawUrl, rawUrl]
      );
    }
    return websiteId;
  }

  async cleanup(baseUrl = null) {
    const pool = this.pool;
    const websiteIds = this.websiteIds;
    const businessIds = this.businessIds;
    const jobIds = new Set(this.jobIds);
    if (websiteIds.length) {
      const tasks = await pool.query(
        `SELECT DISTINCT job_id FROM email_extractor.website_tasks WHERE website_id = ANY($1::uuid[])`,
        [websiteIds]
      );
      for (const row of tasks.rows) jobIds.add(row.job_id);
    }
    const jobs = [...jobIds];
    const emails = websiteIds.length
      ? await pool.query(
        `SELECT DISTINCT email_id FROM email_extractor.email_observations WHERE website_id = ANY($1::uuid[])`,
        [websiteIds]
      )
      : { rows: [] };
    const emailIds = emails.rows.map((row) => row.email_id);
    if (jobs.length) {
      await pool.query(`DELETE FROM email_extractor.anomalies WHERE job_id = ANY($1::uuid[])`, [jobs]);
      await pool.query(`DELETE FROM email_extractor.email_validations WHERE job_id = ANY($1::uuid[])`, [jobs]);
    }
    if (websiteIds.length) {
      await pool.query(`DELETE FROM email_extractor.anomalies WHERE website_id = ANY($1::uuid[])`, [websiteIds]);
      await pool.query(`DELETE FROM email_extractor.business_emails WHERE website_id = ANY($1::uuid[])`, [websiteIds]);
      await pool.query(`DELETE FROM email_extractor.website_emails WHERE website_id = ANY($1::uuid[])`, [websiteIds]);
      await pool.query(`DELETE FROM email_extractor.email_observations WHERE website_id = ANY($1::uuid[])`, [websiteIds]);
    }
    if (emailIds.length) {
      await pool.query(`DELETE FROM email_extractor.email_validations WHERE email_id = ANY($1::uuid[])`, [emailIds]);
      await pool.query(
        `DELETE FROM email_extractor.emails e
         WHERE e.email_id = ANY($1::uuid[])
           AND NOT EXISTS (SELECT 1 FROM email_extractor.email_observations o WHERE o.email_id = e.email_id)
           AND NOT EXISTS (SELECT 1 FROM email_extractor.website_emails we WHERE we.email_id = e.email_id)
           AND NOT EXISTS (SELECT 1 FROM email_extractor.business_emails be WHERE be.email_id = e.email_id)`,
        [emailIds]
      );
    }
    if (businessIds.length) {
      await pool.query(`DELETE FROM email_extractor.business_emails WHERE business_id = ANY($1::uuid[])`, [businessIds]);
    }
    if (jobs.length) {
      await pool.query(`DELETE FROM email_extractor.jobs WHERE job_id = ANY($1::uuid[])`, [jobs]);
    }
    if (baseUrl) {
      await pool.query(
        `DELETE FROM email_extractor.crawl_cache WHERE normalized_url LIKE $1`,
        [`${baseUrl}%`]
      );
    }
    if (this.domains.size) {
      await pool.query(
        `DELETE FROM email_extractor.dns_cache WHERE hostname = ANY($1::text[])`,
        [[...this.domains]]
      );
    }
    if (businessIds.length) {
      await pool.query(`DELETE FROM deduplication.business_websites WHERE business_id = ANY($1::uuid[])`, [businessIds]);
    }
    if (websiteIds.length) {
      await pool.query(`DELETE FROM deduplication.websites WHERE website_id = ANY($1::uuid[])`, [websiteIds]);
    }
    if (businessIds.length) {
      await pool.query(`DELETE FROM deduplication.businesses WHERE business_id = ANY($1::uuid[])`, [businessIds]);
    }
  }
}

test('M07 service integration against PostgreSQL and deterministic HTTP fixtures', { skip }, async (t) => {
  const pool = new Pool({ connectionString: process.env.DATABASE_URL, max: 20 });
  await runMigrations(pool);
  const fixture = new Fixture(pool, 'main');
  const requestCounts = new Map();
  let activeRequests = 0;
  let maxActiveRequests = 0;

  const server = http.createServer(async (request, response) => {
    activeRequests += 1;
    maxActiveRequests = Math.max(maxActiveRequests, activeRequests);
    const url = new URL(request.url, 'http://127.0.0.1');
    const path = url.pathname;
    requestCounts.set(path, (requestCounts.get(path) || 0) + 1);
    const send = (status, body, headers = {}) => {
      response.writeHead(status, { 'content-type': 'text/html; charset=utf-8', ...headers });
      response.end(body);
    };
    try {
      if (path.startsWith('/slow')) await sleep(220);
      else await sleep(15);
      if (path === '/atlas') {
        send(200, page('Clinique Atlas', `
          <nav>
            <a href="/atlas/contact">Contact</a>
            <a href="/atlas/a-propos">À propos</a>
            <a href="/atlas/mentions-legales">Mentions légales</a>
            <a href="/atlas/equipe">Notre équipe</a>
            <a href="/atlas/login">Connexion</a>
            <a href="/atlas/old-contact">Ancien contact</a>
            <a href="/atlas/huge">Documentation</a>
          </nav>
          <h1>Bienvenue à la Clinique Atlas</h1>
          <p>Soins dentaires à Marrakech.</p>`));
      } else if (path === '/atlas/contact') {
        send(200, page('Contact | Clinique Atlas', `
          <nav><a href="/atlas/contact">Contact</a><a href="/atlas/a-propos">À propos</a></nav>
          <h1>Nous contacter</h1>
          <a href="mailto:info@atlas.ma?subject=Bonjour">Écrivez-nous</a>
          <p>contact@atlas.ma et bonjour@atlas.ma et secret [at] atlas [dot] ma</p>
          <p>Faux positifs : test@example.com, logo@2x.png, noreply@atlas.ma, webmaster@atlas.ma</p>
          <p>Externe : atlas.clinic@gmail.com</p>
          <p>Validation : contact@nomx.ma contact@nullmx.ma contact@tempfail.ma contact@invalid.ma</p>
          <script type="application/ld+json">{"@type":"Dentist","email":"direction@atlas.ma"}</script>`,
          { head: '<meta name="description" content="Contactez la Clinique Atlas">' }));
      } else if (path === '/atlas/a-propos') {
        send(200, page('À propos | Clinique Atlas', `<h1>Qui sommes-nous</h1><p>bonjour@atlas.ma et info@atlas.ma et direction@atlas.ma</p>`));
      } else if (path === '/atlas/mentions-legales') {
        send(200, page('Mentions légales | Clinique Atlas', `<h1>Mentions légales</h1><p>legal@atlas.ma</p>`));
      } else if (path === '/atlas/equipe') {
        send(200, page('Notre équipe | Clinique Atlas', `<h1>Notre équipe</h1><p>team@atlas.ma</p>`));
      } else if (path === '/atlas/login') {
        send(200, page('Connexion', `<h1>Connexion</h1><p>login@atlas.ma</p>`));
      } else if (path === '/atlas/old-contact') {
        response.writeHead(302, { location: '/atlas/contact' });
        response.end();
      } else if (path === '/atlas/huge') {
        send(200, page('Documentation', `<p>${'x'.repeat(60000)}</p>`));
      } else if (path === '/shared') {
        send(200, page('Groupe Dentaire Marrakech', `
          <nav>
            <a href="/shared/clinique-targa/contact">Contact Targa</a>
            <a href="/shared/inara/contact">Contact Inara</a>
          </nav>
          <h1>Bienvenue dans notre groupe</h1>
          <p>Nos cliniques vous accueillent à Marrakech.</p>
          <p>info@shared.ma</p>`));
      } else if (path === '/shared/clinique-targa/contact') {
        send(200, page('Contact | Clinique Dentaire Targa', `
          <h1>Clinique Dentaire Targa</h1>
          <p>contact.targa@shared.ma et targa.direction@shared.ma</p>`));
      } else if (path === '/shared/inara/contact') {
        send(200, page('Contact | Centre Dentaire Inara', `
          <h1>Centre Dentaire Inara</h1>
          <p>contact.inara@shared.ma</p>`));
      } else if (path === '/restricted') {
        send(403, page('Access Denied', '<h1>Access denied</h1>'));
      } else if (path === '/captcha') {
        send(200, page('Just a moment...', '<div id="challenge">checking your browser</div>'));
      } else if (path === '/rate') {
        send(429, page('Too Many Requests', '<h1>Too many requests</h1>'), { 'retry-after': '0' });
      } else if (path === '/js') {
        send(200, page('JS Clinic', `
          <div id="root"></div>
          <script>
            setTimeout(function () {
              document.getElementById('root').innerHTML =
                '<h1>JS Clinic</h1><a href="mailto:js@js-site.ma">Mail</a><p>contact@js-site.ma</p>';
            }, 80);
          </script>`));
      } else if (path === '/slow') {
        send(200, page('Slow Clinic', `
          <nav>
            <a href="/slow/contact-1">Contact 1</a>
            <a href="/slow/contact-2">Contact 2</a>
            <a href="/slow/contact-3">Contact 3</a>
          </nav>
          <h1>Slow Clinic</h1>
          <p>slow0@slow.ma</p>`));
      } else if (path === '/slow/contact-1') {
        send(200, page('Contact 1', '<h1>Contact 1</h1><p>slow1@slow.ma</p>'));
      } else if (path === '/slow/contact-2') {
        send(200, page('Contact 2', '<h1>Contact 2</h1><p>slow2@slow.ma</p>'));
      } else if (path === '/slow/contact-3') {
        send(200, page('Contact 3', '<h1>Contact 3</h1><p>slow3@slow.ma</p>'));
      } else if (path === '/new') {
        send(200, page('New Clinic', '<h1>New Clinic</h1><p>new@new.ma</p>'));
      } else if (path === '/crash') {
        send(200, page('Crash Clinic', '<h1>Crash Clinic</h1><p>crash@crash.ma</p>'));
      } else if (path === '/ssrf') {
        send(200, page('SSRF', '<h1>Internal</h1><p>internal@ssrf.ma</p>'));
      } else {
        send(404, page('Not found', 'not found'));
      }
    } finally {
      activeRequests -= 1;
    }
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = server.address().port;
  const base = `http://127.0.0.1:${port}`;

  // Pick a definitely closed local port for the unavailable-website fixture.
  const closedServer = http.createServer();
  await new Promise((resolve) => closedServer.listen(0, '127.0.0.1', resolve));
  const closedPort = closedServer.address().port;
  await new Promise((resolve) => closedServer.close(resolve));

  let service;
  let repository;
  let config;
  try {
    config = testConfig();

    // ----- Fixture M06 rows -----
    const atlasBusinessId = await fixture.addBusiness('Clinique Atlas');
    const targaBusinessId = await fixture.addBusiness('Clinique Dentaire Targa');
    const inaraBusinessId = await fixture.addBusiness('Centre Dentaire Inara');
    const restrictedBusinessId = await fixture.addBusiness('Restricted Clinic');
    const captchaBusinessId = await fixture.addBusiness('Captcha Clinic');
    const rateBusinessId = await fixture.addBusiness('Rate Clinic');
    const jsBusinessId = await fixture.addBusiness('JS Clinic');
    const unavailableBusinessId = await fixture.addBusiness('Unavailable Clinic');

    const atlasWebsiteId = await fixture.addWebsite(`${base}/atlas`, 'atlas.ma', [atlasBusinessId]);
    const sharedWebsiteId = await fixture.addWebsite(`${base}/shared`, 'shared.ma', [targaBusinessId, inaraBusinessId]);
    const restrictedWebsiteId = await fixture.addWebsite(`${base}/restricted`, 'restricted.ma', [restrictedBusinessId]);
    const captchaWebsiteId = await fixture.addWebsite(`${base}/captcha`, 'captcha.ma', [captchaBusinessId]);
    const rateWebsiteId = await fixture.addWebsite(`${base}/rate`, 'rate.ma', [rateBusinessId]);
    const jsWebsiteId = await fixture.addWebsite(`${base}/js`, 'js-site.ma', [jsBusinessId]);
    const unavailableWebsiteId = await fixture.addWebsite(`http://127.0.0.1:${closedPort}/`, 'unavailable.ma', [unavailableBusinessId]);

    ({ repository, service } = createService(pool, config));
    await service.start();

    await t.test('backfill extracts, filters, validates, associates and ranks deterministically', async () => {
      const { job } = await service.createJob({
        mode: 'backfill',
        idempotencyKey: `main-${fixture.label}`,
        filters: {
          country: 'MA',
          city: fixture.city,
          sourceSessionId: fixture.sourceSessionId,
          includeSocial: false
        }
      });
      fixture.jobIds.push(job.job_id);
      const finished = await waitForJobDone(repository, job.job_id);
      assert.equal(finished.status, 'completed', JSON.stringify(finished.error));
      const status = await service.getJobStatus(job.job_id);
      const live = status.liveMetrics;

      assert.equal(live.websites_total, 7);
      assert.equal(live.unique_domains, 7);
      assert.ok(live.websites_completed >= 3);
      assert.equal(live.websites_failed, 4);
      assert.ok(live.pages_completed >= 8);
      assert.ok(live.http_pages > 0);
      assert.ok(live.browser_pages >= 1);
      assert.equal(live.cache_hits, 0);
      assert.ok(live.raw_email_occurrences > live.unique_emails);
      assert.ok(live.unique_emails >= 12);
      assert.ok(live.websites_with_emails >= 3);
      assert.ok(live.anomalies >= 4);
      assert.ok(live.businesses_with_valid_emails >= 3);
      assert.ok(live.uncertain_associations >= 2);
      assert.ok(maxActiveRequests > 1, `expected parallel HTTP work, max active was ${maxActiveRequests}`);
      assert.ok(maxActiveRequests <= 6);

      assert.equal(live.validationByStatus.domain_valid > 0, true);
      assert.equal(live.validationByStatus.no_mail_route, 1);
      assert.equal(live.validationByStatus.null_mx, 1);
      assert.equal(live.validationByStatus.temporary_failure, 1);
      assert.equal(live.validationByStatus.invalid_domain, 1);

      assert.ok(live.terminationReasons.crawl_completed >= 2);
      assert.equal(live.terminationReasons.access_restricted >= 1, true);
      assert.equal(live.terminationReasons.rate_limited >= 1, true);
      assert.equal(live.terminationReasons.fetch_failed >= 1, true);
      assert.ok(live.anomaliesByCode.page_restricted >= 2);
      assert.ok(live.anomaliesByCode.page_response_too_large >= 1);
      assert.ok(live.anomaliesByCode.website_failed >= 4);

      assert.ok(finished.metrics.durationMs >= 0);
      assert.ok(finished.metrics.algorithmVersion);
      assert.ok(finished.metrics.pools);
      assert.equal(finished.metrics.serviceStats.pagesFetchedBrowser >= 1, true);

      const pages = await pool.query(
        `SELECT pt.*, wt.website_id FROM email_extractor.page_tasks pt
         JOIN email_extractor.website_tasks wt ON wt.task_id = pt.website_task_id
         WHERE pt.job_id = $1`,
        [job.job_id]
      );
      const pageByUrl = new Map();
      for (const row of pages.rows) {
        const url = new URL(row.normalized_url);
        pageByUrl.set(`${row.website_id}|${url.pathname}`, row);
      }
      assert.equal(pageByUrl.get(`${atlasWebsiteId}|/atlas/login`), undefined, 'excluded login page must not be crawled');
      assert.equal(pageByUrl.get(`${atlasWebsiteId}|/atlas/huge`).status, 'failed');
      assert.equal(pageByUrl.get(`${atlasWebsiteId}|/atlas/huge`).failure_reason, 'response_too_large');
      const oldContact = pageByUrl.get(`${atlasWebsiteId}|/atlas/old-contact`);
      assert.equal(oldContact.status, 'completed');
      assert.equal(oldContact.final_url, `${base}/atlas/contact`);
      assert.equal(oldContact.redirect_chain.length, 1);
      assert.equal(pageByUrl.get(`${atlasWebsiteId}|/atlas/contact`).status, 'completed');
      assert.equal(pageByUrl.get(`${jsWebsiteId}|/js`).fetch_method, 'browser');
      assert.equal(pageByUrl.get(`${jsWebsiteId}|/js`).is_js_rendered, true);
      const ratePage = pageByUrl.get(`${rateWebsiteId}|/rate`);
      assert.equal(ratePage.status, 'failed');
      assert.equal(ratePage.failure_reason, 'rate_limited');
      assert.equal(ratePage.attempts, 3);
      assert.equal(pageByUrl.get(`${restrictedWebsiteId}|/restricted`).failure_reason, 'access_restricted');
      assert.equal(pageByUrl.get(`${captchaWebsiteId}|/captcha`).failure_reason, 'captcha');

      const emails = await pool.query(
        `SELECT e.* FROM email_extractor.emails e
         WHERE e.email_id IN (SELECT email_id FROM email_extractor.email_observations WHERE job_id = $1)
         ORDER BY e.normalized_email`,
        [job.job_id]
      );
      const byEmail = new Map(emails.rows.map((row) => [row.normalized_email, row]));
      assert.equal(byEmail.get('info@atlas.ma').validation_status, 'domain_valid');
      assert.equal(byEmail.get('info@atlas.ma').validation_reason, 'mx_present');
      assert.equal(byEmail.get('contact@nomx.ma').validation_status, 'no_mail_route');
      assert.equal(byEmail.get('contact@nullmx.ma').validation_status, 'null_mx');
      assert.equal(byEmail.get('contact@tempfail.ma').validation_status, 'temporary_failure');
      assert.equal(byEmail.get('contact@invalid.ma').validation_status, 'invalid_domain');
      assert.ok(byEmail.has('contact@atlas.ma'));
      assert.ok(byEmail.has('secret@atlas.ma'));
      assert.ok(byEmail.has('direction@atlas.ma'));
      assert.ok(byEmail.has('atlas.clinic@gmail.com'));
      assert.ok(byEmail.has('noreply@atlas.ma'));
      assert.ok(byEmail.has('webmaster@atlas.ma'));
      assert.ok(byEmail.has('contact.targa@shared.ma'));
      assert.ok(byEmail.has('contact.inara@shared.ma'));
      assert.ok(byEmail.has('info@shared.ma'));
      assert.ok(byEmail.has('js@js-site.ma'));
      assert.ok(byEmail.has('contact@js-site.ma'));
      assert.ok(!byEmail.has('test@example.com'));
      assert.ok(!byEmail.has('logo@2x.png'));
      assert.ok(!byEmail.has('login@atlas.ma'));

      const obs = await pool.query(
        `SELECT o.source_url, o.extraction_method, o.original_value, o.context
         FROM email_extractor.email_observations o
         JOIN email_extractor.emails e ON e.email_id = o.email_id
         WHERE o.job_id = $1 AND e.normalized_email = 'info@atlas.ma'`,
        [job.job_id]
      );
      assert.ok(obs.rows.some((row) => row.extraction_method === 'mailto' && row.original_value.includes('info@atlas.ma')));
      assert.ok(obs.rows.some((row) => row.source_url === `${base}/atlas/old-contact`));
      const secretObs = await pool.query(
        `SELECT o.extraction_method FROM email_extractor.email_observations o
         JOIN email_extractor.emails e ON e.email_id = o.email_id
         WHERE o.job_id = $1 AND e.normalized_email = 'secret@atlas.ma'`,
        [job.job_id]
      );
      assert.ok(secretObs.rows.some((row) => row.extraction_method === 'text_representation'));
      const jsObs = await pool.query(
        `SELECT o.extraction_method, o.fetch_method, e.normalized_email
         FROM email_extractor.email_observations o
         JOIN email_extractor.emails e ON e.email_id = o.email_id
         WHERE o.job_id = $1 AND o.website_id = $2`,
        [job.job_id, jsWebsiteId]
      );
      assert.ok(jsObs.rows.some((row) => row.normalized_email === 'contact@js-site.ma' &&
        row.extraction_method === 'rendered_dom' && row.fetch_method === 'browser'));
      assert.ok(jsObs.rows.some((row) => row.normalized_email === 'js@js-site.ma' &&
        row.fetch_method === 'browser'));

      // Shared website branch associations and ambiguity.
      const associations = await pool.query(
        `SELECT be.business_id, be.email_id, be.status, be.quality_score, be.evidence,
                e.normalized_email
         FROM email_extractor.business_emails be
         JOIN email_extractor.emails e ON e.email_id = be.email_id
         WHERE be.website_id = $1`,
        [sharedWebsiteId]
      );
      const sharedAssoc = new Map();
      for (const row of associations.rows) {
        sharedAssoc.set(`${row.business_id}|${row.normalized_email}`, row);
      }
      assert.equal(sharedAssoc.get(`${targaBusinessId}|contact.targa@shared.ma`).status, 'confirmed');
      assert.equal(sharedAssoc.get(`${targaBusinessId}|contact.targa@shared.ma`).evidence.sharedWebsite, true);
      assert.equal(sharedAssoc.get(`${inaraBusinessId}|contact.targa@shared.ma`), undefined);
      assert.equal(sharedAssoc.get(`${inaraBusinessId}|contact.inara@shared.ma`).status, 'confirmed');
      assert.equal(sharedAssoc.get(`${targaBusinessId}|contact.inara@shared.ma`), undefined);
      assert.equal(sharedAssoc.get(`${targaBusinessId}|info@shared.ma`).status, 'uncertain');
      assert.equal(sharedAssoc.get(`${inaraBusinessId}|info@shared.ma`).status, 'uncertain');

      const registry = await repository.getRegistrySummary();
      assert.ok(registry.emails > 0);
      assert.ok(registry.website_emails > 0);
      assert.ok(registry.business_emails > 0);
      assert.ok(registry.uncertain_associations >= 2);
    });

    await t.test('REST API exposes jobs, emails, websites, businesses, leads, anomalies and metrics', async () => {
      const app = createApp({ repository, service, logger: false });
      try {
        const health = await app.inject({ method: 'GET', url: '/health' });
        assert.equal(health.statusCode, 200);
        assert.equal(health.json().service, 'email-extractor');

        const metrics = await app.inject({ method: 'GET', url: '/metrics' });
        assert.equal(metrics.statusCode, 200);
        assert.ok(metrics.json().serviceMetrics.emails > 0);
        assert.ok(metrics.json().pools.http);

        const mainJob = await pool.query(
          `SELECT job_id FROM email_extractor.jobs WHERE idempotency_key = $1`,
          [`main-${fixture.label}`]
        );
        const jobId = mainJob.rows[0].job_id;

        const jobStatus = await app.inject({ method: 'GET', url: `/extraction/jobs/${jobId}` });
        assert.equal(jobStatus.statusCode, 200);
        assert.equal(jobStatus.json().status, 'completed');
        assert.ok(jobStatus.json().liveMetrics.unique_emails > 0);

        const jobMetrics = await app.inject({ method: 'GET', url: `/extraction/jobs/${jobId}/metrics` });
        assert.equal(jobMetrics.statusCode, 200);
        assert.ok(jobMetrics.json().metrics.durationMs >= 0);
        assert.ok(jobMetrics.json().registrySummary);

        const idem = await app.inject({
          method: 'POST',
          url: '/extraction/jobs',
          payload: {
            mode: 'backfill',
            idempotencyKey: `main-${fixture.label}`,
            filters: { city: fixture.city }
          }
        });
        assert.equal(idem.statusCode, 202);
        assert.equal(idem.json().created, false);
        assert.equal(idem.json().jobId, jobId);

        const invalid = await app.inject({
          method: 'POST',
          url: '/extraction/jobs',
          payload: { mode: 'bogus' }
        });
        assert.equal(invalid.statusCode, 400);

        const websites = await app.inject({
          method: 'GET',
          url: `/websites?city=${encodeURIComponent(fixture.city)}&sourceSessionId=${fixture.sourceSessionId}&limit=100`
        });
        assert.equal(websites.statusCode, 200);
        assert.ok(websites.json().total >= 7);
        const atlasSite = websites.json().items.find((item) => item.websiteId === atlasWebsiteId);
        assert.equal(atlasSite.emailCount > 0, true);
        assert.equal(atlasSite.latestTask.status, 'completed');
        assert.equal(atlasSite.extractionStatus, 'pending', 'M06 website records must remain unmodified');

        const atlasEmails = await app.inject({ method: 'GET', url: `/websites/${atlasWebsiteId}/emails` });
        assert.equal(atlasEmails.statusCode, 200);
        assert.ok(atlasEmails.json().total > 0);
        const infoItem = atlasEmails.json().items.find((item) => item.normalizedEmail === 'info@atlas.ma');
        assert.equal(infoItem.sourceUrl, `${base}/atlas/contact`);
        assert.equal(infoItem.validationStatus, 'domain_valid');
        assert.ok(infoItem.associations.some((assoc) => assoc.businessId === atlasBusinessId && assoc.status === 'confirmed'));
        assert.equal(infoItem.mailboxVerified, false);
        assert.equal(infoItem.deliverabilityClaimed, false);

        const sharedEmails = await app.inject({ method: 'GET', url: `/websites/${sharedWebsiteId}/emails` });
        const sharedInfo = sharedEmails.json().items.find((item) => item.normalizedEmail === 'info@shared.ma');
        assert.ok(sharedInfo.associations.every((assoc) => assoc.status === 'uncertain'));

        const filteredEmails = await app.inject({
          method: 'GET',
          url: `/emails?jobId=${jobId}&websiteId=${atlasWebsiteId}&validationStatus=domain_valid&limit=100`
        });
        assert.equal(filteredEmails.statusCode, 200);
        assert.ok(filteredEmails.json().items.some((item) => item.normalizedEmail === 'info@atlas.ma'));
        assert.ok(filteredEmails.json().items.every((item) => item.validationStatus === 'domain_valid'));

        const searchEmails = await app.inject({ method: 'GET', url: '/emails?q=nomx.ma&jobId=' + jobId });
        assert.equal(searchEmails.statusCode, 200);
        assert.equal(searchEmails.json().items.length, 1);
        assert.equal(searchEmails.json().items[0].validationStatus, 'no_mail_route');

        const emailId = infoItem.emailId;
        const detail = await app.inject({ method: 'GET', url: `/emails/${emailId}` });
        assert.equal(detail.statusCode, 200);
        const detailJson = detail.json();
        assert.ok(detailJson.observations.length >= 2);
        assert.ok(detailJson.observations.some((obs) => obs.extractionMethod === 'mailto'));
        assert.ok(detailJson.validations.length >= 1);
        assert.equal(detailJson.validations[0].status, 'domain_valid');
        assert.ok(detailJson.associations.some((assoc) => assoc.businessId === atlasBusinessId));
        assert.ok(detailJson.websites.some((site) => site.websiteId === atlasWebsiteId));

        const businessEmails = await app.inject({ method: 'GET', url: `/businesses/${atlasBusinessId}/emails` });
        assert.equal(businessEmails.statusCode, 200);
        assert.ok(businessEmails.json().preferredEmail);
        assert.equal(businessEmails.json().preferredEmail.validationStatus, 'domain_valid');
        assert.ok(businessEmails.json().countsByStatus.confirmed > 0);
        assert.ok(businessEmails.json().items.some((item) => item.normalizedEmail === 'noreply@atlas.ma' && item.role === 'no_reply'));
        const preferred = businessEmails.json().items.find((item) => item.isPreferred);
        assert.ok(preferred);
        assert.notEqual(preferred.role, 'no_reply');
        assert.notEqual(preferred.role, 'technical');

        const targaEmails = await app.inject({ method: 'GET', url: `/businesses/${targaBusinessId}/emails` });
        assert.equal(targaEmails.json().preferredEmail.normalizedEmail, 'contact.targa@shared.ma');
        const targaItems = new Map(targaEmails.json().items.map((item) => [item.normalizedEmail, item]));
        assert.equal(targaItems.get('contact.targa@shared.ma').associationStatus, 'confirmed');
        assert.equal(targaItems.get('info@shared.ma').associationStatus, 'uncertain');
        assert.equal(targaItems.get('info@shared.ma').isPreferred, false);

        const inaraEmails = await app.inject({ method: 'GET', url: `/businesses/${inaraBusinessId}/emails` });
        assert.equal(inaraEmails.json().preferredEmail.normalizedEmail, 'contact.inara@shared.ma');

        const leads = await app.inject({
          method: 'GET',
          url: `/leads?jobId=${jobId}&city=${encodeURIComponent(fixture.city)}&limit=100`
        });
        assert.equal(leads.statusCode, 200);
        const leadItems = leads.json().items;
        assert.equal(leads.json().total, 4);
        const leadByBusiness = new Map(leadItems.map((lead) => [lead.businessId, lead]));
        assert.ok(leadByBusiness.has(atlasBusinessId));
        assert.ok(leadByBusiness.has(targaBusinessId));
        assert.ok(leadByBusiness.has(inaraBusinessId));
        assert.ok(leadByBusiness.has(jsBusinessId));
        const atlasLead = leadByBusiness.get(atlasBusinessId);
        assert.equal(atlasLead.companyName, 'Clinique Atlas');
        assert.equal(atlasLead.emailValidationStatus, 'domain_valid');
        assert.equal(atlasLead.preferredEmail.mailboxVerified, false);
        assert.equal(atlasLead.preferredEmail.deliverabilityClaimed, false);
        assert.ok(atlasLead.preferredEmail.sourceUrl.startsWith(`${base}/atlas/`));
        assert.ok(atlasLead.phone);
        assert.ok(atlasLead.address);
        assert.equal(atlasLead.website.websiteId, atlasWebsiteId);
        assert.equal(leadByBusiness.get(targaBusinessId).preferredEmail.email, 'contact.targa@shared.ma');
        assert.ok(!leadItems.some((lead) => lead.businessId === restrictedBusinessId));
        assert.ok(!leadItems.some((lead) => lead.preferredEmail.email === 'info@shared.ma'));

        const strictLeads = await app.inject({
          method: 'GET',
          url: `/leads?jobId=${jobId}&city=${encodeURIComponent(fixture.city)}&validationStatus=invalid_domain`
        });
        assert.equal(strictLeads.json().total, 0);

        const anomalies = await app.inject({ method: 'GET', url: `/anomalies?jobId=${jobId}&limit=200` });
        assert.equal(anomalies.statusCode, 200);
        const codes = new Set(anomalies.json().items.map((item) => item.code));
        assert.ok(codes.has('page_restricted'));
        assert.ok(codes.has('website_failed'));
        assert.ok(codes.has('page_response_too_large'));

        const jobAnomalies = await app.inject({ method: 'GET', url: `/extraction/jobs/${jobId}/anomalies` });
        assert.equal(jobAnomalies.statusCode, 200);
        assert.ok(jobAnomalies.json().total > 0);

        const pauseCompleted = await app.inject({ method: 'POST', url: `/extraction/jobs/${jobId}/pause` });
        assert.equal(pauseCompleted.statusCode, 409);
        const resumeCompleted = await app.inject({ method: 'POST', url: `/extraction/jobs/${jobId}/resume` });
        assert.equal(resumeCompleted.statusCode, 409);

        const jobs = await app.inject({ method: 'GET', url: '/extraction/jobs?limit=10' });
        assert.equal(jobs.statusCode, 200);
        assert.ok(jobs.json().items.some((job) => job.jobId === jobId));

        const missing = await app.inject({ method: 'GET', url: `/emails/${randomUUID()}` });
        assert.equal(missing.statusCode, 404);
      } finally {
        await app.close();
      }
    });

    await t.test('business batches isolate membership, deduplicate shared tasks and reuse cache', async () => {
      const selected = await repository.selectEligibleWebsites(pool, { mode: 'incremental',
        filters: { businessIds: [targaBusinessId, inaraBusinessId] } });
      assert.equal(selected.rows.length, 1);
      assert.equal(selected.rows[0].website_id, sharedWebsiteId);
      assert.deepEqual(selected.rows[0].businesses.map(b => b.businessId).sort(),
        [targaBusinessId, inaraBusinessId].sort());
      const isolated = await repository.selectEligibleWebsites(pool, { mode: 'incremental',
        filters: { businessIds: [targaBusinessId] } });
      assert.deepEqual(isolated.rows[0].businesses.map(b => b.businessId), [targaBusinessId]);
      const key = `batch-cache-${randomUUID()}`;
      const input = { mode: 'incremental', idempotencyKey: key,
        filters: { businessIds: [targaBusinessId, inaraBusinessId] } };
      const result = await service.createJob(input);
      fixture.jobIds.push(result.job.job_id);
      assert.equal(result.websiteCount, 1);
      assert.equal((await service.createJob(input)).job.job_id, result.job.job_id);
      assert.equal((await waitForJobDone(repository, result.job.job_id)).status, 'completed');
      const live = (await service.getJobStatus(result.job.job_id)).liveMetrics;
      assert.ok(live.cache_hits > 0);
      const tasks = await pool.query(`SELECT businesses FROM email_extractor.website_tasks WHERE job_id=$1`, [result.job.job_id]);
      assert.equal(tasks.rows.length, 1);
      assert.deepEqual(tasks.rows[0].businesses.map(b => b.businessId).sort(),
        [targaBusinessId, inaraBusinessId].sort());
    });

    await t.test('repeated backfill is idempotent and reuses persistent cache', async () => {
      const before = await repository.getRegistrySummary();
      const websiteCountsBefore = await pool.query(
        `SELECT website_id, COUNT(*)::int AS count FROM email_extractor.website_emails
         WHERE website_id = ANY($1::uuid[]) GROUP BY website_id ORDER BY website_id`,
        [fixture.websiteIds]
      );
      const businessCountsBefore = await pool.query(
        `SELECT business_id, COUNT(*)::int AS count FROM email_extractor.business_emails
         WHERE business_id = ANY($1::uuid[]) GROUP BY business_id ORDER BY business_id`,
        [fixture.businessIds]
      );

      const { job } = await service.createJob({
        mode: 'backfill',
        filters: {
          country: 'MA',
          city: fixture.city,
          sourceSessionId: fixture.sourceSessionId,
          includeSocial: false
        }
      });
      fixture.jobIds.push(job.job_id);
      const finished = await waitForJobDone(repository, job.job_id);
      assert.equal(finished.status, 'completed', JSON.stringify(finished.error));
      const live = (await service.getJobStatus(job.job_id)).liveMetrics;
      assert.ok(live.cache_hits >= 5, `expected cache hits, got ${live.cache_hits}`);
      assert.ok(live.cache_pages >= 5);
      assert.ok(live.unique_emails > 0);

      const after = await repository.getRegistrySummary();
      assert.equal(after.emails, before.emails);
      assert.equal(after.website_emails, before.website_emails);
      assert.equal(after.business_emails, before.business_emails);
      assert.equal(after.qualified_associations, before.qualified_associations);
      assert.equal(after.uncertain_associations, before.uncertain_associations);

      const websiteCountsAfter = await pool.query(
        `SELECT website_id, COUNT(*)::int AS count FROM email_extractor.website_emails
         WHERE website_id = ANY($1::uuid[]) GROUP BY website_id ORDER BY website_id`,
        [fixture.websiteIds]
      );
      assert.deepEqual(websiteCountsAfter.rows, websiteCountsBefore.rows);
      const businessCountsAfter = await pool.query(
        `SELECT business_id, COUNT(*)::int AS count FROM email_extractor.business_emails
         WHERE business_id = ANY($1::uuid[]) GROUP BY business_id ORDER BY business_id`,
        [fixture.businessIds]
      );
      assert.deepEqual(businessCountsAfter.rows, businessCountsBefore.rows);

      const sharedEmails = await repository.listBusinessEmails(targaBusinessId, { limit: 100 });
      assert.equal(sharedEmails.preferredEmail.normalizedEmail, 'contact.targa@shared.ma');
      assert.ok(sharedEmails.items.some((item) => item.normalizedEmail === 'info@shared.ma' && item.associationStatus === 'uncertain'));
    });

    await t.test('incremental ingestion processes only new websites', async () => {
      const newBusinessId = await fixture.addBusiness('New Clinic');
      const newWebsiteId = await fixture.addWebsite(`${base}/new`, 'new.ma', [newBusinessId]);
      const { job, websiteCount } = await service.createJob({
        mode: 'incremental',
        filters: {
          country: 'MA',
          city: fixture.city,
          sourceSessionId: fixture.sourceSessionId,
          includeSocial: false
        }
      });
      fixture.jobIds.push(job.job_id);
      assert.equal(websiteCount, 1);
      const finished = await waitForJobDone(repository, job.job_id);
      assert.equal(finished.status, 'completed');
      const live = (await service.getJobStatus(job.job_id)).liveMetrics;
      assert.equal(live.websites_total, 1);
      assert.equal(live.websites_completed, 1);
      const newEmails = await repository.listWebsiteEmails(newWebsiteId, { limit: 10 });
      assert.equal(newEmails.total, 1);
      assert.equal(newEmails.items[0].normalizedEmail, 'new@new.ma');
      assert.equal(newEmails.items[0].validationStatus, 'domain_valid');

      const second = await service.createJob({
        mode: 'incremental',
        filters: {
          country: 'MA',
          city: fixture.city,
          sourceSessionId: fixture.sourceSessionId,
          includeSocial: false
        }
      });
      fixture.jobIds.push(second.job.job_id);
      assert.equal(second.websiteCount, 0);
      const secondFinished = await waitForJobDone(repository, second.job.job_id);
      assert.equal(secondFinished.status, 'completed');
      assert.equal(secondFinished.metrics.websites_total, 0);
    });

    await t.test('pause and resume preserve partial results without losing pending pages', async () => {
      const slowBusinessId = await fixture.addBusiness('Slow Clinic');
      const slowWebsiteId = await fixture.addWebsite(`${base}/slow`, 'slow.ma', [slowBusinessId]);
      const { job } = await service.createJob({
        mode: 'backfill',
        filters: { websiteId: slowWebsiteId }
      });
      fixture.jobIds.push(job.job_id);

      await waitFor(async () => {
        const result = await pool.query(
          `SELECT COUNT(*)::int AS count FROM email_extractor.page_tasks
           WHERE job_id = $1 AND status = 'completed'`,
          [job.job_id]
        );
        return result.rows[0].count >= 1;
      }, { label: 'first slow page completion' });

      const paused = await service.pauseJob(job.job_id);
      assert.equal(paused.status, 'paused');
      await waitFor(async () => {
        const result = await pool.query(
          `SELECT
             (SELECT COUNT(*)::int FROM email_extractor.page_tasks WHERE job_id = $1 AND status = 'running') AS pages_running,
             (SELECT COUNT(*)::int FROM email_extractor.website_tasks WHERE job_id = $1 AND status = 'running') AS websites_running`,
          [job.job_id]
        );
        return result.rows[0].pages_running === 0 && result.rows[0].websites_running === 0;
      }, { label: 'paused job to release tasks' });

      const jobWhilePaused = await repository.getJob(job.job_id);
      assert.equal(jobWhilePaused.status, 'paused');
      const pending = await pool.query(
        `SELECT status, COUNT(*)::int AS count FROM email_extractor.page_tasks WHERE job_id = $1 GROUP BY status`,
        [job.job_id]
      );
      const pendingMap = Object.fromEntries(pending.rows.map((row) => [row.status, row.count]));
      assert.ok((pendingMap.pending || 0) >= 1, 'pending pages must remain persisted after pause');
      const partial = await repository.listWebsiteEmails(slowWebsiteId, { limit: 10 });
      assert.ok(partial.total >= 1, 'partial results must be preserved during pause');

      const resumed = await service.resumeJob(job.job_id);
      assert.equal(resumed.status, 'running');
      const finished = await waitForJobDone(repository, job.job_id);
      assert.equal(finished.status, 'completed', JSON.stringify(finished.error));
      const finalEmails = await repository.listWebsiteEmails(slowWebsiteId, { limit: 10 });
      const emails = new Set(finalEmails.items.map((item) => item.normalizedEmail));
      assert.ok(emails.has('slow1@slow.ma'));
      assert.ok(emails.has('slow2@slow.ma'));
      assert.ok(emails.has('slow3@slow.ma'));
      const counts = await repository.getPageTaskCounts(
        (await pool.query(
          `SELECT task_id FROM email_extractor.website_tasks WHERE job_id = $1`,
          [job.job_id]
        )).rows[0].task_id
      );
      assert.equal(counts.pending, 0);
      assert.equal(counts.completed, 4);
    });

    await t.test('SSRF protection blocks private targets before any request', async () => {
      const ssrfBusinessId = await fixture.addBusiness('SSRF Clinic');
      const ssrfWebsiteId = await fixture.addWebsite(`${base}/ssrf`, 'ssrf.ma', [ssrfBusinessId]);
      const strictConfig = testConfig({ EXTRACTOR_ALLOW_PRIVATE_NETWORK: 'false' });
      const strictGuard = new SsrfGuard({ allowPrivateNetwork: false });
      const strict = createService(pool, strictConfig, { guard: strictGuard });
      await strict.service.start();
      try {
        const { job } = await strict.service.createJob({
          mode: 'backfill',
          filters: { websiteId: ssrfWebsiteId }
        });
        fixture.jobIds.push(job.job_id);
        const finished = await waitForJobDone(strict.repository, job.job_id);
        assert.equal(finished.status, 'completed');
        const live = (await strict.service.getJobStatus(job.job_id)).liveMetrics;
        assert.equal(live.websites_failed, 1);
        assert.equal(live.terminationReasons.ssrf_blocked, 1);
        assert.ok(live.anomaliesByCode.page_ssrf_blocked >= 1);
        assert.equal(requestCounts.get('/ssrf') || 0, 0, 'blocked target must never receive a request');
        const task = await pool.query(
          `SELECT status, termination_reason, failure_reason FROM email_extractor.website_tasks WHERE job_id = $1`,
          [job.job_id]
        );
        assert.equal(task.rows[0].status, 'failed');
        assert.equal(task.rows[0].termination_reason, 'ssrf_blocked');
        const cache = await repository.getCacheEntry(`${base}/ssrf`);
        assert.equal(cache.availability, 'blocked');
      } finally {
        await strict.service.stop();
      }
    });

    await t.test('a queued job runs while twenty older jobs have deferred websites', async () => {
      const admission = createService(pool, config);
      const older = [];
      try {
        for (let index = 0; index < 20; index += 1) {
          const businessId = await fixture.addBusiness(`Deferred Clinic ${index}`);
          const websiteId = await fixture.addWebsite(`${base}/crash?deferred=${index}`, `deferred-${index}.ma`, [businessId]);
          const { job } = await admission.service.createJob({ mode: 'backfill', filters: { websiteId } });
          fixture.jobIds.push(job.job_id);
          older.push(job.job_id);
          await pool.query(
            `UPDATE email_extractor.website_tasks SET status = 'deferred',
               next_attempt_at = NOW() + INTERVAL '1 minute' WHERE job_id = $1`,
            [job.job_id]
          );
        }
        const businessId = await fixture.addBusiness('Newly Admitted Clinic');
        const websiteId = await fixture.addWebsite(`${base}/crash?newer=1`, 'newer-job.ma', [businessId]);
        const { job: newer } = await admission.service.createJob({ mode: 'backfill', filters: { websiteId } });
        fixture.jobIds.push(newer.job_id);
        await admission.service.start();
        const finished = await waitForJobDone(admission.repository, newer.job_id, { timeoutMs: 10000 });
        assert.equal(finished.status, 'completed', JSON.stringify(finished.error));
        const oldStatuses = await pool.query(
          `SELECT status FROM email_extractor.jobs WHERE job_id = ANY($1::uuid[])`, [older]
        );
        assert.equal(oldStatuses.rows.length, 20);
        assert.ok(oldStatuses.rows.every(row => ['queued', 'running'].includes(row.status)));
        const deferred = await pool.query(
          `SELECT COUNT(*)::int AS count FROM email_extractor.website_tasks
           WHERE job_id = ANY($1::uuid[]) AND status = 'deferred' AND next_attempt_at > NOW()`, [older]
        );
        assert.equal(deferred.rows[0].count, 20, 'older deferred work must retain its retry deadline');
        const newTasks = await pool.query(
          `SELECT status, lease_owner, checkpoint FROM email_extractor.website_tasks WHERE job_id = $1`,
          [newer.job_id]
        );
        assert.equal(newTasks.rows[0].status, 'completed');
        assert.equal(newTasks.rows[0].lease_owner, null);
        assert.ok(newTasks.rows[0].checkpoint.finishedAt);
      } finally {
        await admission.service.stop();
      }
    });

    await t.test('restart recovers persisted running tasks and preserves registries', async () => {
      await service.stop();
      const crashBusinessId = await fixture.addBusiness('Crash Clinic');
      const crashWebsiteId = await fixture.addWebsite(`${base}/crash`, 'crash.ma', [crashBusinessId]);

      const restarted = createService(pool, config);
      const { job } = await restarted.service.createJob({
        mode: 'backfill',
        filters: { websiteId: crashWebsiteId }
      });
      fixture.jobIds.push(job.job_id);
      // Simulate a previous process that died while holding leases.
      await pool.query(
        `UPDATE email_extractor.jobs SET status = 'running', started_at = NOW() WHERE job_id = $1`,
        [job.job_id]
      );
      await pool.query(
        `UPDATE email_extractor.website_tasks
         SET status = 'running', lease_owner = 'dead-worker', lease_expires_at = NOW() + INTERVAL '1 hour'
         WHERE job_id = $1`,
        [job.job_id]
      );
      await pool.query(
        `UPDATE email_extractor.page_tasks
         SET status = 'running', lease_owner = 'dead-worker', lease_expires_at = NOW() + INTERVAL '1 hour'
         WHERE job_id = $1`,
        [job.job_id]
      );
      const started = await restarted.service.start();
      assert.ok(started.recoveredJobs.length <= restarted.service.maxConcurrentJobs,
        'startup recovery must materialize only the bounded initial job window');
      const finished = await waitForJobDone(restarted.repository, job.job_id);
      assert.equal(finished.status, 'completed', JSON.stringify(finished.error));
      const crashEmails = await restarted.repository.listWebsiteEmails(crashWebsiteId, { limit: 10 });
      assert.equal(crashEmails.total, 1);
      assert.equal(crashEmails.items[0].normalizedEmail, 'crash@crash.ma');
      assert.equal(crashEmails.items[0].validationStatus, 'domain_valid');

      const persisted = await restarted.repository.getJob(job.job_id);
      assert.equal(persisted.status, 'completed');
      const persistedInfo = await restarted.repository.listBusinessEmails(atlasBusinessId, { limit: 10 });
      assert.equal(persistedInfo.preferredEmail.normalizedEmail, 'info@atlas.ma');
      await restarted.service.stop();
    });
  } finally {
    if (service) await service.stop().catch(() => {});
    await new Promise((resolve) => server.close(resolve));
    await fixture.cleanup(base).catch((error) => {
      console.error('Fixture cleanup failed:', error);
    });
    await pool.end();
  }
});
