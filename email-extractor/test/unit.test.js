'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const http = require('node:http');

const { loadConfig } = require('../src/config');
const {
  normalizeEmail,
  normalizePageUrl,
  classifyEmail,
  isSocialHost
} = require('../src/normalize');
const { extractPage, needsBrowserFallback } = require('../src/extract');
const { scoreLink, isExcludedPath, pageKindFromText } = require('../src/discovery');
const {
  nameTokens,
  computeAssociation,
  computeEmailQuality,
  isQualifiedAssociation,
  comparePreferredEmails
} = require('../src/ranking');
const {
  SsrfGuard,
  isPublicAddress,
  isLiteralIp,
  stripBrackets
} = require('../src/security');
const {
  Semaphore,
  AdaptiveSemaphore,
  DomainScheduler,
  BoundedQueue
} = require('../src/concurrency');
const { DnsValidator } = require('../src/dns');
const {
  HttpFetcher,
  detectRestriction,
  parseRetryAfter,
  categorizeFetchError
} = require('../src/fetcher');
const { EmailExtractorRepository } = require('../src/repository');

test('crawl cache strips NUL bytes from public HTML before PostgreSQL storage', async () => {
  let parameters;
  const repository = new EmailExtractorRepository({
    query: async (_sql, values) => { parameters = values; return { rows: [{}] }; }
  });
  await repository.upsertCacheSuccess({
    normalizedUrl: 'https://example.org/contact', httpStatus: 200,
    finalUrl: 'https://example.org/contact', contentType: 'text/html',
    fetchMethod: 'http', html: '<p>info@example.org\u0000</p>',
    htmlBytes: 27, extraction: {}, expiresAt: new Date().toISOString()
  });
  assert.equal(parameters[7], '<p>info@example.org</p>');
});

test('normalizeEmail handles syntax, normalization, IDN and filtering classes', () => {
  const basic = normalizeEmail('  Info@Clinique-Atlas.MA ');
  assert.equal(basic.valid, true);
  assert.equal(basic.normalized, 'info@clinique-atlas.ma');
  assert.equal(basic.localPart, 'info');
  assert.equal(basic.registeredDomain, 'clinique-atlas.ma');

  const idn = normalizeEmail('contact@münchen.de');
  assert.equal(idn.valid, true);
  assert.ok(idn.domain.startsWith('xn--'));
  assert.equal(idn.normalized, `contact@${idn.domain}`);

  const mailto = normalizeEmail('mailto:hello@example.org?subject=Hi');
  assert.equal(mailto.valid, true);
  assert.equal(mailto.normalized, 'hello@example.org');

  assert.equal(normalizeEmail('bad@@example.org').valid, false);
  assert.equal(normalizeEmail('no-at-sign').valid, false);
  assert.equal(normalizeEmail('a b@example.org').valid, false);

  assert.equal(classifyEmail('info@clinique-atlas.ma').role, 'professional_generic');
  assert.equal(classifyEmail('contact@clinique-atlas.ma').accepted, true);
  assert.equal(classifyEmail('noreply@clinique-atlas.ma').role, 'no_reply');
  assert.equal(classifyEmail('webmaster@clinique-atlas.ma').role, 'technical');
  assert.equal(classifyEmail('test@example.com').accepted, false);
  assert.equal(classifyEmail('test@example.com').reason, 'placeholder_domain');
  assert.equal(classifyEmail('logo@2x.png').accepted, false);
  assert.equal(classifyEmail('clinic@gmail.com').isExternalProvider, true);
  assert.equal(classifyEmail('contact@clinique-atlas.ma').isExternalProvider, false);
});

test('normalizePageUrl strips tracking params, fragments and normalizes trailing slash', () => {
  const info = normalizePageUrl('HTTPS://Example.COM:443/contact/?utm_source=x&b=2&a=1#team');
  assert.equal(info.url, 'https://example.com/contact?a=1&b=2');
  assert.equal(info.hostname, 'example.com');
  assert.equal(info.registeredDomain, 'example.com');
  assert.equal(info.path, '/contact');
  assert.equal(normalizePageUrl('javascript:alert(1)'), null);
  assert.equal(normalizePageUrl('https://user:pass@example.com'), null);
  assert.equal(isSocialHost('www.facebook.com'), true);
  assert.equal(isSocialHost('www.clinique-atlas.ma'), false);
});

test('extractPage extracts mailto, JSON-LD, microdata, visible text and obfuscated emails', () => {
  const html = `<!doctype html><html lang="fr"><head>
    <title>Contact | Clinique Atlas</title>
    <meta name="description" content="Contactez notre clinique">
    <script type="application/ld+json">
      {"@context":"https://schema.org","@type":"Dentist","email":"direction@clinique-atlas.ma"}
    </script>
    <script id="__NEXT_DATA__" type="application/json">
      {"props":{"contact":{"mail":"support@clinique-atlas.ma"}}}
    </script>
  </head><body>
    <nav>
      <a href="/">Accueil</a>
      <a href="/contact">Contact</a>
      <a href="/a-propos">À propos</a>
      <a href="/mentions-legales">Mentions légales</a>
      <a href="/login">Connexion</a>
    </nav>
    <main>
      <h1>Nous contacter</h1>
      <a href="mailto:info@clinique-atlas.ma?subject=Bonjour">Écrivez-nous</a>
      <p>Email visible : contact@clinique-atlas.ma et bonjour&#64;clinique-atlas.ma</p>
      <p>Forme obfusquée : secret [at] clinique-atlas [dot] ma</p>
      <p>Faux positifs : test@example.com, logo@2x.png, noreply@clinique-atlas.ma, webmaster@clinique-atlas.ma</p>
      <div itemscope itemtype="https://schema.org/Dentist">
        <span itemprop="email">cabinet@clinique-atlas.ma</span>
      </div>
      <meta itemprop="email" content="meta@clinique-atlas.ma">
      <a href="https://www.facebook.com/cliniqueatlas">Facebook</a>
    </main>
  </body></html>`;
  const result = extractPage(html, 'https://clinique-atlas.ma/contact', {
    businesses: [{ businessId: 'b1', canonicalName: 'Clinique Atlas' }]
  });
  const byEmail = new Map();
  for (const occ of result.occurrences) {
    if (!byEmail.has(occ.normalizedEmail)) byEmail.set(occ.normalizedEmail, new Set());
    byEmail.get(occ.normalizedEmail).add(occ.extractionMethod);
  }
  assert.ok(byEmail.get('info@clinique-atlas.ma').has('mailto'));
  assert.ok(byEmail.get('contact@clinique-atlas.ma').has('visible_text'));
  assert.ok(byEmail.get('bonjour@clinique-atlas.ma').has('visible_text'));
  assert.ok(byEmail.get('direction@clinique-atlas.ma').has('json_ld'));
  assert.ok(byEmail.get('support@clinique-atlas.ma').has('structured_data'));
  assert.ok(byEmail.get('cabinet@clinique-atlas.ma').has('structured_data'));
  assert.ok(byEmail.get('meta@clinique-atlas.ma').has('structured_data'));
  assert.ok(byEmail.get('secret@clinique-atlas.ma').has('text_representation'));
  assert.ok(byEmail.get('noreply@clinique-atlas.ma').has('visible_text'));
  assert.ok(byEmail.get('webmaster@clinique-atlas.ma').has('visible_text'));
  assert.ok(!byEmail.has('test@example.com'));
  assert.ok(!byEmail.has('logo@2x.png'));
  assert.ok(result.filtered.byReason.placeholder_domain >= 1);
  assert.ok(result.filtered.byReason.asset_filename >= 1);
  assert.equal(result.metadata.language, 'fr');
  assert.equal(result.metadata.title, 'Contact | Clinique Atlas');
  assert.ok(result.links.some((link) => link.url === 'https://clinique-atlas.ma/a-propos'));
  assert.ok(result.links.some((link) => link.url === 'https://clinique-atlas.ma/mentions-legales'));
  assert.ok(!result.links.some((link) => link.url === 'https://clinique-atlas.ma/contact'));
  assert.ok(!result.links.some((link) => link.url.includes('/login')));
  assert.ok(!result.links.some((link) => link.url.includes('facebook.com')));
  const aboutLink = result.links.find((link) => link.url.endsWith('/a-propos'));
  assert.equal(aboutLink.pageKind, 'about');
  const visible = result.occurrences.find((occ) => occ.normalizedEmail === 'contact@clinique-atlas.ma');
  assert.equal(visible.originalValue, 'contact@clinique-atlas.ma');
  assert.equal(visible.context.role, 'professional_generic');
});

test('extractPage marks rendered extraction method and handles mailto lists', () => {
  const html = `<html><body><a href="mailto:a@clinique.ma,b@clinique.ma">Mail</a></body></html>`;
  const result = extractPage(html, 'https://clinique.ma/contact', { rendered: true });
  const methods = new Set(result.occurrences.map((occ) => occ.extractionMethod));
  assert.ok(methods.has('mailto'));
  assert.ok(result.occurrences.some((occ) => occ.normalizedEmail === 'a@clinique.ma'));
  assert.ok(result.occurrences.some((occ) => occ.normalizedEmail === 'b@clinique.ma'));
});

test('multilingual link discovery prioritizes contact/about/legal/location/directory pages', () => {
  const base = normalizePageUrl('https://exemple.ma/');
  const link = (href, anchor, navFooter = true) => scoreLink({
    urlInfo: normalizePageUrl(href, 'https://exemple.ma/'),
    anchorText: anchor,
    navFooter,
    businesses: []
  });
  assert.equal(link('/contact', 'Contact').pageKind, 'contact');
  assert.equal(link('/nous-contacter', 'Nous contacter').pageKind, 'contact');
  assert.equal(link('/contacteer-ons', 'Contacteer ons').pageKind, 'contact');
  assert.equal(link('/iletisim', 'İletişim').pageKind, 'contact');
  assert.equal(link('/اتصل-بنا', 'اتصل بنا').pageKind, 'contact');
  assert.equal(link('/kontakt', 'Kontakt').pageKind, 'contact');
  assert.equal(link('/a-propos', 'À propos').pageKind, 'about');
  assert.equal(link('/mentions-legales', 'Mentions légales').pageKind, 'legal');
  assert.equal(link('/nos-cliniques', 'Nos cliniques').pageKind, 'location');
  assert.equal(link('/notre-equipe', 'Notre équipe').pageKind, 'directory');
  assert.ok(link('/contact', 'Contact').priority > link('/a-propos', 'À propos').priority);
  assert.equal(link('/wp-login.php', 'Login'), null);
  assert.equal(link('/images/photo.jpg', 'Photo', true), null);
  assert.equal(isExcludedPath('/panier'), true);
  assert.equal(pageKindFromText('Contactez-nous'), 'contact');
  assert.equal(base.path, '/');
});

test('branch links score higher and multilingual page kinds work without businesses', () => {
  const urlInfo = normalizePageUrl('https://shared-clinic.ma/clinique-targa/contact');
  const scored = scoreLink({
    urlInfo,
    anchorText: 'Contact Targa',
    navFooter: true,
    businesses: [
      { businessId: 'b1', canonicalName: 'Clinique Dentaire Targa' },
      { businessId: 'b2', canonicalName: 'Centre Dentaire Inara' }
    ]
  });
  assert.ok(scored.branchTokens.includes('targa'));
  assert.ok(scored.priority >= 160);
  const other = scoreLink({
    urlInfo: normalizePageUrl('https://shared-clinic.ma/contact'),
    anchorText: 'Contact',
    navFooter: true,
    businesses: [{ businessId: 'b1', canonicalName: 'Clinique Dentaire Targa' }]
  });
  assert.ok(scored.priority > other.priority);
});

test('needsBrowserFallback detects JS app shells but not rich server-rendered pages', () => {
  const shell = `<html><body><div id="root"></div><script src="/app.js"></script></body></html>`;
  assert.equal(needsBrowserFallback({
    html: shell, status: 200, occurrences: [], links: [],
    metadata: { visibleTextLength: 0 }
  }), true);
  const full = `<html><body><nav><a href="/contact">Contact</a><a href="/about">About</a><a href="/legal">Legal</a></nav>
    <h1>Bienvenue</h1><p>${'Contenu '.repeat(100)}</p><p>info@clinique.ma</p>
    <script src="/app.js"></script><div id="root"></div></body></html>`;
  const result = extractPage(full, 'https://clinique.ma/');
  assert.equal(needsBrowserFallback({
    html: full, status: 200, occurrences: result.occurrences, links: result.links,
    metadata: result.metadata
  }), false);
  assert.equal(needsBrowserFallback({
    html: shell, status: 403, occurrences: [], links: [], metadata: {}
  }), false);
});

test('ranking: nameTokens strips generic words and keeps branch tokens', () => {
  assert.deepEqual(nameTokens('Clinique Dentaire Targa'), ['targa']);
  assert.deepEqual(nameTokens('Centre Dentaire Inara'), ['inara']);
  assert.ok(nameTokens('Dr Ahmed Benali').includes('ahmed'));
  assert.ok(nameTokens('Dr Ahmed Benali').includes('benali'));
  assert.deepEqual(nameTokens('Dental Clinic'), []);
});

test('ranking: association resolves shared websites using branch evidence and marks ambiguity', () => {
  const website = {
    hostname: 'www.shared-clinic.ma',
    registeredDomain: 'shared-clinic.ma',
    path: '/'
  };
  const businesses = [
    { businessId: 'b1', canonicalName: 'Clinique Dentaire Targa' },
    { businessId: 'b2', canonicalName: 'Centre Dentaire Inara' }
  ];
  const email = {
    normalizedEmail: 'contact@shared-clinic.ma',
    localPart: 'contact',
    domain: 'shared-clinic.ma',
    registeredDomain: 'shared-clinic.ma',
    role: 'professional_generic',
    isExternalProvider: false
  };
  const targa = computeAssociation({
    email,
    website,
    page: {
      path: '/clinique-targa/contact',
      title: 'Contact | Clinique Dentaire Targa',
      headings: ['Clinique Dentaire Targa'],
      pageKind: 'contact'
    },
    businesses
  });
  assert.equal(targa.length, 1);
  assert.equal(targa[0].business.businessId, 'b1');
  assert.equal(targa[0].status, 'confirmed');
  assert.equal(targa[0].evidence.sharedWebsite, true);

  const ambiguous = computeAssociation({
    email,
    website,
    page: {
      path: '/',
      title: 'Accueil',
      headings: ['Bienvenue'],
      textExcerpt: 'Nos cliniques à Marrakech',
      pageKind: 'homepage'
    },
    businesses
  });
  assert.equal(ambiguous.length, 2);
  assert.ok(ambiguous.every((assoc) => assoc.status === 'uncertain'));
  assert.ok(ambiguous.every((assoc) => assoc.qualityScore === undefined));

  const single = computeAssociation({
    email,
    website: { hostname: 'clinique.ma', registeredDomain: 'clinique.ma', path: '/' },
    page: { path: '/contact', pageKind: 'contact' },
    businesses: [{ businessId: 'b3', canonicalName: 'Clinique Atlas' }]
  });
  assert.equal(single[0].status, 'uncertain');
  assert.equal(single[0].evidence.domainMatch, 'third_party');

  const matching = computeAssociation({
    email: { ...email, domain: 'clinique.ma', registeredDomain: 'clinique.ma' },
    website: { hostname: 'clinique.ma', registeredDomain: 'clinique.ma', path: '/' },
    page: { path: '/contact', pageKind: 'contact' },
    businesses: [{ businessId: 'b4', canonicalName: 'Clinique Atlas' }]
  });
  assert.equal(matching[0].status, 'confirmed');
  assert.equal(matching[0].evidence.domainMatch, 'matching_domain');

  const external = computeAssociation({
    email: { ...email, normalizedEmail: 'cliniqueatlas@gmail.com', domain: 'gmail.com', registeredDomain: 'gmail.com', isExternalProvider: true },
    website: { hostname: 'clinique.ma', registeredDomain: 'clinique.ma', path: '/' },
    page: { path: '/contact', pageKind: 'contact' },
    businesses: [{ businessId: 'b5', canonicalName: 'Clinique Atlas' }]
  });
  assert.equal(external[0].status, 'confirmed');
  assert.equal(external[0].evidence.domainMatch, 'external_provider');
});

test('ranking: quality score orders validation, domain, page relevance, role and association', () => {
  const website = { hostname: 'clinique.ma', registeredDomain: 'clinique.ma', path: '/' };
  const email = {
    normalizedEmail: 'contact@clinique.ma', localPart: 'contact', domain: 'clinique.ma',
    registeredDomain: 'clinique.ma', role: 'professional_generic', isExternalProvider: false
  };
  const confirmed = { status: 'confirmed', evidence: { sharedWebsite: false } };
  const uncertain = { status: 'uncertain', evidence: { sharedWebsite: true, branchEvidence: { score: 0 } } };
  const high = computeEmailQuality({
    email, website, page: { pageKind: 'contact' }, extractionMethod: 'mailto',
    validationStatus: 'domain_valid', association: confirmed
  });
  const low = computeEmailQuality({
    email: { ...email, role: 'no_reply' }, website,
    page: { pageKind: 'other' }, extractionMethod: 'text_representation',
    validationStatus: 'invalid_syntax', association: uncertain
  });
  assert.ok(high.score > low.score);
  assert.equal(high.breakdown.validation, 25);
  assert.equal(high.breakdown.domainMatch, 20);
  assert.equal(high.breakdown.pageRelevance, 15);
  assert.equal(low.breakdown.validation, 0);
  assert.ok(isQualifiedAssociation(confirmed, { validationStatus: 'domain_valid', role: 'professional_generic' }));
  assert.equal(isQualifiedAssociation(uncertain, { validationStatus: 'domain_valid', role: 'professional_generic' }), false);
  assert.equal(isQualifiedAssociation(confirmed, { validationStatus: 'domain_valid', role: 'no_reply' }), false);
  assert.ok(comparePreferredEmails(
    { associationStatus: 'confirmed', qualityScore: 80, normalizedEmail: 'a@x.ma' },
    { associationStatus: 'uncertain', qualityScore: 95, normalizedEmail: 'b@x.ma' }
  ) < 0);
});

test('SSRF guard blocks private, loopback, link-local and non-public targets', async () => {
  assert.equal(isPublicAddress('127.0.0.1'), false);
  assert.equal(isPublicAddress('10.1.2.3'), false);
  assert.equal(isPublicAddress('172.16.0.1'), false);
  assert.equal(isPublicAddress('192.168.1.1'), false);
  assert.equal(isPublicAddress('169.254.169.254'), false);
  assert.equal(isPublicAddress('100.64.0.1'), false);
  assert.equal(isPublicAddress('::1'), false);
  assert.equal(isPublicAddress('fc00::1'), false);
  assert.equal(isPublicAddress('fe80::1'), false);
  assert.equal(isPublicAddress('::ffff:127.0.0.1'), false);
  assert.equal(isPublicAddress('8.8.8.8'), true);
  assert.equal(isLiteralIp('[::1]'), true);
  assert.equal(stripBrackets('[::1]'), '::1');

  const guard = new SsrfGuard({
    resolve: async (host) => {
      if (host === 'private.example') return [{ address: '10.0.0.5', family: 4 }];
      return [{ address: '93.184.216.34', family: 4 }];
    }
  });
  assert.equal((await guard.validateUrl('http://127.0.0.1/')).reason, 'blocked_address');
  assert.equal((await guard.validateUrl('http://localhost/')).reason, 'blocked_hostname');
  assert.equal((await guard.validateUrl('http://169.254.169.254/latest')).ok, false);
  assert.equal((await guard.validateUrl('file:///etc/passwd')).reason, 'unsupported_protocol');
  assert.equal((await guard.validateUrl('http://user:pass@example.org/')).reason, 'credentials_not_allowed');
  assert.equal((await guard.validateUrl('http://private.example/')).reason, 'blocked_address');
  assert.equal((await guard.validateUrl('http://public.example/')).ok, true);
  const allowed = new SsrfGuard({ allowPrivateNetwork: true });
  assert.equal((await allowed.validateUrl('http://127.0.0.1:8080/')).ok, true);
});

test('Semaphore enforces max concurrency and BoundedQueue bounds memory', async () => {
  const semaphore = new Semaphore(3);
  let active = 0;
  let maxActive = 0;
  const results = await Promise.all(Array.from({ length: 12 }, (_, index) => semaphore.run(async () => {
    active += 1;
    maxActive = Math.max(maxActive, active);
    await new Promise((resolve) => setTimeout(resolve, 5));
    active -= 1;
    return index;
  })));
  assert.equal(results.length, 12);
  assert.ok(maxActive <= 3);
  assert.equal(semaphore.snapshot().active, 0);
  const queue = new BoundedQueue(2);
  assert.equal(queue.push(1), true);
  assert.equal(queue.push(2), true);
  assert.equal(queue.push(3), false);
  assert.equal(queue.shift(), 1);
});

test('AdaptiveSemaphore backs off on rate limits and recovers under healthy load', async () => {
  let now = 0;
  const adaptive = new AdaptiveSemaphore({
    max: 10,
    min: 2,
    adaptive: true,
    intervalMs: 1000,
    clock: () => now,
    loadProvider: () => ({ cpuRatio: 0.1, memoryRatio: 0.1, latencyBudgetMs: 1000 })
  });
  for (let i = 0; i < 6; i += 1) {
    await adaptive.run(async () => {
      adaptive.noteRateLimited();
    });
  }
  now += 1001;
  await adaptive.run(async () => {});
  assert.ok(adaptive.semaphore.max < 10);
  const reduced = adaptive.semaphore.max;
  assert.ok(reduced >= 2);
  for (let round = 0; round < 5; round += 1) {
    now += 1001;
    for (let i = 0; i < 10; i += 1) await adaptive.run(async () => {});
  }
  assert.ok(adaptive.semaphore.max >= reduced);
});

test('DomainScheduler enforces per-domain concurrency, pacing and rate-limit backoff', async () => {
  let now = 0;
  const scheduler = new DomainScheduler({
    maxConcurrentPerDomain: 1,
    minDelayMs: 0,
    rateLimitBackoffMs: 50,
    clock: () => now
  });
  const release1 = await scheduler.acquire('example.ma');
  assert.ok(release1);
  let secondAcquired = false;
  const second = scheduler.acquire('example.ma', { pollMs: 5 }).then((release) => {
    secondAcquired = true;
    return release;
  });
  await new Promise((resolve) => setTimeout(resolve, 15));
  assert.equal(secondAcquired, false);
  release1();
  const release2 = await second;
  assert.equal(secondAcquired, true);
  release2();
  const delay = scheduler.recordRateLimit('example.ma', null);
  assert.equal(delay, 50);
  let stopped = false;
  const blocked = await scheduler.acquire('example.ma', {
    shouldStop: () => { stopped = true; return true; },
    pollMs: 5
  });
  assert.equal(stopped, true);
  assert.equal(blocked, null);
  const snapshot = scheduler.snapshot();
  assert.equal(snapshot.rateLimited, 1);
});

class FakeDnsRepository {
  constructor() {
    this.cache = new Map();
    this.upserts = [];
  }
  async getDnsCache(hostname, recordType) {
    return this.cache.get(`${hostname}|${recordType}`) || null;
  }
  async upsertDnsCache(entry) {
    this.upserts.push(entry);
    this.cache.set(`${entry.hostname}|${entry.recordType}`, {
      hostname: entry.hostname,
      record_type: entry.recordType,
      records: entry.records,
      status: entry.status,
      reason: entry.reason,
      expires_at: entry.expiresAt,
      transient: entry.transient
    });
  }
}

test('DNS validator classifies MX, null MX, implicit MX, NXDOMAIN, temp failures and caches', async () => {
  let now = Date.parse('2026-01-01T00:00:00Z');
  const calls = { mx: 0, a: 0 };
  const resolver = {
    async resolveMx(domain) {
      calls.mx += 1;
      if (domain === 'mx-ok.ma') return [{ priority: 10, exchange: 'mail.mx-ok.ma' }];
      if (domain === 'null-mx.ma') return [{ priority: 0, exchange: '' }];
      if (domain === 'implicit.ma') { const error = new Error('no mx'); error.code = 'ENODATA'; throw error; }
      if (domain === 'nxdomain.ma') { const error = new Error('nx'); error.code = 'ENOTFOUND'; throw error; }
      if (domain === 'tempfail.ma') { const error = new Error('servfail'); error.code = 'ESERVFAIL'; throw error; }
      if (domain === 'nodata.ma') { const error = new Error('no mx'); error.code = 'ENODATA'; throw error; }
      if (domain === 'slow.ma') {
        await new Promise((resolve) => setTimeout(resolve, 10));
        return [{ priority: 5, exchange: 'mx.slow.ma' }];
      }
      const error = new Error('unknown'); error.code = 'ENOTFOUND'; throw error;
    },
    async resolve4(domain) {
      calls.a += 1;
      if (domain === 'implicit.ma') return ['203.0.113.10'];
      if (domain === 'nodata.ma') { const error = new Error('none'); error.code = 'ENODATA'; throw error; }
      const error = new Error('none'); error.code = 'ENOTFOUND'; throw error;
    },
    async resolve6() {
      const error = new Error('none'); error.code = 'ENODATA'; throw error;
    }
  };
  const repository = new FakeDnsRepository();
  const config = loadConfig({});
  const validator = new DnsValidator({
    repository,
    config,
    resolver,
    clock: () => now
  });

  const ok = await validator.validateEmail('info@mx-ok.ma');
  assert.equal(ok.status, 'domain_valid');
  assert.equal(ok.mailRoute, 'mx');
  assert.equal(ok.cacheHit, false);
  assert.equal(ok.details.mailboxVerified, false);
  assert.equal(ok.details.deliverabilityClaimed, false);
  const callsBefore = calls.mx;
  const cached = await validator.validateEmail('contact@mx-ok.ma');
  assert.equal(cached.status, 'domain_valid');
  assert.equal(cached.cacheHit, true);
  assert.equal(calls.mx, callsBefore);

  const nullMx = await validator.validateEmail('info@null-mx.ma');
  assert.equal(nullMx.status, 'null_mx');
  assert.equal(nullMx.mailRoute, 'none');

  const implicit = await validator.validateEmail('hello@implicit.ma');
  assert.equal(implicit.status, 'domain_valid');
  assert.equal(implicit.mailRoute, 'implicit_mx');
  assert.equal(implicit.mxStatus, 'absent');
  assert.equal(implicit.aRecords.length, 1);

  const nx = await validator.validateEmail('x@nxdomain.ma');
  assert.equal(nx.status, 'invalid_domain');
  assert.equal(nx.reason, 'dns_nxdomain');

  const temp = await validator.validateEmail('x@tempfail.ma');
  assert.equal(temp.status, 'temporary_failure');
  assert.equal(temp.temporary, true);
  assert.equal(temp.mailRoute, 'unknown');

  const noRoute = await validator.validateEmail('x@nodata.ma');
  assert.equal(noRoute.status, 'no_mail_route');

  const badSyntax = await validator.validateEmail('not-an-email');
  assert.equal(badSyntax.status, 'invalid_syntax');
  const placeholder = await validator.validateEmail('test@example.com');
  assert.equal(placeholder.status, 'invalid_domain');
  assert.equal(placeholder.reason, 'placeholder_domain');

  // Temp failure cache expires quickly and retries DNS.
  now += 61000;
  const mxCallsBeforeRetry = calls.mx;
  await validator.validateEmail('x@tempfail.ma');
  assert.equal(calls.mx, mxCallsBeforeRetry + 1);

  // Concurrent lookups for the same domain share an in-flight DNS request.
  const mxCallsBeforeDedupe = calls.mx;
  const [a, b] = await Promise.all([
    validator.validateEmail('a@slow.ma'),
    validator.validateEmail('b@slow.ma')
  ]);
  assert.equal(a.status, 'domain_valid');
  assert.equal(b.status, 'domain_valid');
  assert.equal(calls.mx, mxCallsBeforeDedupe + 1);
  assert.ok(repository.upserts.some((entry) => entry.transient === true));
});

test('fetcher handles redirects, size limits, content types, rate limits and restrictions', async () => {
  const server = http.createServer((request, response) => {
    const url = new URL(request.url, 'http://127.0.0.1');
    if (url.pathname === '/ok') {
      response.writeHead(200, { 'content-type': 'text/html; charset=utf-8' });
      response.end('<html><body>ok info@clinique.ma</body></html>');
    } else if (url.pathname === '/redirect') {
      response.writeHead(302, { location: '/ok' });
      response.end();
    } else if (url.pathname === '/loop') {
      response.writeHead(302, { location: '/loop' });
      response.end();
    } else if (url.pathname === '/big') {
      response.writeHead(200, { 'content-type': 'text/html' });
      response.end(`<html>${'a'.repeat(5000)}</html>`);
    } else if (url.pathname === '/json') {
      response.writeHead(200, { 'content-type': 'application/json' });
      response.end('{"ok":true}');
    } else if (url.pathname === '/rate') {
      response.writeHead(429, { 'content-type': 'text/html', 'retry-after': '2' });
      response.end('slow down');
    } else if (url.pathname === '/captcha') {
      response.writeHead(200, { 'content-type': 'text/html' });
      response.end('<html><head><title>Just a moment...</title></head><body>checking your browser</body></html>');
    } else if (url.pathname === '/forbidden') {
      response.writeHead(403, { 'content-type': 'text/html' });
      response.end('<html><head><title>Access denied</title></head><body>no</body></html>');
    } else if (url.pathname === '/missing') {
      response.writeHead(404, { 'content-type': 'text/html' });
      response.end('<html><body>not found</body></html>');
    } else if (url.pathname === '/server-error') {
      response.writeHead(503, { 'content-type': 'text/html' });
      response.end('<html><body>temporary outage</body></html>');
    } else {
      response.writeHead(404);
      response.end();
    }
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = server.address().port;
  const base = `http://127.0.0.1:${port}`;
  const config = {
    ...loadConfig({}),
    allowPrivateNetwork: true,
    maxResponseBytes: 1024,
    maxRedirects: 2,
    requestTimeoutMs: 2000,
    connectTimeoutMs: 1000,
    httpFallbackToHttp: false
  };
  const guard = new SsrfGuard({ allowPrivateNetwork: true });
  const fetcher = new HttpFetcher({ config, guard });
  try {
    const ok = await fetcher.fetchPage(`${base}/ok`);
    assert.equal(ok.ok, true);
    assert.equal(ok.status, 200);
    assert.ok(ok.html.includes('info@clinique.ma'));

    const redirected = await fetcher.fetchPage(`${base}/redirect`);
    assert.equal(redirected.ok, true);
    assert.equal(redirected.finalUrl, `${base}/ok`);
    assert.equal(redirected.redirectChain.length, 1);

    const loop = await fetcher.fetchPage(`${base}/loop`);
    assert.equal(loop.ok, false);
    assert.equal(loop.errorReason, 'too_many_redirects');

    const big = await fetcher.fetchPage(`${base}/big`);
    assert.equal(big.ok, false);
    assert.equal(big.errorReason, 'response_too_large');

    const json = await fetcher.fetchPage(`${base}/json`);
    assert.equal(json.ok, false);
    assert.equal(json.errorReason, 'unsupported_content_type');

    let rateLimitNotified = null;
    const rate = await fetcher.fetchPage(`${base}/rate`, {
      onRateLimit: (ms) => { rateLimitNotified = ms; }
    });
    assert.equal(rate.ok, false);
    assert.equal(rate.restricted, true);
    assert.equal(rate.errorReason, 'rate_limited');
    assert.equal(rate.retryAfterMs, 2000);
    assert.equal(rateLimitNotified, 2000);

    const captcha = await fetcher.fetchPage(`${base}/captcha`);
    assert.equal(captcha.restricted, true);
    assert.equal(captcha.errorReason, 'captcha');
    assert.equal(captcha.temporary, false);

    const forbidden = await fetcher.fetchPage(`${base}/forbidden`);
    assert.equal(forbidden.restricted, true);
    assert.equal(forbidden.errorReason, 'access_restricted');

    const missing = await fetcher.fetchPage(`${base}/missing`);
    assert.equal(missing.ok, false);
    assert.equal(missing.errorReason, 'not_found');
    assert.equal(missing.temporary, false);

    const serverError = await fetcher.fetchPage(`${base}/server-error`);
    assert.equal(serverError.ok, false);
    assert.equal(serverError.errorReason, 'server_error');
    assert.equal(serverError.temporary, true);

    const strictFetcher = new HttpFetcher({ config: { ...config, allowPrivateNetwork: false }, guard: new SsrfGuard() });
    const blocked = await strictFetcher.fetchPage(`${base}/ok`);
    assert.equal(blocked.ok, false);
    assert.equal(blocked.errorReason, 'ssrf_blocked');
    await strictFetcher.close();
  } finally {
    await fetcher.close();
    await new Promise((resolve) => server.close(resolve));
  }
});

test('fetcher helper functions detect restrictions and retry-after values', () => {
  assert.equal(detectRestriction(429, {}, '').reason, 'rate_limited');
  assert.equal(detectRestriction(200, { 'cf-mitigated': 'challenge' }, '').reason, 'captcha');
  assert.equal(detectRestriction(200, {}, '<title>Access Denied</title>').reason, 'access_restricted');
  assert.equal(detectRestriction(200, {}, '<html><body>normal</body></html>').restricted, false);
  assert.equal(parseRetryAfter('3'), 3000);
  const future = new Date(Date.now() + 5000).toUTCString();
  const parsed = parseRetryAfter(future);
  assert.ok(parsed > 0 && parsed <= 6000);
  const categorized = categorizeFetchError(Object.assign(new Error('timeout'), { name: 'TimeoutError' }));
  assert.equal(categorized.reason, 'timeout');
  assert.equal(categorized.temporary, true);
});
