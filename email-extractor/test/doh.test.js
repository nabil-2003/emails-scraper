'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { DohResolver, dohBootstrapLookup, PROVIDERS, chromiumSecureDnsSpec, chromiumLaunchOptions, installChromiumSecureDnsPolicy, normalizeDohConfig } = require('../src/doh-resolver');
const { SsrfGuard, createGuardedLookup } = require('../src/security');
const { DnsValidator } = require('../src/dns');
const { HttpFetcher } = require('../src/fetcher');
const { BrowserManager } = require('../src/browser');
const { loadConfig } = require('../src/config');

const config = {
  dnsTimeoutMs: 100,
  dohTimeoutMs: 100,
  dohEnabled: true,
  dohUrl: 'https://1.1.1.1/dns-query',
  dohSecondaryUrl: 'https://dns.google/dns-query',
  conventionalDnsFallback: false,
  dnsCacheTtlSeconds: 3600,
  dnsNegativeTtlSeconds: 300,
  dnsTempTtlSeconds: 1,
  dnsConcurrency: 2,
  dnsMinConcurrency: 1,
  adaptiveConcurrency: false,
  adaptiveIntervalMs: 5000
};
const timeout = () => Object.assign(new Error('timeout'), { code: 'ETIMEOUT' });
const native = {
  resolve4: async () => { throw timeout(); },
  resolve6: async () => { throw timeout(); },
  resolveMx: async () => { throw timeout(); }
};
const response = (body) => ({ ok: true, json: async () => body });

test('DoH-first deduplicates MX queries and honors TTL without system DNS', async () => {
  let now = 0;
  let calls = 0;
  let nativeCalls = 0;
  const resolver = new DohResolver({
    config,
    native: {
      resolveMx: async () => { nativeCalls++; throw timeout(); },
      resolve4: async () => { nativeCalls++; throw timeout(); },
      resolve6: async () => { nativeCalls++; throw timeout(); }
    },
    clock: () => now,
    fetchImpl: async () => {
      calls++;
      return response({ Status: 0, Answer: [{ type: 15, TTL: 2, data: '10 mail.example.org.' }] });
    }
  });
  const [a, b] = await Promise.all([resolver.resolveMx('example.org'), resolver.resolveMx('example.org')]);
  assert.deepEqual(a, [{ priority: 10, exchange: 'mail.example.org' }]);
  assert.deepEqual(b, a);
  assert.equal(calls, 1);
  assert.equal(nativeCalls, 0);
  assert.equal(resolver.metrics.deduplicated, 1);
  await resolver.resolveMx('example.org');
  assert.equal(calls, 1);
  now = 2001;
  await resolver.resolveMx('example.org');
  assert.equal(calls, 2);
});

test('DoH distinguishes NXDOMAIN, NODATA, SERVFAIL, REFUSED and null MX', async () => {
  for (const [body, code] of [
    [{ Status: 3 }, 'ENOTFOUND'],
    [{ Status: 0, Answer: [] }, 'ENODATA'],
    [{ Status: 2 }, 'ESERVFAIL'],
    [{ Status: 5 }, 'EREFUSED']
  ]) {
    const resolver = new DohResolver({ config, native, fetchImpl: async () => response(body) });
    await assert.rejects(resolver.resolveMx('example.org'), (error) => error.code === code);
  }
  const resolver = new DohResolver({ config, native, fetchImpl: async () => response({
    Status: 0, Answer: [{ type: 15, TTL: 60, data: '0 .' }]
  }) });
  const validator = new DnsValidator({ config, resolver });
  assert.equal((await validator.validateEmail('person@nullmx.ma')).status, 'null_mx');
});

test('definitive DoH answers do not query the secondary or conventional DNS', async () => {
  const hosts = [];
  let nativeCalls = 0;
  const resolver = new DohResolver({
    config,
    native: { resolveMx: async () => { nativeCalls++; throw timeout(); } },
    fetchImpl: async (url) => {
      hosts.push(url.hostname);
      return response({ Status: 3 });
    }
  });
  await assert.rejects(resolver.resolveMx('missing.example'), (error) => error.code === 'ENOTFOUND');
  assert.deepEqual(hosts, ['1.1.1.1']);
  assert.equal(nativeCalls, 0);
});

test('Cloudflare is primary and Google is secondary only after a transient failure', async () => {
  const hosts = [];
  let nativeCalls = 0;
  const resolver = new DohResolver({
    config,
    native: { resolveMx: async () => { nativeCalls++; return [{ priority: 1, exchange: 'system.example.' }]; } },
    fetchImpl: async (url) => {
      hosts.push(url.hostname);
      if (url.hostname === '1.1.1.1') return response({ Status: 2 });
      return response({ Status: 0, Answer: [{ type: 15, TTL: 30, data: '5 mx.example.org.' }] });
    }
  });
  const records = await resolver.resolveMx('example.org');
  assert.deepEqual(records, [{ priority: 5, exchange: 'mx.example.org' }]);
  assert.deepEqual(hosts, ['1.1.1.1', 'dns.google']);
  assert.equal(nativeCalls, 0);
});

test('conventional external DNS stays disabled unless configured', async () => {
  let nativeCalls = 0;
  const disabled = new DohResolver({
    config,
    native: { resolveMx: async () => { nativeCalls++; throw timeout(); } },
    fetchImpl: async () => { throw timeout(); }
  });
  await assert.rejects(disabled.resolveMx('example.org'), (error) => error.code === 'ETIMEOUT');
  assert.equal(nativeCalls, 0);

  const enabled = new DohResolver({
    config: { ...config, conventionalDnsFallback: true },
    native: { resolveMx: async () => { nativeCalls++; return [{ priority: 9, exchange: 'fallback.example.' }]; } },
    fetchImpl: async () => { throw timeout(); }
  });
  assert.deepEqual(await enabled.resolveMx('example.org'), [{ priority: 9, exchange: 'fallback.example' }]);
  assert.equal(nativeCalls, 1);
  assert.equal(enabled.metrics.fallbacks, 1);
});

test('internal, localhost and Docker names never use public DoH', async () => {
  const seen = [];
  let fetches = 0;
  const resolver = new DohResolver({
    config,
    native,
    fetchImpl: async () => { fetches++; throw new Error('public DoH must not be used'); },
    systemLookup: async (host) => {
      seen.push(host);
      return [{ address: host === 'localhost' ? '127.0.0.1' : '10.0.0.8', family: 4 }];
    }
  });
  for (const host of ['postgres', 'localhost', 'host.docker.internal', 'db.internal']) {
    const result = await resolver.lookup(host, { all: true });
    assert.equal(result[0].address, host === 'localhost' ? '127.0.0.1' : '10.0.0.8');
  }
  assert.equal(fetches, 0);
  assert.deepEqual([...new Set(seen)].sort(), ['db.internal', 'host.docker.internal', 'localhost', 'postgres']);
});

test('localhost still resolves through the system hosts data', async () => {
  let fetches = 0;
  const resolver = new DohResolver({
    config,
    native,
    fetchImpl: async () => { fetches++; throw new Error('DoH'); }
  });
  const addresses = await resolver.lookup('localhost', { all: true });
  assert.equal(fetches, 0);
  assert.ok(addresses.some((item) => item.address === '127.0.0.1' || item.address === '::1'));
});

test('DoH bootstrap refuses conventional resolution and does not pin target addresses', async () => {
  const addresses = await new Promise((resolve, reject) => {
    dohBootstrapLookup(PROVIDERS.cloudflare, 'cloudflare-dns.com', { all: true }, (error, result) => {
      if (error) reject(error);
      else resolve(result);
    });
  });
  assert.deepEqual(addresses.map((item) => item.address), ['1.1.1.1', '1.0.0.1']);
  const refused = await new Promise((resolve) => {
    dohBootstrapLookup(PROVIDERS.cloudflare, 'secure.geonames.org', {}, (error) => resolve(error));
  });
  assert.equal(refused.code, 'EAI_AGAIN');
  const rules = chromiumSecureDnsSpec(config).rules;
  assert.equal(rules.some((rule) => rule.includes('secure.geonames.org')), false);
  assert.ok(rules.every((rule) => /^(chrome\.cloudflare-dns\.com|cloudflare-dns\.com|one\.one\.one\.one|dns\.google|dns\.google\.com)$/.test(rule.split(' ')[1])));
  assert.ok(rules.every((rule) => ['1.1.1.1', '1.0.0.1', '8.8.8.8', '8.8.4.4'].includes(rule.split(' ')[2])));
});

test('HTTP SSRF guard rejects private DoH answers and accepts public addresses', async () => {
  const privateResolver = new DohResolver({ config, native, fetchImpl: async (url) => response({
    Status: 0, Answer: [{ type: url.searchParams.get('type') === 'A' ? 1 : 28,
      TTL: 60, data: url.searchParams.get('type') === 'A' ? '127.0.0.1' : '::1' }]
  }) });
  const privateGuard = new SsrfGuard({ resolve: privateResolver.lookup.bind(privateResolver) });
  assert.equal((await privateGuard.validateUrl('https://example.org/')).reason, 'blocked_address');
  const publicResolver = new DohResolver({ config, native, fetchImpl: async (url) => response({
    Status: 0, Answer: url.searchParams.get('type') === 'A' ? [{ type: 1, TTL: 60, data: '1.1.1.1' }] : []
  }) });
  const publicGuard = new SsrfGuard({ resolve: publicResolver.lookup.bind(publicResolver) });
  assert.equal((await publicGuard.validateUrl('https://example.org/')).ok, true);
});

test('cached DoH answers stay pinned against a later private rebinding answer', async () => {
  let calls = 0;
  const resolver = new DohResolver({
    config,
    native,
    fetchImpl: async (url) => {
      calls++;
      if (url.searchParams.get('type') === 'AAAA') return response({ Status: 0, Answer: [] });
      return response({ Status: 0, Answer: [{ type: 1, TTL: 60, data: '1.1.1.1' }] });
    }
  });
  const guard = new SsrfGuard({ resolve: resolver.lookup.bind(resolver) });
  assert.equal((await guard.validateUrl('https://example.org/')).ok, true);
  const again = await guard.lookupSafe('example.org');
  assert.equal(again[0].address, '1.1.1.1');
  assert.equal(calls, 2);
});

test('connection-time lookup rejects a DNS rebinding answer', async () => {
  let calls = 0;
  const guard = new SsrfGuard({
    resolve: async () => {
      calls++;
      return calls === 1
        ? [{ address: '1.1.1.1', family: 4 }]
        : [{ address: '127.0.0.1', family: 4 }];
    }
  });
  assert.equal((await guard.validateUrl('https://rebind.example/')).ok, true);
  const lookup = createGuardedLookup(guard);
  const error = await new Promise((resolve) => {
    lookup('rebind.example', { all: true }, (lookupError) => resolve(lookupError));
  });
  assert.equal(error.reason, 'blocked_address');
  assert.equal(calls, 2);
});

test('HTTP fetch revalidates redirect host after DoH resolution', async () => {
  const resolver = new DohResolver({ config, native, fetchImpl: async (url) => response({
    Status: 0, Answer: url.searchParams.get('name') === 'safe.example' && url.searchParams.get('type') === 'A'
      ? [{ type: 1, TTL: 60, data: '1.1.1.1' }]
      : [{ type: 1, TTL: 60, data: '127.0.0.1' }]
  }) });
  const guard = new SsrfGuard({ resolve: resolver.lookup.bind(resolver) });
  let fetches = 0;
  const fetcher = new HttpFetcher({
    guard, config: { ...config, maxRedirects: 3, requestTimeoutMs: 1000,
      connectTimeoutMs: 1000, httpFallbackToHttp: false, userAgent: 'test' },
    dispatcher: {},
    fetchImpl: async () => {
      fetches++;
      return { status: 302, headers: new Headers({ location: 'https://private.example/' }), body: { cancel: async () => {} } };
    }
  });
  const result = await fetcher.fetchPage('https://safe.example/');
  assert.equal(fetches, 1);
  assert.equal(result.errorReason, 'ssrf_blocked');
});

test('headless Chromium launch uses full Chromium secure DNS, not the headless shell', async () => {
  const spec = chromiumSecureDnsSpec({ ...config, browserHeadless: true });
  assert.equal(spec.mode, 'secure');
  assert.equal(spec.channel, 'chromium');
  assert.equal(spec.effectiveInHeadless, true);
  assert.equal(spec.templates[0], 'https://chrome.cloudflare-dns.com/dns-query');
  assert.equal(spec.templates[1], 'https://dns.google/dns-query');
  assert.ok(spec.args.includes('--dns-over-https-mode=secure'));
  const shell = chromiumSecureDnsSpec({ ...config, chromiumExecutablePath: '/opt/chrome-headless-shell' });
  assert.equal(shell.effectiveInHeadless, false);
  const { options } = chromiumLaunchOptions({ ...loadConfig({}), installChromiumDohPolicy: false }, ['--disable-dev-shm-usage']);
  assert.equal(options.channel, 'chromium');
  assert.equal(options.headless, true);
  assert.ok(options.args.includes('--disable-dev-shm-usage'));
  assert.equal(normalizeDohConfig({}).conventionalDnsFallback, false);
});

test('M07 browser launch passes secure DNS options without starting Chromium policy writes', async () => {
  const launches = [];
  const manager = new BrowserManager({
    config: { ...loadConfig({}), installChromiumDohPolicy: false },
    guard: {},
    chromiumImpl: {
      launch: async (options) => {
        launches.push(options);
        return { isConnected: () => true, once() {}, close: async () => {} };
      }
    }
  });
  await manager.getBrowser();
  assert.equal(launches[0].channel, 'chromium');
  assert.equal(launches[0].headless, true);
  assert.ok(launches[0].args.some((arg) => arg.startsWith('--dns-over-https-templates=https://chrome.cloudflare-dns.com/')));
  await manager.close();
});

test('managed policy enables secure DoH for headless Chromium', () => {
  const files = new Map();
  const written = installChromiumSecureDnsPolicy(config, {
    directories: ['/virtual/policies/managed'],
    fsImpl: {
      mkdirSync() {},
      writeFileSync(path, body) { files.set(path, body); }
    }
  });
  assert.deepEqual(written, ['/virtual/policies/managed/micro-scraper-doh.json']);
  const policy = JSON.parse(files.get(written[0]));
  assert.equal(policy.DnsOverHttpsMode, 'secure');
  assert.equal(policy.BuiltInDnsClientEnabled, true);
  assert.match(policy.DnsOverHttpsTemplates, /^https:\/\/chrome\.cloudflare-dns\.com\/dns-query https:\/\/dns\.google\/dns-query$/);
});
