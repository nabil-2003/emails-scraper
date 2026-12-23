'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { DohResolver } = require('../src/doh-resolver');
const { SsrfGuard } = require('../src/security');
const { DnsValidator } = require('../src/dns');
const { HttpFetcher } = require('../src/fetcher');

const config = {
  dnsTimeoutMs: 100, dohTimeoutMs: 100, dohEnabled: true,
  dohUrl: 'https://1.1.1.1/dns-query', dnsCacheTtlSeconds: 3600,
  dnsNegativeTtlSeconds: 300, dnsTempTtlSeconds: 1,
  dnsConcurrency: 2, dnsMinConcurrency: 1, adaptiveConcurrency: false,
  adaptiveIntervalMs: 5000
};
const timeout = () => Object.assign(new Error('timeout'), { code: 'ETIMEOUT' });
const native = {
  resolve4: async () => { throw timeout(); },
  resolve6: async () => { throw timeout(); },
  resolveMx: async () => { throw timeout(); }
};
const response = (body) => ({ ok: true, json: async () => body });

test('DoH deduplicates transient MX fallback and honors TTL', async () => {
  let now = 0;
  let calls = 0;
  const resolver = new DohResolver({ config, native, clock: () => now, fetchImpl: async () => {
    calls++;
    return response({ Status: 0, Answer: [{ type: 15, TTL: 2, data: '10 mail.example.org.' }] });
  } });
  const [a, b] = await Promise.all([resolver.resolveMx('example.org'), resolver.resolveMx('example.org')]);
  assert.deepEqual(a, [{ priority: 10, exchange: 'mail.example.org' }]);
  assert.deepEqual(b, a);
  assert.equal(calls, 1);
  assert.equal(resolver.metrics.deduplicated, 1);
  await resolver.resolveMx('example.org');
  assert.equal(calls, 1);
  now = 2001;
  await resolver.resolveMx('example.org');
  assert.equal(calls, 2);
});

test('DoH distinguishes NXDOMAIN, NODATA, SERVFAIL and null MX', async () => {
  for (const [body, code] of [
    [{ Status: 3 }, 'ENOTFOUND'],
    [{ Status: 0, Answer: [] }, 'ENODATA'],
    [{ Status: 2 }, 'ESERVFAIL']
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

test('native definitive errors do not trigger fallback', async () => {
  let calls = 0;
  const resolver = new DohResolver({ config, native: {
    ...native, resolveMx: async () => { throw Object.assign(new Error('missing'), { code: 'ENOTFOUND' }); }
  }, fetchImpl: async () => { calls++; return response({ Status: 0 }); } });
  await assert.rejects(resolver.resolveMx('missing.example'), (error) => error.code === 'ENOTFOUND');
  assert.equal(calls, 0);
});

test('HTTP fetch revalidates redirect host after DoH fallback', async () => {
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
