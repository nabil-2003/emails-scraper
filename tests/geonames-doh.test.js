'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { createGeoNamesClient, GeoNamesError } = require('../src/geonames');
const { loadConfig } = require('../src/config');
const { createDohBackedFetch, createPinnedLookup } = require('../email-extractor/src/doh-resolver');

const providerConfig = {
  geonamesUsername: 'test-user',
  geonamesBaseUrl: 'https://secure.geonames.org',
  geonamesTimeoutMs: 1000,
  geonamesPageSize: 1000,
  geonamesMaxStartRow: 5000,
  geonamesRateIntervalMs: 0,
  geonamesRetryAttempts: 0,
  geonamesRetryBaseMs: 1,
  geonamesQuotaManager: {
    admit: async () => ({ allowed: true }),
    release: async () => {},
    getStatus: async () => ({}),
    recordProviderCooldown: async () => '2027-01-02T00:00:00.000Z'
  }
};

test('GeoNames DoH defaults do not enable conventional DNS or embed provider addresses', () => {
  const config = loadConfig({});
  assert.equal(config.dohEnabled, true);
  assert.equal(config.dohUrl, 'https://cloudflare-dns.com/dns-query');
  assert.equal(config.dohSecondaryUrl, 'https://dns.google/dns-query');
  assert.equal(config.conventionalDnsFallback, false);
  assert.equal(JSON.stringify(config).includes('203.0.113.'), false);
});

test('injected GeoNames fetch tests still receive the configured hostname', async () => {
  let seen;
  const client = createGeoNamesClient({
    ...providerConfig,
    geonamesBaseUrl: 'https://example.test'
  }, async (url) => {
    seen = new URL(url);
    return new Response(JSON.stringify({ totalResultsCount: 0, geonames: [] }), { status: 200 });
  });
  assert.equal((await client.search({ country: 'NL' }, 0, 1)).totalResultsCount, 0);
  assert.equal(seen.hostname, 'example.test');
  assert.equal(seen.protocol, 'https:');
  assert.equal(seen.username, '');
});

test('GeoNames production transport preserves hostname, retries, quota and connect-time pinning', async () => {
  const lookedUp = [];
  let attempts = 0;
  const client = createGeoNamesClient({
    ...providerConfig,
    geonamesRetryAttempts: 1,
    dnsResolver: {
      lookup: async (host) => {
        lookedUp.push(host);
        return [{ address: '203.0.113.50', family: 4 }];
      }
    },
    undiciFetch: async (url, options) => {
      attempts++;
      const parsed = new URL(url);
      assert.equal(parsed.hostname, 'secure.geonames.org');
      assert.equal(parsed.protocol, 'https:');
      assert.equal(String(url).includes('203.0.113.50'), false);
      assert.ok(options.dispatcher);
      if (attempts === 1) throw new Error('temporary DNS failure');
      return new Response(JSON.stringify({ totalResultsCount: 0, geonames: [] }), { status: 200 });
    }
  });
  assert.equal((await client.search({ country: 'NL' }, 0, 10)).totalResultsCount, 0);
  assert.equal(attempts, 2);
  await client.close();

  const quotaAttempts = [];
  const quotaClient = createGeoNamesClient({
    ...providerConfig,
    geonamesRetryAttempts: 3,
    dnsResolver: { lookup: async () => [{ address: '203.0.113.50', family: 4 }] },
    undiciFetch: async () => {
      quotaAttempts.push(1);
      return new Response(JSON.stringify({ status: { value: 11, message: 'user over daily limit' } }), { status: 200 });
    }
  });
  await assert.rejects(
    quotaClient.search({ country: 'NL' }, 0, 10),
    (error) => error instanceof GeoNamesError && error.code === 'PROVIDER_QUOTA_EXCEEDED'
  );
  assert.equal(quotaAttempts.length, 1);
  await quotaClient.close();

  const transport = createDohBackedFetch({
    connectTimeoutMs: 1000,
    dnsResolver: {
      lookup: async (host) => {
        lookedUp.push(host);
        return [{ address: '1.1.1.1', family: 4 }];
      }
    },
    undiciFetch: async () => { throw new Error('must not fetch during lookup pin test'); }
  });
  const pinned = await new Promise((resolve, reject) => {
    transport.lookup('secure.geonames.org', { all: true }, (error, addresses) => {
      if (error) reject(error);
      else resolve(addresses);
    });
  });
  assert.equal(pinned[0].address, '1.1.1.1');
  assert.ok(lookedUp.includes('secure.geonames.org'));
  const blocked = await new Promise((resolve) => {
    createPinnedLookup({
      lookup: async () => [{ address: '10.1.2.3', family: 4 }]
    }, { rejectPrivate: true })('secure.geonames.org', { all: true }, (error) => resolve(error));
  });
  assert.equal(blocked.code, 'EBADHOST');
  await transport.close();
});
