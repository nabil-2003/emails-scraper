'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { BrowserManager } = require('../src/browser');
const { loadConfig } = require('../src/config');
const { chromiumSecureDnsSpec } = require('../../email-extractor/src/doh-resolver');

test('M04 secure DNS defaults to Cloudflare then Google with no conventional fallback', () => {
  const config = loadConfig({});
  assert.equal(config.dohEnabled, true);
  assert.equal(config.headless, true);
  assert.equal(config.dohUrl, 'https://cloudflare-dns.com/dns-query');
  assert.equal(config.dohSecondaryUrl, 'https://dns.google/dns-query');
  assert.equal(config.conventionalDnsFallback, false);
  const spec = chromiumSecureDnsSpec(config);
  assert.equal(spec.effectiveInHeadless, true);
  assert.equal(spec.channel, 'chromium');
  assert.equal(spec.args[0], '--dns-over-https-mode=secure');
  assert.equal(spec.rules.some((rule) => rule.includes('secure.geonames.org') || rule.includes('google.com/maps')), false);
});

test('M04 headless launch requests full Chromium secure DNS', async () => {
  const launches = [];
  const manager = new BrowserManager({
    ...loadConfig({}),
    installChromiumDohPolicy: false
  }, {
    launch: async (options) => {
      launches.push(options);
      return { isConnected: () => true, once() {}, close: async () => {} };
    }
  });
  await manager.getBrowser();
  assert.equal(launches[0].headless, true);
  assert.equal(launches[0].channel, 'chromium');
  assert.ok(launches[0].args.includes('--dns-over-https-mode=secure'));
  assert.match(launches[0].args.find((arg) => arg.startsWith('--dns-over-https-templates=')), /chrome\.cloudflare-dns\.com.*dns\.google/);
  assert.equal(launches[0].executablePath, undefined);
  await manager.close();
});

test('a headless-shell executable is reported as ineffective for secure DNS', () => {
  const spec = chromiumSecureDnsSpec({
    ...loadConfig({}),
    executablePath: '/usr/bin/chrome-headless-shell'
  });
  assert.equal(spec.effectiveInHeadless, false);
  assert.equal(spec.channel, undefined);
});
