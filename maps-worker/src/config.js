'use strict';

const { readDohUrl } = require('../../email-extractor/src/doh-resolver');

function integerEnv(env, name, fallback, minimum, maximum) {
  const raw = env[name];
  if (raw === undefined || raw === '') return fallback;
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < minimum || value > maximum) {
    throw new Error(`${name} must be an integer between ${minimum} and ${maximum}`);
  }
  return value;
}

function booleanEnv(env, name, fallback) {
  const raw = env[name];
  if (raw === undefined || raw === '') return fallback;
  if (raw === 'true') return true;
  if (raw === 'false') return false;
  throw new Error(`${name} must be either true or false`);
}

function loadConfig(env = process.env) {
  return {
    host: env.MAPS_WORKER_HOST || '0.0.0.0',
    port: integerEnv(env, 'MAPS_WORKER_PORT', 3004, 1, 65535),
    databaseUrl: env.DATABASE_URL || '',
    databasePoolSize: integerEnv(env, 'MAPS_WORKER_DATABASE_POOL_SIZE', 10, 2, 100),
    workerId: env.MAPS_WORKER_ID || '',
    searchPlannerUrl: (env.SEARCH_PLANNER_URL || 'http://127.0.0.1:3003').replace(/\/+$/, ''),
    plannerTimeoutMs: integerEnv(env, 'SEARCH_PLANNER_TIMEOUT_MS', 15000, 1, 120000),
    navigationTimeoutMs: integerEnv(env, 'MAPS_NAVIGATION_TIMEOUT_MS', 30000, 1000, 120000),
    loadingTimeoutMs: integerEnv(env, 'MAPS_LOADING_TIMEOUT_MS', 45000, 1000, 300000),
    stagnationTimeoutMs: integerEnv(env, 'MAPS_STAGNATION_TIMEOUT_MS', 60000, 5000, 600000),
    scrollSettleMs: integerEnv(env, 'MAPS_SCROLL_SETTLE_MS', 900, 100, 10000),
    pollIntervalMs: integerEnv(env, 'MAPS_POLL_INTERVAL_MS', 1000, 100, 30000),
    retryBaseMs: integerEnv(env, 'MAPS_RETRY_BASE_MS', 1500, 100, 60000),
    navigationAttempts: integerEnv(env, 'MAPS_NAVIGATION_ATTEMPTS', 2, 1, 5),
    headless: booleanEnv(env, 'MAPS_HEADLESS', true),
    executablePath: env.MAPS_CHROMIUM_EXECUTABLE_PATH || undefined,
    locale: env.MAPS_BROWSER_LOCALE || 'en-US',
    dohEnabled: booleanEnv(env, 'MAPS_DOH_ENABLED', true),
    dohUrl: readDohUrl(env, 'MAPS_DOH_URL', 'https://cloudflare-dns.com/dns-query'),
    dohSecondaryUrl: readDohUrl(env, 'MAPS_DOH_SECONDARY_URL', 'https://dns.google/dns-query'),
    conventionalDnsFallback: booleanEnv(env, 'MAPS_CONVENTIONAL_DNS_FALLBACK', false),
    detailEnabled: booleanEnv(env, 'MAPS_DETAIL_ENABLED', true),
    detailConcurrency: integerEnv(env, 'MAPS_DETAIL_CONCURRENCY', 2, 1, 20),
    detailLeaseSeconds: integerEnv(env, 'MAPS_DETAIL_LEASE_SECONDS', 120, 15, 3600),
    detailPollMs: integerEnv(env, 'MAPS_DETAIL_POLL_MS', 500, 50, 60000),
    detailNavigationTimeoutMs: integerEnv(env, 'MAPS_DETAIL_NAVIGATION_TIMEOUT_MS', 15000, 1000, 120000),
    detailLoadingTimeoutMs: integerEnv(env, 'MAPS_DETAIL_LOADING_TIMEOUT_MS', 10000, 500, 120000),
    detailMaxAttempts: integerEnv(env, 'MAPS_DETAIL_MAX_ATTEMPTS', 3, 1, 20),
    detailRetryBaseMs: integerEnv(env, 'MAPS_DETAIL_RETRY_BASE_MS', integerEnv(env, 'MAPS_RETRY_BASE_MS', 1500, 100, 60000), 0, 600000),
    detailMaxRetryDelayMs: integerEnv(env, 'MAPS_DETAIL_MAX_RETRY_DELAY_MS', 30000, 0, 600000),
    detailMaxHtmlBytes: integerEnv(env, 'MAPS_DETAIL_MAX_HTML_BYTES', 2 * 1024 * 1024, 64 * 1024, 20 * 1024 * 1024)
  };
}

module.exports = { loadConfig };
