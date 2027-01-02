'use strict';

const { readDohUrl } = require('../email-extractor/src/doh-resolver');

function integerFromEnv(value, fallback, name, minimum, maximum) {
  if (value === undefined || value === '') return fallback;
  const parsed = Number(value);
  if (!Number.isInteger(parsed) || parsed < minimum || parsed > maximum) {
    throw new Error(`${name} must be an integer between ${minimum} and ${maximum}`);
  }
  return parsed;
}

function booleanFromEnv(value, fallback, name) {
  if (value === undefined || value === '') return fallback;
  if (value === 'true') return true;
  if (value === 'false') return false;
  throw new Error(`${name} must be either true or false`);
}

function loadConfig(env = process.env) {
  return {
    host: env.HOST || '0.0.0.0',
    port: integerFromEnv(env.PORT, 3001, 'PORT', 1, 65535),
    databaseUrl: env.DATABASE_URL || '',
    databasePoolSize: integerFromEnv(
      env.DATABASE_POOL_SIZE,
      10,
      'DATABASE_POOL_SIZE',
      2,
      100
    ),
    geonamesUsername: env.GEONAMES_USERNAME || '',
    geonamesBaseUrl: (env.GEONAMES_BASE_URL || 'https://secure.geonames.org').replace(/\/+$/, ''),
    geonamesTimeoutMs: integerFromEnv(
      env.GEONAMES_TIMEOUT_MS,
      20000,
      'GEONAMES_TIMEOUT_MS',
      1,
      120000
    ),
    geonamesPageSize: integerFromEnv(
      env.GEONAMES_PAGE_SIZE,
      1000,
      'GEONAMES_PAGE_SIZE',
      1,
      1000
    ),
    geonamesMaxStartRow: integerFromEnv(
      env.GEONAMES_MAX_START_ROW,
      5000,
      'GEONAMES_MAX_START_ROW',
      0,
      1000000
    ),
    geonamesRateIntervalMs: integerFromEnv(
      env.GEONAMES_RATE_INTERVAL_MS,
      250,
      'GEONAMES_RATE_INTERVAL_MS',
      0,
      60000
    ),
    geonamesRetryAttempts: integerFromEnv(
      env.GEONAMES_RETRY_ATTEMPTS,
      3,
      'GEONAMES_RETRY_ATTEMPTS',
      0,
      10
    ),
    geonamesRetryBaseMs: integerFromEnv(
      env.GEONAMES_RETRY_BASE_MS,
      400,
      'GEONAMES_RETRY_BASE_MS',
      1,
      60000
    ),
    geonamesHourlyCreditLimit: integerFromEnv(
      env.GEONAMES_HOURLY_CREDIT_LIMIT,
      1000,
      'GEONAMES_HOURLY_CREDIT_LIMIT',
      1,
      1000000
    ),
    geonamesDailyCreditLimit: integerFromEnv(
      env.GEONAMES_DAILY_CREDIT_LIMIT,
      10000,
      'GEONAMES_DAILY_CREDIT_LIMIT',
      1,
      10000000
    ),
    geonamesQuotaCleanupBatchSize: integerFromEnv(
      env.GEONAMES_QUOTA_CLEANUP_BATCH_SIZE,
      1000,
      'GEONAMES_QUOTA_CLEANUP_BATCH_SIZE',
      1,
      10000
    ),
    dohEnabled: booleanFromEnv(env.GEONAMES_DOH_ENABLED, true, 'GEONAMES_DOH_ENABLED'),
    dohUrl: readDohUrl(env, 'GEONAMES_DOH_URL', 'https://cloudflare-dns.com/dns-query'),
    dohSecondaryUrl: readDohUrl(env, 'GEONAMES_DOH_SECONDARY_URL', 'https://dns.google/dns-query'),
    conventionalDnsFallback: booleanFromEnv(
      env.GEONAMES_CONVENTIONAL_DNS_FALLBACK,
      false,
      'GEONAMES_CONVENTIONAL_DNS_FALLBACK'
    ),
    dohTimeoutMs: integerFromEnv(env.GEONAMES_DOH_TIMEOUT_MS, 4000, 'GEONAMES_DOH_TIMEOUT_MS', 100, 30000),
    dnsTimeoutMs: integerFromEnv(env.GEONAMES_DNS_TIMEOUT_MS, 5000, 'GEONAMES_DNS_TIMEOUT_MS', 100, 60000),
    dnsCacheTtlSeconds: integerFromEnv(
      env.GEONAMES_DNS_CACHE_TTL_SECONDS,
      3600,
      'GEONAMES_DNS_CACHE_TTL_SECONDS',
      0,
      30 * 24 * 3600
    ),
    dnsNegativeTtlSeconds: integerFromEnv(
      env.GEONAMES_DNS_NEGATIVE_TTL_SECONDS,
      300,
      'GEONAMES_DNS_NEGATIVE_TTL_SECONDS',
      0,
      7 * 24 * 3600
    )
  };
}

module.exports = { loadConfig };
