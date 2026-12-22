'use strict';

function integerFromEnv(value, fallback, name, minimum, maximum) {
  if (value === undefined || value === '') return fallback;
  const parsed = Number(value);
  if (!Number.isInteger(parsed) || parsed < minimum || parsed > maximum) {
    throw new Error(`${name} must be an integer between ${minimum} and ${maximum}`);
  }
  return parsed;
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
    )
  };
}

module.exports = { loadConfig };
