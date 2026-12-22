'use strict';

function integerEnv(env, name, fallback, minimum, maximum) {
  const raw = env[name];
  if (raw === undefined || raw === '') return fallback;
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < minimum || value > maximum) {
    throw new Error(`${name} must be an integer between ${minimum} and ${maximum}`);
  }
  return value;
}

function loadConfig(env = process.env) {
  return {
    host: env.PLANNER_HOST || '0.0.0.0',
    port: integerEnv(env, 'PLANNER_PORT', 3003, 1, 65535),
    databaseUrl: env.DATABASE_URL || '',
    databasePoolSize: integerEnv(env, 'PLANNER_DATABASE_POOL_SIZE', 10, 2, 100),
    geographicDiscoveryUrl: (
      env.GEOGRAPHIC_DISCOVERY_URL || 'http://127.0.0.1:3001'
    ).replace(/\/+$/, ''),
    geographicDiscoveryTimeoutMs: integerEnv(
      env,
      'GEOGRAPHIC_DISCOVERY_TIMEOUT_MS',
      30000,
      1,
      120000
    ),
    geographicPageSize: integerEnv(env, 'GEOGRAPHIC_PAGE_SIZE', 1000, 1, 1000),
    planningBatchSize: integerEnv(env, 'PLANNING_BATCH_SIZE', 250, 1, 5000),
    jobLeaseSeconds: integerEnv(env, 'SEARCH_JOB_LEASE_SECONDS', 120, 1, 86400)
  };
}

module.exports = { loadConfig };
