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

function booleanEnv(env, name, fallback) {
  const raw = env[name];
  if (raw === undefined || raw === '') return fallback;
  if (raw === 'true') return true;
  if (raw === 'false') return false;
  throw new Error(`${name} must be either true or false`);
}

function loadConfig(env = process.env) {
  const enabled = booleanEnv(env, 'EMAIL_COPILOT_ENABLED', false);
  const apiKey = env.SCRAPER_API_KEY || '';
  if (enabled && !apiKey.trim()) {
    throw new Error('SCRAPER_API_KEY is required when EMAIL_COPILOT_ENABLED=true');
  }
  const batchSize = integerEnv(env, 'EMAIL_COPILOT_DELIVERY_BATCH_SIZE', 100, 1, 100);
  return {
    enabled,
    host: env.EMAIL_COPILOT_HOST || '0.0.0.0',
    port: integerEnv(env, 'EMAIL_COPILOT_PORT', 3009, 1, 65535),
    databaseUrl: env.DATABASE_URL || '',
    databasePoolSize: integerEnv(env, 'EMAIL_COPILOT_DATABASE_POOL_SIZE', 10, 2, 100),
    logLevel: env.LOG_LEVEL || env.EMAIL_COPILOT_LOG_LEVEL || 'info',
    baseUrl: (env.EMAIL_COPILOT_BASE_URL || 'https://api.emailcopilot.io/internal/scraper').replace(/\/+$/, ''),
    apiKey,
    pollIntervalMs: integerEnv(env, 'EMAIL_COPILOT_POLL_INTERVAL_MS', 15000, 1000, 3600000),
    statusPollIntervalMs: integerEnv(env, 'EMAIL_COPILOT_STATUS_POLL_INTERVAL_MS', 30000, 1000, 3600000),
    requestTimeoutMs: integerEnv(env, 'EMAIL_COPILOT_REQUEST_TIMEOUT_MS', 30000, 100, 600000),
    deliveryBatchSize: batchSize,
    leadPageSize: integerEnv(env, 'EMAIL_COPILOT_LEAD_PAGE_SIZE', 200, 1, 1000),
    leadPagesPerTick: integerEnv(env, 'EMAIL_COPILOT_LEAD_PAGES_PER_TICK', 20, 1, 1000),
    retryBaseMs: integerEnv(env, 'EMAIL_COPILOT_RETRY_BASE_MS', 5000, 100, 3600000),
    retryMaxDelayMs: integerEnv(env, 'EMAIL_COPILOT_RETRY_MAX_DELAY_MS', 300000, 1000, 86400000),
    cleanupIntervalMs: integerEnv(env, 'EMAIL_COPILOT_CLEANUP_INTERVAL_MS', 300000, 1000, 86400000),
    cleanupBatchSize: integerEnv(env, 'EMAIL_COPILOT_CLEANUP_BATCH_SIZE', 500, 1, 10000),
    cleanupBatchesPerRun: integerEnv(env, 'EMAIL_COPILOT_CLEANUP_BATCHES_PER_RUN', 10, 1, 1000),
    cleanupDryRun: booleanEnv(env, 'EMAIL_COPILOT_CLEANUP_DRY_RUN', false),
    schedulerUrl: (env.COPILOT_SCHEDULER_URL || 'http://copilot-scheduler:3008').replace(/\/+$/, ''),
    extractorUrl: (env.EMAIL_EXTRACTOR_URL || 'http://email-extractor:3007').replace(/\/+$/, ''),
    includeSocial: env.EXTRACTOR_INCLUDE_SOCIAL === undefined || env.EXTRACTOR_INCLUDE_SOCIAL === ''
      ? true
      : env.EXTRACTOR_INCLUDE_SOCIAL === 'true'
  };
}

function publicConfig(config) {
  return {
    enabled: config.enabled,
    host: config.host,
    port: config.port,
    baseUrl: config.baseUrl,
    pollIntervalMs: config.pollIntervalMs,
    statusPollIntervalMs: config.statusPollIntervalMs,
    deliveryBatchSize: config.deliveryBatchSize,
    apiKeyConfigured: Boolean(config.apiKey),
    schedulerUrl: config.schedulerUrl,
    extractorUrl: config.extractorUrl
  };
}

module.exports = { loadConfig, publicConfig };
