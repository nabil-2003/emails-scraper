'use strict';

const os = require('node:os');

function integerEnv(env, name, fallback, minimum, maximum) {
  const raw = env[name];
  if (raw === undefined || raw === '') return fallback;
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < minimum || value > maximum) {
    throw new Error(`${name} must be an integer between ${minimum} and ${maximum}`);
  }
  return value;
}

function numberEnv(env, name, fallback, minimum, maximum) {
  const raw = env[name];
  if (raw === undefined || raw === '') return fallback;
  const value = Number(raw);
  if (!Number.isFinite(value) || value < minimum || value > maximum) {
    throw new Error(`${name} must be a number between ${minimum} and ${maximum}`);
  }
  return value;
}

function loadConfig(env = process.env) {
  const mapsWorkerSlotsRaw = env.COPILOT_SCHEDULER_MAPS_WORKER_SLOTS;
  const mapsWorkerSlots = mapsWorkerSlotsRaw === undefined || mapsWorkerSlotsRaw === ''
    ? 1
    : Number(mapsWorkerSlotsRaw);
  if (!Number.isSafeInteger(mapsWorkerSlots) || mapsWorkerSlots !== 1) {
    throw new Error('COPILOT_SCHEDULER_MAPS_WORKER_SLOTS must be 1: the validated M04 worker supports one active execution slot');
  }
  const quantumSeconds = numberEnv(env, 'COPILOT_SCHEDULER_QUANTUM_SECONDS', 600, 0.001, 86400);
  const activeScrapeMinutes = numberEnv(env, 'COPILOT_ACTIVE_SCRAPE_MAX_MINUTES', 90, 0.001, 525600);
  const leaseSeconds = numberEnv(env, 'COPILOT_SCHEDULER_LEASE_SECONDS', 30, 1, 3600);
  return {
    host: env.COPILOT_SCHEDULER_HOST || env.M08_HOST || '0.0.0.0',
    port: integerEnv(env, 'COPILOT_SCHEDULER_PORT', 3008, 1, 65535),
    databaseUrl: env.DATABASE_URL || '',
    databasePoolSize: integerEnv(env, 'COPILOT_SCHEDULER_DATABASE_POOL_SIZE', 10, 2, 100),
    ownerId: env.COPILOT_SCHEDULER_OWNER_ID || `${os.hostname()}-${process.pid}`,
    logLevel: env.LOG_LEVEL || env.COPILOT_SCHEDULER_LOG_LEVEL || 'info',

    rabbitmqUrl: env.RABBITMQ_URL || '',
    rabbitmqPrefetch: integerEnv(env, 'COPILOT_SCHEDULER_RABBITMQ_PREFETCH', 5, 1, 1000),
    rabbitmqReconnectMs: integerEnv(env, 'COPILOT_SCHEDULER_RABBITMQ_RECONNECT_MS', 2000, 100, 60000),

    geographicUrl: (env.GEOGRAPHIC_DISCOVERY_URL || 'http://geographic-discovery:3001').replace(/\/+$/, ''),
    plannerUrl: (env.SEARCH_PLANNER_URL || 'http://search-planner:3003').replace(/\/+$/, ''),
    mapsWorkerUrl: (env.MAPS_WORKER_URL || 'http://maps-worker:3004').replace(/\/+$/, ''),
    coverageUrl: (env.COVERAGE_ENGINE_URL || 'http://coverage-engine:3005').replace(/\/+$/, ''),
    deduplicationUrl: (env.DEDUPLICATION_URL || 'http://deduplication:3006').replace(/\/+$/, ''),
    extractorUrl: (env.EMAIL_EXTRACTOR_URL || 'http://email-extractor:3007').replace(/\/+$/, ''),
    requestTimeoutMs: integerEnv(env, 'COPILOT_SCHEDULER_REQUEST_TIMEOUT_MS', 30000, 100, 600000),

    quantumMs: Math.round(quantumSeconds * 1000),
    activeScrapeBudgetMs: Math.round(activeScrapeMinutes * 60000),
    leaseMs: Math.round(leaseSeconds * 1000),
    leaseRenewIntervalMs: integerEnv(
      env, 'COPILOT_SCHEDULER_LEASE_RENEW_INTERVAL_MS',
      Math.max(100, Math.floor((leaseSeconds * 1000) / 3)), 100, 600000
    ),
    pollIntervalMs: integerEnv(env, 'COPILOT_SCHEDULER_POLL_INTERVAL_MS', 2000, 50, 3600000),
    reconcileIntervalMs: integerEnv(env, 'COPILOT_SCHEDULER_RECONCILE_INTERVAL_MS', 30000, 100, 3600000),
    preemptionPollMs: integerEnv(env, 'COPILOT_SCHEDULER_PREEMPTION_POLL_MS', 500, 50, 60000),
    preemptionConfirmationTimeoutMs: integerEnv(env, 'COPILOT_SCHEDULER_PREEMPTION_CONFIRMATION_TIMEOUT_MS', 5000, 100, 120000),
    preemptionDelayWarningMs: integerEnv(env, 'COPILOT_SCHEDULER_PREEMPTION_DELAY_WARNING_MS', 600000, 1000, 86400000),

    extractionBatchSize: integerEnv(env, 'COPILOT_SCHEDULER_EXTRACTION_BATCH_SIZE', 100, 1, Number.MAX_SAFE_INTEGER),
    extractionWorkerCapacity: integerEnv(env, 'COPILOT_SCHEDULER_EXTRACTION_WORKER_CAPACITY', 20, 1, 1000),
    mapsWorkerSlots,
    dedupConcurrency: integerEnv(env, 'COPILOT_SCHEDULER_DEDUP_CONCURRENCY', 1, 1, 100),
    extractionConcurrency: integerEnv(env, 'COPILOT_SCHEDULER_EXTRACTION_CONCURRENCY', 1, 1, 100),
    browserCapacity: integerEnv(env, 'COPILOT_SCHEDULER_BROWSER_CAPACITY', 2, 1, 100),
    minFreeMemoryRatio: numberEnv(env, 'COPILOT_SCHEDULER_MIN_FREE_MEMORY_RATIO', 0.03, 0, 0.9),

    retryBaseMs: integerEnv(env, 'COPILOT_SCHEDULER_RETRY_BASE_MS', 5000, 10, 3600000),
    retryMaxDelayMs: integerEnv(env, 'COPILOT_SCHEDULER_RETRY_MAX_DELAY_MS', 300000, 10, 86400000),
    maxRetries: integerEnv(env, 'COPILOT_SCHEDULER_MAX_RETRIES', 5, 1, 100),
    maxMessageBytes: integerEnv(env, 'COPILOT_SCHEDULER_MAX_MESSAGE_BYTES', 262144, 1024, 10485760),

    includeSocial: env.EXTRACTOR_INCLUDE_SOCIAL === undefined || env.EXTRACTOR_INCLUDE_SOCIAL === ''
      ? true
      : env.EXTRACTOR_INCLUDE_SOCIAL === 'true',
    externalCompletionPolicy: env.COPILOT_SCHEDULER_EXTERNAL_COMPLETION_POLICY || 'drain'
  };
}

module.exports = { loadConfig };
