'use strict';

const os = require('node:os');
const { readDohUrl } = require('./doh-resolver');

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
  const httpConcurrency = integerEnv(env, 'EXTRACTOR_HTTP_CONCURRENCY', 20, 1, 200);
  const dnsConcurrency = integerEnv(env, 'EXTRACTOR_DNS_CONCURRENCY', 20, 1, 200);
  const browserConcurrency = integerEnv(env, 'EXTRACTOR_BROWSER_CONCURRENCY', 2, 1, 20);
  const outboxLeaseSeconds = integerEnv(env, 'EXTRACTOR_OUTBOX_LEASE_SECONDS', 30, 5, 3600);
  const outboxConfirmTimeoutMs = integerEnv(env, 'EXTRACTOR_OUTBOX_CONFIRM_TIMEOUT_MS', 10000, 1000, 120000);
  if (outboxLeaseSeconds * 1000 <= outboxConfirmTimeoutMs) {
    throw new Error('EXTRACTOR_OUTBOX_LEASE_SECONDS must exceed EXTRACTOR_OUTBOX_CONFIRM_TIMEOUT_MS');
  }
  return {
    host: env.EXTRACTOR_HOST || '0.0.0.0',
    port: integerEnv(env, 'EXTRACTOR_PORT', 3007, 1, 65535),
    databaseUrl: env.DATABASE_URL || '',
    databasePoolSize: integerEnv(env, 'EXTRACTOR_DATABASE_POOL_SIZE', 10, 2, 100),
    rabbitmqUrl: env.RABBITMQ_URL || '',
    outboxPollMs: integerEnv(env, 'EXTRACTOR_OUTBOX_POLL_MS', 1000, 100, 60000),
    outboxBatchSize: integerEnv(env, 'EXTRACTOR_OUTBOX_BATCH_SIZE', 100, 1, 1000),
    outboxLeaseSeconds,
    outboxConfirmTimeoutMs,
    workerId: env.EXTRACTOR_WORKER_ID || `email-extractor-${os.hostname()}-${process.pid}`,
    defaultBatchSize: integerEnv(env, 'EXTRACTOR_DEFAULT_BATCH_SIZE', 100, 1, 10000),
    algorithmVersion: env.EXTRACTOR_ALGORITHM_VERSION || 'm07-v1',
    httpConcurrency,
    httpMinConcurrency: integerEnv(env, 'EXTRACTOR_HTTP_MIN_CONCURRENCY', Math.min(4, httpConcurrency), 1, 200),
    browserConcurrency,
    browserMinConcurrency: 1,
    dnsConcurrency,
    dnsMinConcurrency: integerEnv(env, 'EXTRACTOR_DNS_MIN_CONCURRENCY', Math.min(4, dnsConcurrency), 1, 200),
    adaptiveConcurrency: booleanEnv(env, 'EXTRACTOR_ADAPTIVE_CONCURRENCY', true),
    adaptiveIntervalMs: integerEnv(env, 'EXTRACTOR_ADAPTIVE_INTERVAL_MS', 5000, 250, 600000),
    maxPagesPerWebsite: integerEnv(env, 'EXTRACTOR_MAX_PAGES_PER_WEBSITE', 25, 1, 5000),
    maxDepth: integerEnv(env, 'EXTRACTOR_MAX_DEPTH', 3, 0, 20),
    maxLinksPerPage: integerEnv(env, 'EXTRACTOR_MAX_LINKS_PER_PAGE', 500, 1, 20000),
    maxUrlLength: integerEnv(env, 'EXTRACTOR_MAX_URL_LENGTH', 2000, 100, 20000),
    requestTimeoutMs: integerEnv(env, 'EXTRACTOR_REQUEST_TIMEOUT_MS', 15000, 500, 120000),
    connectTimeoutMs: integerEnv(env, 'EXTRACTOR_CONNECT_TIMEOUT_MS', 10000, 250, 120000),
    maxRedirects: integerEnv(env, 'EXTRACTOR_MAX_REDIRECTS', 5, 0, 20),
    maxResponseBytes: integerEnv(env, 'EXTRACTOR_MAX_RESPONSE_BYTES', 2 * 1024 * 1024, 1024, 50 * 1024 * 1024),
    maxHtmlCacheBytes: integerEnv(env, 'EXTRACTOR_MAX_HTML_CACHE_BYTES', 512 * 1024, 1024, 10 * 1024 * 1024),
    maxTextExcerptChars: integerEnv(env, 'EXTRACTOR_MAX_TEXT_EXCERPT_CHARS', 2000, 200, 20000),
    maxAttempts: integerEnv(env, 'EXTRACTOR_MAX_ATTEMPTS', 3, 1, 10),
    retryBaseMs: integerEnv(env, 'EXTRACTOR_RETRY_BASE_MS', 1000, 0, 60000),
    maxRetryDelayMs: integerEnv(env, 'EXTRACTOR_MAX_RETRY_DELAY_MS', 30000, 0, 600000),
    domainConcurrency: integerEnv(env, 'EXTRACTOR_DOMAIN_CONCURRENCY', 2, 1, 50),
    domainMinDelayMs: integerEnv(env, 'EXTRACTOR_DOMAIN_MIN_DELAY_MS', 150, 0, 60000),
    domainRateLimitBackoffMs: integerEnv(env, 'EXTRACTOR_DOMAIN_RATE_LIMIT_BACKOFF_MS', 5000, 0, 600000),
    cacheFreshnessHours: numberEnv(env, 'EXTRACTOR_CACHE_FRESHNESS_HOURS', 24, 0, 24 * 365),
    dnsCacheTtlSeconds: integerEnv(env, 'EXTRACTOR_DNS_CACHE_TTL_SECONDS', 3600, 0, 30 * 24 * 3600),
    dnsNegativeTtlSeconds: integerEnv(env, 'EXTRACTOR_DNS_NEGATIVE_TTL_SECONDS', 300, 0, 7 * 24 * 3600),
    dnsTempTtlSeconds: integerEnv(env, 'EXTRACTOR_DNS_TEMP_TTL_SECONDS', 60, 0, 3600),
    dnsTimeoutMs: integerEnv(env, 'EXTRACTOR_DNS_TIMEOUT_MS', 5000, 100, 60000),
    dohEnabled: booleanEnv(env, 'EXTRACTOR_DOH_ENABLED', true),
    dohUrl: readDohUrl(env, 'EXTRACTOR_DOH_URL', 'https://cloudflare-dns.com/dns-query'),
    dohSecondaryUrl: readDohUrl(env, 'EXTRACTOR_DOH_SECONDARY_URL', 'https://dns.google/dns-query'),
    conventionalDnsFallback: booleanEnv(env, 'EXTRACTOR_CONVENTIONAL_DNS_FALLBACK', false),
    dohTimeoutMs: integerEnv(env, 'EXTRACTOR_DOH_TIMEOUT_MS', 4000, 100, 30000),
    validationRetrySeconds: integerEnv(env, 'EXTRACTOR_VALIDATION_RETRY_SECONDS', 300, 0, 86400),
    browserFallback: booleanEnv(env, 'EXTRACTOR_BROWSER_FALLBACK', true),
    browserHeadless: booleanEnv(env, 'EXTRACTOR_BROWSER_HEADLESS', true),
    browserNavigationTimeoutMs: integerEnv(env, 'EXTRACTOR_BROWSER_NAVIGATION_TIMEOUT_MS', 20000, 1000, 120000),
    browserSettleMs: integerEnv(env, 'EXTRACTOR_BROWSER_SETTLE_MS', 1500, 0, 30000),
    chromiumExecutablePath: env.EXTRACTOR_CHROMIUM_EXECUTABLE_PATH || undefined,
    browserLocale: env.EXTRACTOR_BROWSER_LOCALE || 'en-US',
    httpFallbackToHttp: booleanEnv(env, 'EXTRACTOR_HTTP_FALLBACK_TO_HTTP', true),
    allowPrivateNetwork: booleanEnv(env, 'EXTRACTOR_ALLOW_PRIVATE_NETWORK', false),
    includeSocial: booleanEnv(env, 'EXTRACTOR_INCLUDE_SOCIAL', true),
    userAgent: env.EXTRACTOR_USER_AGENT ||
      'Mozilla/5.0 (compatible; MicroScraperEmailExtractor/1.0; +https://example.invalid/bot)',
    logLevel: env.LOG_LEVEL || 'info'
  };
}

module.exports = { loadConfig };
