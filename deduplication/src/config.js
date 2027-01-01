'use strict';

const { loadThresholds } = require('./matching');

function loadConfig(env = process.env) {
  const number = (name, fallback) => {
    const n = Number(env[name] ?? fallback);
    if (!Number.isFinite(n) || n <= 0) throw new Error(`${name} must be positive`);
    return n;
  };
  return {
    host: env.DEDUP_HOST || '0.0.0.0',
    port: number('DEDUP_PORT', 3006),
    databaseUrl: env.DATABASE_URL,
    rabbitmqUrl: env.RABBITMQ_URL || '',
    databasePoolSize: number('DEDUP_DATABASE_POOL_SIZE', 10),
    defaultBatchSize: number('DEDUP_DEFAULT_BATCH_SIZE', 500),
    thresholds: loadThresholds(env)
  };
}

module.exports = { loadConfig };
