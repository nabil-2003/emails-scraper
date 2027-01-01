'use strict';

const { Pool } = require('pg');
const pino = require('pino');
const { loadConfig } = require('./config');
const { DeduplicationRepository, runMigrations } = require('./repository');
const { createDeduplicationService } = require('./service');
const { createApp } = require('./app');

async function main() {
  const config = loadConfig();
  if (!config.databaseUrl) throw new Error('DATABASE_URL is required');
  const pool = new Pool({
    connectionString: config.databaseUrl,
    max: config.databasePoolSize
  });
  await runMigrations(pool);
  const logger = pino({ level: process.env.LOG_LEVEL || 'info' });
  const repository = new DeduplicationRepository(pool);
  const service = createDeduplicationService({ repository, config, logger });
  const app = createApp({ repository, service });
  await app.listen({ host: config.host, port: config.port });
  const recovered = await service.recover();
  app.log.info({ recoveredJobs: recovered.recovered }, 'Deduplication service ready');

  const shutdown = async () => {
    await service.waitForIdle();
    await app.close();
    await pool.end();
  };
  process.once('SIGTERM', () => void shutdown());
  process.once('SIGINT', () => void shutdown());
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
