'use strict';

const { Pool } = require('pg');
const pino = require('pino');
const { loadConfig } = require('./config');
const { EmailCopilotRepository, runMigrations } = require('./repository');
const { createRemoteClient, createSchedulerClient, createExtractorClient } = require('./client');
const { createService } = require('./service');
const { createApp } = require('./app');

async function main() {
  const config = loadConfig();
  if (!config.databaseUrl) throw new Error('DATABASE_URL is required');
  const logger = pino({ level: config.logLevel });
  const pool = new Pool({ connectionString: config.databaseUrl, max: config.databasePoolSize });
  pool.on('connect', client => client.on('error', error =>
    logger.warn({ err: error }, 'PostgreSQL client disconnected')));
  pool.on('error', error =>
    logger.warn({ err: error }, 'Idle PostgreSQL connection disconnected'));
  await runMigrations(pool);
  const repository = new EmailCopilotRepository(pool);
  const fetchImpl = globalThis.fetch;
  const service = createService({
    repository,
    remote: createRemoteClient({ config, fetchImpl }),
    scheduler: createSchedulerClient({ config, fetchImpl }),
    extractor: createExtractorClient({ config, fetchImpl }),
    config,
    logger
  });
  const app = createApp({ service, repository, config, logger: { level: config.logLevel } });
  await app.listen({ host: config.host, port: config.port });
  const started = service.start();
  app.log.info({ port: config.port, enabled: started.enabled }, 'EmailCopilot integration ready');

  let shuttingDown = false;
  const shutdown = async (signal) => {
    if (shuttingDown) return;
    shuttingDown = true;
    app.log.info({ signal }, 'Shutting down EmailCopilot integration');
    await service.stop();
    await app.close();
    await pool.end();
  };
  process.once('SIGTERM', () => void shutdown('SIGTERM'));
  process.once('SIGINT', () => void shutdown('SIGINT'));
}

if (require.main === module) {
  main().catch((error) => {
    console.error(error);
    process.exitCode = 1;
  });
}

module.exports = { main };
