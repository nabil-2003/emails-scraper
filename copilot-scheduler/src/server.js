'use strict';

const { Pool } = require('pg');
const pino = require('pino');
const { loadConfig } = require('./config');
const { CopilotSchedulerRepository, runMigrations } = require('./repository');
const { createService } = require('./service');
const { createApp } = require('./app');

async function main() {
  const config = loadConfig();
  if (!config.databaseUrl) throw new Error('DATABASE_URL is required');
  const logger = pino({ level: config.logLevel || 'info' });
  const pool = new Pool({
    connectionString: config.databaseUrl,
    max: config.databasePoolSize
  });
  pool.on('connect', client => client.on('error', error =>
    logger.warn({ err: error }, 'PostgreSQL client disconnected')));
  pool.on('error', error =>
    logger.warn({ err: error }, 'Idle PostgreSQL connection disconnected'));
  await runMigrations(pool);
  const repository = new CopilotSchedulerRepository(pool);
  const service = createService({ repository, config, logger });
  const app = createApp({ service, logger: { level: config.logLevel || 'info' } });
  await app.listen({ host: config.host, port: config.port });
  await service.start();
  app.log.info({
    ownerId: service.ownerId,
    port: config.port,
    rabbitmqConfigured: service.messaging.isEnabled()
  }, 'Copilot scheduler service ready');

  let shuttingDown = false;
  const shutdown = async (signal) => {
    if (shuttingDown) return;
    shuttingDown = true;
    app.log.info({ signal }, 'Shutting down copilot scheduler');
    try {
      await service.stop();
    } catch (error) {
      app.log.warn({ err: error }, 'Error while stopping scheduler service');
    }
    try {
      await app.close();
    } catch (error) {
      app.log.warn({ err: error }, 'Error while closing HTTP server');
    }
    try {
      await pool.end();
    } catch (error) {
      app.log.warn({ err: error }, 'Error while closing PostgreSQL pool');
    }
  };
  process.once('SIGTERM', () => void shutdown('SIGTERM'));
  process.once('SIGINT', () => void shutdown('SIGINT'));
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
