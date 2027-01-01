'use strict';

const { Pool } = require('pg');
const pino = require('pino');
const { loadConfig } = require('./config');
const { EmailExtractorRepository, runMigrations } = require('./repository');
const { createExtractionService } = require('./service');
const { createApp } = require('./app');
const { LeadOutboxPublisher } = require('./lead-outbox');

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
  const repository = new EmailExtractorRepository(pool);
  const service = createExtractionService({ repository, config, logger });
  const leadOutbox = new LeadOutboxPublisher({ repository, config, logger });
  const app = createApp({ repository, service });
  await app.listen({ host: config.host, port: config.port });
  const recovered = await service.start();
  leadOutbox.start();
  app.log.info({ recoveredJobs: recovered.recoveredJobs }, 'Email extractor service ready');

  let shuttingDown = false;
  const shutdown = async () => {
    if (shuttingDown) return;
    shuttingDown = true;
    app.log.info('Shutting down email extractor');
    await leadOutbox.stop();
    await service.stop();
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
