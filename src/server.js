'use strict';

const { Pool } = require('pg');
const pino = require('pino');
const { loadConfig } = require('./config');
const { createGeoNamesClient } = require('./geonames');
const { Repository, runMigrations } = require('./repository');
const { createDiscoveryService } = require('./service');
const { createApp } = require('./app');

async function main() {
  const config = loadConfig();
  if (!config.databaseUrl) throw new Error('DATABASE_URL is required');
  if (!config.geonamesUsername) throw new Error('GEONAMES_USERNAME is required');

  const pool = new Pool({
    connectionString: config.databaseUrl,
    max: config.databasePoolSize
  });
  const repository = new Repository(pool);

  try {
    await runMigrations(pool);
    await repository.markInterruptedJobs();
    const geonames = createGeoNamesClient(config, null, setTimeout, { repository });
    const service = createDiscoveryService({
      repository,
      geonames,
      config,
      logger: pino({ level: process.env.LOG_LEVEL || 'info' })
    });
    const resumedJobs = await service.resumePendingJobs();
    const app = createApp({ repository, service, config });
    await app.listen({ host: config.host, port: config.port });
    const recoveryTimer = setInterval(() => {
      service.resumePendingJobs().catch((error) => {
        app.log.error({ err: error }, 'Could not resume due geographic discovery jobs');
      });
    }, 30_000);
    recoveryTimer.unref();
    app.log.info(
      { host: config.host, port: config.port, resumedJobs },
      'Geographic discovery service listening'
    );

    const shutdown = async (signal) => {
      app.log.info({ signal }, 'Shutting down');
      clearInterval(recoveryTimer);
      await app.close();
      await service.shutdown();
      if (geonames.close) await geonames.close();
      await pool.end();
      process.exit(0);
    };
    process.once('SIGINT', () => void shutdown('SIGINT'));
    process.once('SIGTERM', () => void shutdown('SIGTERM'));
  } catch (error) {
    await pool.end();
    throw error;
  }
}

main().catch((error) => {
  console.error(JSON.stringify({
    level: 'fatal',
    message: 'Could not start geographic discovery service',
    error: error.message
  }));
  process.exitCode = 1;
});
