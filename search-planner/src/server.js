'use strict';

const { Pool } = require('pg');
const pino = require('pino');
const { loadConfig } = require('./config');
const { PlannerRepository, runMigrations } = require('./repository');
const { createGeographicClient } = require('./geographic-client');
const { createPlannerService } = require('./service');
const { createApp } = require('./app');

async function main() {
  const config = loadConfig();
  if (!config.databaseUrl) throw new Error('DATABASE_URL is required');

  const pool = new Pool({
    connectionString: config.databaseUrl,
    max: config.databasePoolSize
  });
  const repository = new PlannerRepository(pool);
  try {
    await runMigrations(pool);
    const geographic = createGeographicClient(config);
    const logger = pino({ level: process.env.LOG_LEVEL || 'info' });
    const service = createPlannerService({ repository, geographic, config, logger });
    const recovered = await service.resumePendingPlans();
    const app = createApp({ repository, service, geographic });
    await app.listen({ host: config.host, port: config.port });
    app.log.info({
      host: config.host,
      port: config.port,
      recoveredPlans: recovered.recovered,
      scheduledPlans: recovered.planIds.length
    }, 'Search Planner listening');

    let shuttingDown = false;
    const shutdown = async (signal) => {
      if (shuttingDown) return;
      shuttingDown = true;
      app.log.info({ signal }, 'Search Planner shutting down');
      await app.close();
      await service.shutdown();
      await pool.end();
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
    message: 'Could not start Search Planner',
    error: error.message
  }));
  process.exitCode = 1;
});
