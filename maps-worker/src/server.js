'use strict';

const { Pool } = require('pg');
const pino = require('pino');
const { chromium } = require('playwright');
const { loadConfig } = require('./config');
const { MapsWorkerRepository, runMigrations } = require('./repository');
const { createPlannerClient } = require('./planner-client');
const { BrowserManager } = require('./browser');
const { createWorkerService } = require('./service');
const { createDetailWorker } = require('./detail-worker');
const { createApp } = require('./app');

async function main() {
  const config = loadConfig();
  if (!config.databaseUrl) throw new Error('DATABASE_URL is required');

  const pool = new Pool({
    connectionString: config.databaseUrl,
    max: config.databasePoolSize
  });
  const repository = new MapsWorkerRepository(pool);
  let service;
  let app;
  try {
    await runMigrations(pool);
    const logger = pino({ level: process.env.LOG_LEVEL || 'info' });
    const planner = createPlannerClient(config);
    const browserManager = new BrowserManager(config, chromium);
    const detailWorker = createDetailWorker({ repository, browserManager, config, logger });
    service = createWorkerService({
      repository,
      planner,
      browserManager,
      config,
      logger,
      detailWorker
    });
    await service.initialize();
    app = createApp({ repository, planner, service });
    await app.listen({ host: config.host, port: config.port });
    app.log.info(
      { host: config.host, port: config.port },
      'Google Maps Worker listening'
    );

    let shuttingDown = false;
    const shutdown = async (signal) => {
      if (shuttingDown) return;
      shuttingDown = true;
      app.log.info({ signal }, 'Google Maps Worker shutting down');
      await app.close();
      await service.shutdown();
      await pool.end();
      process.exit(0);
    };
    process.once('SIGINT', () => void shutdown('SIGINT'));
    process.once('SIGTERM', () => void shutdown('SIGTERM'));
  } catch (error) {
    await app?.close().catch(() => {});
    await service?.shutdown().catch(() => {});
    await pool.end();
    throw error;
  }
}

main().catch((error) => {
  console.error(JSON.stringify({
    level: 'fatal',
    message: 'Could not start Google Maps Worker',
    error: error.message
  }));
  process.exitCode = 1;
});
