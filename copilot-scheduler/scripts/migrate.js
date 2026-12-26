'use strict';

const { Pool } = require('pg');
const { loadConfig } = require('../src/config');
const { runMigrations } = require('../src/repository');

async function main() {
  const config = loadConfig();
  if (!config.databaseUrl) throw new Error('DATABASE_URL is required');
  const pool = new Pool({
    connectionString: config.databaseUrl,
    max: 2
  });
  try {
    await runMigrations(pool);
    console.log('Copilot scheduler migrations applied');
  } finally {
    await pool.end();
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
