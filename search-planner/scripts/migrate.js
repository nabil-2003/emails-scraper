'use strict';

const { Pool } = require('pg');
const { runMigrations } = require('../src/repository');

async function main() {
  if (!process.env.DATABASE_URL) throw new Error('DATABASE_URL is required');
  const pool = new Pool({ connectionString: process.env.DATABASE_URL });
  try {
    await runMigrations(pool);
    console.info(JSON.stringify({
      status: 'passed',
      message: 'Search Planner migrations applied'
    }));
  } finally {
    await pool.end();
  }
}

main().catch((error) => {
  console.error(JSON.stringify({
    status: 'failed',
    message: error.message
  }));
  process.exitCode = 1;
});
