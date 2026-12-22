'use strict';

const { Pool } = require('pg');
const { runMigrations } = require('../src/repository');

async function main() {
  if (!process.env.DATABASE_URL) throw new Error('DATABASE_URL is required');
  const pool = new Pool({ connectionString: process.env.DATABASE_URL });
  try {
    await runMigrations(pool);
    console.info(JSON.stringify({ level: 'info', message: 'Maps Worker migrations applied' }));
  } finally {
    await pool.end();
  }
}

main().catch((error) => {
  console.error(JSON.stringify({
    level: 'error',
    message: 'Maps Worker migration failed',
    error: error.message
  }));
  process.exitCode = 1;
});
