'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { Pool } = require('pg');
const { MapsWorkerRepository } = require('../src/repository');

test('PostgreSQL authorizes only the current unexpired scheduled plan',
  { skip: !process.env.OWNERSHIP_TEST_DATABASE_URL }, async () => {
    const pool = new Pool({ connectionString: process.env.OWNERSHIP_TEST_DATABASE_URL });
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      const copilot = `ownership-${randomUUID()}`;
      const oldPlan = randomUUID();
      const newPlan = randomUUID();
      await client.query(`INSERT INTO copilot_scheduler.copilots
        (copilot_id, country, keyword) VALUES ($1, 'MA', 'dentists')`, [copilot]);
      await client.query(`INSERT INTO copilot_scheduler.copilot_pipeline_stages
        (copilot_id, stage, external_id) VALUES ($1, 'search_plan', $2)`, [copilot, oldPlan]);
      const lease = randomUUID();
      await client.query(`INSERT INTO copilot_scheduler.scheduling_leases
        (lease_id, slot_key, copilot_id, owner_id, state, lease_expires_at,
         quantum_started_at, quantum_expires_at)
        VALUES ($1, 'maps-worker-1', $2, 'test-owner', 'active', NOW() + INTERVAL '1 minute', NOW(), NOW() + INTERVAL '10 minutes')`,
      [lease, copilot]);
      const repository = new MapsWorkerRepository(client);
      assert.equal(await repository.planHasSchedulerLease(oldPlan), true);
      assert.equal(await repository.planHasSchedulerLease(newPlan), false);
      await client.query(`UPDATE copilot_scheduler.scheduling_leases
        SET lease_expires_at = NOW() - INTERVAL '1 second' WHERE lease_id = $1`, [lease]);
      assert.equal(await repository.planHasSchedulerLease(oldPlan), false);
      await client.query(`UPDATE copilot_scheduler.copilot_pipeline_stages
        SET external_id = $2 WHERE copilot_id = $1 AND stage = 'search_plan'`, [copilot, newPlan]);
      await client.query(`UPDATE copilot_scheduler.scheduling_leases
        SET lease_expires_at = NOW() + INTERVAL '1 minute' WHERE lease_id = $1`, [lease]);
      assert.equal(await repository.planHasSchedulerLease(oldPlan), false);
      assert.equal(await repository.planHasSchedulerLease(newPlan), true);
      await client.query('ROLLBACK');
    } finally {
      await client.query('ROLLBACK').catch(() => {});
      client.release();
      await pool.end();
    }
  });
