'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { Pool } = require('pg');
const { CopilotSchedulerRepository, runMigrations } = require('../src/repository');

test('lead revision changes transactionally only with committed membership changes', {
  skip: !process.env.TEST_DATABASE_URL && 'TEST_DATABASE_URL is required'
}, async () => {
  const pool = new Pool({ connectionString: process.env.TEST_DATABASE_URL });
  const repo = new CopilotSchedulerRepository(pool);
  const copilotId = `revision-${randomUUID()}`;
  const businessId = randomUUID();
  const emailId = randomUUID();
  try {
    await runMigrations(pool);
    await pool.query(`INSERT INTO copilot_scheduler.copilots
      (copilot_id, country, keyword, status) VALUES ($1, 'MA', 'dentist', 'queued')`, [copilotId]);
    assert.equal(await repo.getLeadMemberRevision(copilotId), '0');
    const lead = { businessId, emailId, email: 'contact@example.test', companyName: 'Clinic', qualityScore: 90 };
    await repo.upsertLeadMembers(copilotId, [lead]);
    assert.equal(await repo.getLeadMemberRevision(copilotId), '1');
    await repo.upsertLeadMembers(copilotId, [lead]);
    assert.equal(await repo.getLeadMemberRevision(copilotId), '1', 'unchanged batch must not advance revision');
    await repo.upsertLeadMembers(copilotId, [{ ...lead, qualityScore: 91 }]);
    assert.equal(await repo.getLeadMemberRevision(copilotId), '2');
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      await client.query(`DELETE FROM copilot_scheduler.copilot_lead_members
        WHERE copilot_id = $1 AND email_id = $2`, [copilotId, emailId]);
      await client.query('ROLLBACK');
    } finally { client.release(); }
    assert.equal(await repo.getLeadMemberRevision(copilotId), '2', 'rolled-back deletion must not advance revision');
    await pool.query(`DELETE FROM copilot_scheduler.copilot_lead_members
      WHERE copilot_id = $1 AND email_id = $2`, [copilotId, emailId]);
    assert.equal(await repo.getLeadMemberRevision(copilotId), '3');
  } finally {
    await pool.query('DELETE FROM copilot_scheduler.copilots WHERE copilot_id = $1', [copilotId]);
    assert.equal(await repo.getLeadMemberRevision(copilotId), '0', 'cascade must remove revision state');
    await pool.end();
  }
});
