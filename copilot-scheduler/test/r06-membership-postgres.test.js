'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { Pool } = require('pg');
const { CopilotSchedulerRepository, runMigrations } = require('../src/repository');

test('unchanged business and lead membership observations do not rewrite PostgreSQL rows', {
  skip: !process.env.TEST_DATABASE_URL && 'TEST_DATABASE_URL is required'
}, async () => {
  const pool = new Pool({ connectionString: process.env.TEST_DATABASE_URL });
  const repo = new CopilotSchedulerRepository(pool);
  const copilotId = `r06-${randomUUID()}`;
  const businessId = randomUUID();
  const emailId = randomUUID();
  const first = new Date('2027-01-01T00:00:00Z');
  const later = new Date('2027-01-01T01:00:00Z');
  try {
    await runMigrations(pool);
    await repo.createCopilot({ copilotId, country: 'MA', keyword: 'dentist', now: first });
    const business = { businessId, canonicalName: 'Clinic', countryCode: 'MA', city: 'Rabat' };
    const lead = { businessId, emailId, email: 'contact@example.org', companyName: 'Clinic',
      validationStatus: 'domain_valid', associationStatus: 'confirmed', qualityScore: 0.9 };
    assert.equal(await repo.upsertBusinessMembers(copilotId, [business], { now: first }), 1);
    assert.equal(await repo.upsertLeadMembers(copilotId, [lead], { now: first }), 1);
    const before = await pool.query(`SELECT
      (SELECT xmin::text FROM copilot_scheduler.copilot_business_members
       WHERE copilot_id=$1 AND business_id=$2) AS business_xmin,
      (SELECT xmin::text FROM copilot_scheduler.copilot_lead_members
       WHERE copilot_id=$1 AND business_id=$2 AND email_id=$3) AS lead_xmin`,
    [copilotId, businessId, emailId]);
    assert.equal(await repo.upsertBusinessMembers(copilotId, [business], { now: later }), 1);
    assert.equal(await repo.upsertLeadMembers(copilotId, [lead], { now: later }), 1);
    const same = await pool.query(`SELECT
      (SELECT xmin::text FROM copilot_scheduler.copilot_business_members
       WHERE copilot_id=$1 AND business_id=$2) AS business_xmin,
      (SELECT xmin::text FROM copilot_scheduler.copilot_lead_members
       WHERE copilot_id=$1 AND business_id=$2 AND email_id=$3) AS lead_xmin`,
    [copilotId, businessId, emailId]);
    assert.deepEqual(same.rows[0], before.rows[0]);
    await repo.upsertBusinessMembers(copilotId, [{ ...business, city: 'Casablanca' }], { now: later });
    await repo.upsertLeadMembers(copilotId, [{ ...lead, qualityScore: 0.95 }], { now: later });
    const changed = await pool.query(`SELECT
      (SELECT city FROM copilot_scheduler.copilot_business_members
       WHERE copilot_id=$1 AND business_id=$2) AS city,
      (SELECT quality_score FROM copilot_scheduler.copilot_lead_members
       WHERE copilot_id=$1 AND business_id=$2 AND email_id=$3) AS quality_score`,
    [copilotId, businessId, emailId]);
    assert.equal(changed.rows[0].city, 'Casablanca');
    assert.equal(changed.rows[0].quality_score, 0.95);
    assert.equal(await repo.upsertBusinessMembers(copilotId, [
      { ...business, canonicalName: 'Updated Clinic' },
      { businessId, city: 'Fes' }
    ], { now: later }), 2);
    assert.equal(await repo.upsertLeadMembers(copilotId, [
      { ...lead, companyName: 'Updated Clinic', qualityScore: 0.7 },
      { businessId, emailId, email: 'contact@example.org', qualityScore: 0.8 }
    ], { now: later }), 2);
    const folded = await pool.query(`SELECT b.canonical_name, b.city,
      l.company_name, l.quality_score FROM copilot_scheduler.copilot_business_members b
      JOIN copilot_scheduler.copilot_lead_members l
        ON l.copilot_id=b.copilot_id AND l.business_id=b.business_id
      WHERE b.copilot_id=$1 AND b.business_id=$2`, [copilotId, businessId]);
    assert.deepEqual(folded.rows[0], {
      canonical_name: 'Updated Clinic', city: 'Fes',
      company_name: 'Updated Clinic', quality_score: 0.8
    });
  } finally {
    await repo.deleteCopilot(copilotId);
    await pool.end();
  }
});
