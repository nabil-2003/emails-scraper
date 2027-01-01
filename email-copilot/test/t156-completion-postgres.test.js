'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { Pool } = require('pg');
const { EmailCopilotRepository, runMigrations } = require('../src/repository');
const { createService } = require('../src/service');
const { createMockEmailCopilot } = require('../src/mock-backend');
const { createRemoteClient } = require('../src/client');

test('T15.6 final event scan retains its cursor across pages and phases before completion', {
  skip: !process.env.T155_DATABASE_URL || !process.env.T155_RABBITMQ_URL
}, async () => {
  const pool = new Pool({ connectionString: process.env.T155_DATABASE_URL });
  await runMigrations(pool);
  const repository = new EmailCopilotRepository(pool);
  const parent = `t156-${randomUUID()}`;
  const child = `${parent}:child`;
  const finishedAt = new Date(Date.now() - 1000);
  const oldScan = new Date(finishedAt.getTime() - 1000).toISOString();
  const mock = createMockEmailCopilot({ apiKey: 'test-key', copilots: [] });
  const server = await mock.listen(0);
  const remote = createRemoteClient({ config: {
    baseUrl: `http://127.0.0.1:${server.address().port}`, apiKey: 'test-key', requestTimeoutMs: 2000
  }, fetchImpl: fetch });
  const scheduler = { async getCopilot() { return { status: 'completed', finishedAt }; } };
  const service = createService({ repository, remote, scheduler, config: {
    enabled: true, rabbitmqUrl: process.env.T155_RABBITMQ_URL,
    deliveryBatchSize: 20, leadPageSize: 100, leadPagesPerTick: 2,
    pollIntervalMs: 100, statusPollIntervalMs: 60000, retryBaseMs: 100,
    retryMaxDelayMs: 1000, includeSocial: true
  } });
  try {
    await pool.query(`INSERT INTO email_copilot.external_copilots
      (external_id, remote_status, search_query, running_announced_at)
      VALUES ($1,'running','test',NOW())`, [parent]);
    await pool.query(`INSERT INTO copilot_scheduler.copilots
      (copilot_id,country,keyword,status,finished_at) VALUES ($1,'NL','test','completed',$2)`,
    [child, finishedAt]);
    await pool.query(`INSERT INTO email_copilot.child_copilots
      (child_id,external_id,scope_key,country_code,keyword,source_query,scheduling_group,
       m08_copilot_id,lead_cursor)
      VALUES ($1,$2,$1,'NL','test','test',$2,$1,$3::jsonb)`,
    [child, parent, JSON.stringify({ mode:'event', scanComplete:true, scanFinishedAt:oldScan })]);
    // More than the repository's 50-row page, followed by its candidates phase.
    await pool.query(`WITH fixture AS (
      INSERT INTO deduplication.businesses
        (business_id,canonical_name,normalized_name,country_code)
      SELECT gen_random_uuid(),'Final Scan '||n,'final scan '||n,'NL'
      FROM generate_series(1,53) n RETURNING business_id,canonical_name
    ) INSERT INTO copilot_scheduler.copilot_lead_members
      (copilot_id,business_id,email_id,email,company_name,quality_score)
      SELECT $1,business_id,gen_random_uuid(),business_id||'@finalscan.nl',canonical_name,90
      FROM fixture`, [child]);
    await service.tick({ reason: 'begin-final-scan' });
    let completed = false;
    for (let tick = 0; tick < 10; tick++) {
      await service.tick({ reason: 'advance-final-scan' });
      const state = await repository.getExternalCopilot(parent);
      if (state.completedAnnouncedAt) {
        assert.equal((await repository.listCandidates(parent)).filter(c => c.status === 'acknowledged').length, 53);
        completed = true;
        break;
      }
    }
    assert.equal(completed, true, 'final scan must finish without cursor starvation');
    assert.equal(mock.state.leads.filter(x => x.id === parent).flatMap(x => x.leads).length, 53);
    assert.equal(mock.state.complete.filter(x => x.id === parent).length, 1);
  } finally {
    await service.stop();
    await new Promise(resolve => server.close(resolve));
    await pool.end();
  }
});
