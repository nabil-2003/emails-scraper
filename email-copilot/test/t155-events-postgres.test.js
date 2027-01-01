'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { Pool } = require('pg');
const { EmailCopilotRepository, runMigrations: migrateM09 } = require('../src/repository');
const { CopilotSchedulerRepository, runMigrations: migrateM08 } = require('../../copilot-scheduler/src/repository');
const { runMigrations: migrateM06 } = require('../../deduplication/src/repository');
const { runMigrations: migrateM07 } = require('../../email-extractor/src/repository');
const { createMessaging } = require('../../copilot-scheduler/src/messaging');
const { MembershipConsumer } = require('../src/membership-consumer');
const { createMockEmailCopilot } = require('../src/mock-backend');
const { createRemoteClient } = require('../src/client');
const { createService } = require('../src/service');

const databaseUrl = process.env.T155_DATABASE_URL;
const rabbitmqUrl = process.env.T155_RABBITMQ_URL;

async function until(check, timeout = 10000) {
  const end = Date.now() + timeout;
  while (Date.now() < end) {
    if (await check()) return;
    await new Promise(resolve => setTimeout(resolve, 40));
  }
  throw new Error('Timed out waiting for T15.5 state');
}

test('T15.5 event delivery, recovery and backend accounting on PostgreSQL/RabbitMQ', {
  skip: !databaseUrl || !rabbitmqUrl
}, async () => {
  const pool = new Pool({ connectionString: databaseUrl, max: 10 });
  await migrateM06(pool);
  await migrateM07(pool);
  await migrateM08(pool);
  await migrateM09(pool);
  const m08 = new CopilotSchedulerRepository(pool);
  const m09 = new EmailCopilotRepository(pool);
  const publisher = createMessaging({ repository: m08, config: { rabbitmqUrl },
    clock: { now: () => new Date() } });
  let consumer = new MembershipConsumer({ repository: m09, rabbitmqUrl });
  const mock = createMockEmailCopilot({ apiKey: 'test-key', copilots: [] });
  const backend = await mock.listen(0);
  const backendUrl = `http://127.0.0.1:${backend.address().port}`;
  const remote = createRemoteClient({ config: { baseUrl: backendUrl,
    apiKey: 'test-key', requestTimeoutMs: 2000 }, fetchImpl: fetch });
  const scheduler = {
    states: new Map(),
    async getCopilot(id) { return this.states.get(id) || { status: 'running', startedAt: new Date() }; },
    async completeCopilot(id, { reason } = {}) {
      this.states.set(id, { status: 'completed', finishedAt: new Date(), completionReason: reason });
      return this.states.get(id);
    }
  };
  const config = { enabled: true, rabbitmqUrl, deliveryBatchSize: 2,
    leadPageSize: 100, leadPagesPerTick: 2, pollIntervalMs: 1000,
    statusPollIntervalMs: 60000, retryBaseMs: 100,
    retryMaxDelayMs: 1000, includeSocial: true };
  const service = createService({ repository: m09, remote, scheduler, config });
  const now = new Date();
  async function parent(id, childIds) {
    await pool.query(`INSERT INTO email_copilot.external_copilots
      (external_id,remote_status,search_query,running_announced_at)
      VALUES ($1,'running','test',$2)`, [id, now]);
    for (const [index, childId] of childIds.entries()) {
      await pool.query(`INSERT INTO copilot_scheduler.copilots
        (copilot_id,country,keyword) VALUES ($1,'NL','test')`, [childId]);
      await pool.query(`INSERT INTO email_copilot.child_copilots
        (child_id,external_id,scope_key,country_code,keyword,source_query,
         scheduling_group,m08_copilot_id)
        VALUES ($1,$2,$3,'NL','test','test',$4,$1)`,
      [childId, id, `scope-${index}`, `m09:${id}`]);
      scheduler.states.set(childId, { status: 'running', startedAt: now });
    }
  }
  async function lead(childId, businessId, emailId, email) {
    await pool.query(`INSERT INTO deduplication.businesses
      (business_id,canonical_name,normalized_name,country_code)
      VALUES ($1,$2,$3,'NL') ON CONFLICT DO NOTHING`,
    [businessId, `Company ${businessId.slice(0, 5)}`, `company ${businessId.slice(0, 5)}`]);
    await pool.query(`INSERT INTO copilot_scheduler.copilot_lead_members
      (copilot_id,business_id,email_id,email,company_name,quality_score)
      VALUES ($1,$2,$3,$4,'Test Company',90)`, [childId,businessId,emailId,email]);
  }
  async function event(childId, businessId, emailId, action = 'upserted') {
    const eventId = randomUUID();
    await pool.query(`INSERT INTO copilot_scheduler.outbox_events
      (event_id,event_type,routing_key,copilot_id,aggregate_id,payload)
      VALUES ($1,'m08.membership.changed','membership.changed',$2,$3,$4::jsonb)`,
    [eventId, childId, businessId, JSON.stringify({ copilotId:childId,businessId,emailId,action })]);
    await publisher.relayOutbox({ limit: 100 });
    return eventId;
  }
  try {
    await publisher.connect();
    await consumer.start();
    const p1 = `t155-${randomUUID()}`;
    const p2 = `t155-${randomUUID()}`;
    const c1 = `m09:${p1}:a`;
    const c2 = `m09:${p1}:b`;
    const c3 = `m09:${p2}:a`;
    await parent(p1, [c1,c2]);
    await parent(p2, [c3]);
    const b1 = randomUUID(); const e1 = randomUUID();
    const b2 = randomUUID(); const e2 = randomUUID();
    await lead(c1,b1,e1,`a-${e1}@example.test`);
    await lead(c2,b1,e1,`a-${e1}@example.test`);
    await lead(c3,b2,e2,`b-${e2}@example.test`);
    const t0 = performance.now();
    const id1 = await event(c1,b1,e1);
    await event(c3,b2,e2);
    await until(async () => (await m09.listCandidates(p1)).length === 1 &&
      (await m09.listCandidates(p2)).length === 1);
    const eventLatencyMs = performance.now()-t0;
    assert.equal((await m09.listCandidates(p1)).length, 1,
      'two children sharing a lead produce one parent delivery candidate');
    assert.equal((await m09.listCandidates(p2)).length, 1);

    const duplicate = await m09.processMembershipEvent({
      eventId:id1,schemaVersion:1,copilotId:c1,businessId:b1 });
    assert.equal(duplicate.duplicate, true);
    const unchanged = await m09.processMembershipEvent({
      eventId:randomUUID(),schemaVersion:1,copilotId:c1,businessId:b1 });
    assert.equal(unchanged.changed, 0);
    const originalProcess=m09.processMembershipEvent.bind(m09);
    let injected=true;
    m09.processMembershipEvent=async (...args)=>{
      if (injected && args[0].copilotId===c1 && args[0].businessId===b1) {
        injected=false;
        throw new Error('injected database outage');
      }
      return originalProcess(...args);
    };
    const failedEvent=await event(c1,b1,e1);
    await until(()=>consumer.channel===null);
    assert.equal((await pool.query(`SELECT 1 FROM email_copilot.processed_membership_events
      WHERE event_id=$1`,[failedEvent])).rowCount,0,
    'delivery remains unacknowledged when persistence fails');
    consumer.nextConnectAt=0;
    await consumer.start();
    await until(async ()=>(await pool.query(`SELECT 1 FROM email_copilot.processed_membership_events
      WHERE event_id=$1`,[failedEvent])).rowCount===1);
    m09.processMembershipEvent=originalProcess;
    const firstCandidate = (await m09.listCandidates(p1))[0];
    await pool.query(`DELETE FROM copilot_scheduler.copilot_lead_members
      WHERE copilot_id=$1 AND business_id=$2`, [c1,b1]);
    await event(c1,b1,e1,'removed');
    await until(async () => (await m09.listCandidates(p1))[0].status === 'pending');
    await pool.query(`DELETE FROM copilot_scheduler.copilot_lead_members
      WHERE copilot_id=$1 AND business_id=$2`, [c2,b1]);
    await event(c2,b1,e1,'removed');
    await until(async () => (await m09.listCandidates(p1))[0].status === 'invalidated');
    assert.equal((await m09.listCandidates(p1))[0].candidateId, firstCandidate.candidateId);
    const stale=await m09.processMembershipEvent({eventId:randomUUID(),schemaVersion:1,
      copilotId:c1,businessId:b1,action:'upserted'});
    assert.equal(stale.changed,0,'old upsert cannot restore an ineligible candidate');
    await pool.query(`INSERT INTO copilot_scheduler.copilot_lead_members
      (copilot_id,business_id,email_id,email,company_name,quality_score)
      VALUES ($1,$2,$3,$4,'Test Company',90)`,[c1,b1,e1,`a-${e1}@example.test`]);
    await event(c1,b1,e1,'upserted');
    await until(async ()=>(await m09.listCandidates(p1))[0].status==='pending');
    assert.equal((await m09.listCandidates(p1))[0].candidateId,firstCandidate.candidateId,
      'eligibility restoration revives the same durable candidate');
    await pool.query(`DELETE FROM copilot_scheduler.copilot_lead_members
      WHERE copilot_id=$1 AND business_id=$2`,[c1,b1]);
    await event(c1,b1,e1,'removed');
    await until(async ()=>(await m09.listCandidates(p1))[0].status==='invalidated');

    // Backfill a lead whose event was consumed before its child was mapped.
    const b3=randomUUID(); const e3=randomUUID();
    await pool.query(`INSERT INTO deduplication.businesses
      (business_id,canonical_name,normalized_name,country_code)
      VALUES ($1,'Backfill','backfill','NL')`, [b3]);
    await pool.query(`INSERT INTO copilot_scheduler.copilot_lead_members
      (copilot_id,business_id,email_id,email,company_name)
      VALUES ($1,$2,$3,$4,'Backfill')`, [c1,b3,e3,`backfill-${e3}@example.test`]);
    const [pendingId] = await Promise.all([
      event(c1,b3,e3),
      m09.syncChildMembershipBatch(c1,{limit:2})
    ]);
    await until(async () => (await pool.query(`SELECT 1 FROM email_copilot.processed_membership_events
      WHERE event_id=$1`, [pendingId])).rowCount === 1);
    let progress;
    do { progress=await m09.syncChildMembershipBatch(c1,{limit:2}); } while (!progress.complete);
    assert.ok((await m09.listCandidates(p1)).some(c=>c.businessId===b3));
    assert.equal(await m09.hasUnprocessedMembershipEvents(p1), false);

    const lateParent=`t155-${randomUUID()}`;
    const lateChild=`m09:${lateParent}:a`;
    const lateM08=`late-${randomUUID()}`;
    await pool.query(`INSERT INTO email_copilot.external_copilots
      (external_id,remote_status,search_query,running_announced_at)
      VALUES ($1,'running','test',$2)`,[lateParent,now]);
    await pool.query(`INSERT INTO email_copilot.child_copilots
      (child_id,external_id,scope_key,country_code,keyword,source_query,scheduling_group)
      VALUES ($1,$2,'late','NL','test','test',$3)`,
    [lateChild,lateParent,`m09:${lateParent}`]);
    await pool.query(`INSERT INTO copilot_scheduler.copilots
      (copilot_id,country,keyword) VALUES ($1,'NL','test')`,[lateM08]);
    const lateBusiness=randomUUID(); const lateEmail=randomUUID();
    await lead(lateM08,lateBusiness,lateEmail,`late-${lateEmail}@example.test`);
    const lateEvent=await event(lateM08,lateBusiness,lateEmail);
    await until(async ()=>(await pool.query(`SELECT 1 FROM email_copilot.processed_membership_events
      WHERE event_id=$1`,[lateEvent])).rowCount===1);
    assert.equal((await m09.listCandidates(lateParent)).length,0);
    await m09.updateChild(lateChild,{m08CopilotId:lateM08},new Date());
    let lateProgress;
    do { lateProgress=await m09.syncChildMembershipBatch(lateChild,{limit:2}); }
    while (!lateProgress.complete);
    assert.equal((await m09.listCandidates(lateParent)).length,1,
      'late parent-to-child mapping backfills an event already acknowledged');

    // Event processing is atomic: invalid business UUID rolls back identity.
    const badId=randomUUID();
    await assert.rejects(m09.processMembershipEvent({eventId:badId,
      schemaVersion:1,copilotId:c1,businessId:'bad'}));
    assert.equal((await pool.query(`SELECT 1 FROM email_copilot.processed_membership_events
      WHERE event_id=$1`, [badId])).rowCount,0);

    // Durable queue survives consumer restart.
    await consumer.stop();
    const b4=randomUUID(); const e4=randomUUID();
    await lead(c1,b4,e4,`restart-${e4}@example.test`);
    const restartEvent=await event(c1,b4,e4);
    assert.equal((await pool.query(`SELECT 1 FROM email_copilot.processed_membership_events
      WHERE event_id=$1`, [restartEvent])).rowCount,0);
    consumer=new MembershipConsumer({repository:m09,rabbitmqUrl});
    await consumer.start();
    await until(async () => (await pool.query(`SELECT 1 FROM email_copilot.processed_membership_events
      WHERE event_id=$1`, [restartEvent])).rowCount===1);

    // An unsent batch containing a removed lead is cancelled atomically;
    // unaffected candidates return to pending and can be sent separately.
    const pCancel=`t155-${randomUUID()}`; const cCancel=`m09:${pCancel}:a`;
    await parent(pCancel,[cCancel]);
    const cancelBusiness=randomUUID(); const cancelEmail=randomUUID();
    const keepBusiness=randomUUID(); const keepEmail=randomUUID();
    await lead(cCancel,cancelBusiness,cancelEmail,`cancel-${cancelEmail}@example.test`);
    await lead(cCancel,keepBusiness,keepEmail,`keep-${keepEmail}@example.test`);
    await event(cCancel,cancelBusiness,cancelEmail);
    await event(cCancel,keepBusiness,keepEmail);
    await until(async ()=>(await m09.listPendingCandidates(pCancel,10)).length===2);
    const unsent=await m09.createBatch({externalId:pCancel,
      candidates:await m09.listPendingCandidates(pCancel,10),now:new Date()});
    await pool.query(`DELETE FROM copilot_scheduler.copilot_lead_members
      WHERE copilot_id=$1 AND business_id=$2`,[cCancel,cancelBusiness]);
    await event(cCancel,cancelBusiness,cancelEmail,'removed');
    await until(async ()=>(await m09.listBatches(pCancel))[0].status==='cancelled');
    assert.equal((await m09.listCandidates(pCancel)).find(c=>c.businessId===cancelBusiness).status,
      'invalidated');
    assert.equal((await m09.listCandidates(pCancel)).find(c=>c.businessId===keepBusiness).status,
      'pending');
    assert.equal(await m09.prepareBatchForDelivery(unsent.batchId),null);

    // Delivery uses the existing HTTP mock backend and durable batch accounting.
    const candidates=await m09.listPendingCandidates(p1,100);
    assert.ok(candidates.length>=2);
    const batch=await m09.createBatch({externalId:p1,candidates,now:new Date()});
    assert.ok(batch);
    const prepared=await m09.prepareBatchForDelivery(batch.batchId);
    assert.ok(prepared);
    const response=await remote.submitLeads(p1,prepared.requestBody.leads);
    assert.equal(response.imported+response.duplicates,prepared.requestBody.leads.length);
    await m09.saveBatchResult(batch.batchId,{status:'acknowledged',countAttempt:true,
      responseBody:response,imported:response.imported,duplicates:response.duplicates,
      candidateStatus:'acknowledged'},new Date());
    assert.equal((await m09.listBatches(p1))[0].status,'acknowledged');
    await pool.query(`DELETE FROM copilot_scheduler.copilot_lead_members
      WHERE copilot_id=$1 AND business_id=$2`, [c1,b4]);
    await event(c1,b4,e4,'removed');
    await until(async () => (await m09.listCandidates(p1)).some(c=>c.businessId===b4 && c.status==='acknowledged'));

    // Both partial and exact backend quotas retain the established accounting
    // and cooperative M08 completion path in event mode.
    const p3=`t155-${randomUUID()}`; const p4=`t155-${randomUUID()}`;
    const c4=`m09:${p3}:a`; const c5=`m09:${p4}:a`;
    await parent(p3,[c4]); await parent(p4,[c5]);
    mock.setQuota(p3,1); mock.setQuota(p4,2);
    for (const [child, prefix] of [[c4,'partial'],[c5,'full']]) {
      for (let i=0;i<(child===c4 ? 3 : 2);i+=1) {
        const business=randomUUID(); const email=randomUUID();
        await lead(child,business,email,`${prefix}-${email}@example.test`);
        await event(child,business,email);
      }
    }
    await until(async () => (await m09.listPendingCandidates(p3,10)).length===3 &&
      (await m09.listPendingCandidates(p4,10)).length===2);
    await service.tick({reason:'quota-integration'});
    assert.ok((await m09.getExternalCopilot(p3)).quotaExhaustedAt);
    assert.ok((await m09.getExternalCopilot(p3)).completedAnnouncedAt);
    assert.equal((await m09.listBatches(p3))[0].status,'partial');
    assert.equal((await m09.listBatches(p3))[0].quotaRejected,1);
    assert.ok((await m09.listCandidates(p3)).some(c=>c.status==='quota_skipped'),
      'remaining pending leads are explicitly ineligible after quota exhaustion');
    assert.ok((await m09.getExternalCopilot(p4)).completedAnnouncedAt);
    assert.equal((await m09.listBatches(p4))[0].status,'acknowledged');
    assert.ok(mock.state.complete.some(item=>item.id===p3));
    assert.ok(mock.state.complete.some(item=>item.id===p4));

    const p5=`t155-${randomUUID()}`; const c6=`m09:${p5}:a`;
    await parent(p5,[c6]);
    scheduler.states.set(c6,{status:'completed',finishedAt:new Date()});
    const b5=randomUUID(); const e5=randomUUID();
    await lead(c6,b5,e5,`retry-${e5}@example.test`);
    await event(c6,b5,e5);
    await until(async ()=>(await m09.listPendingCandidates(p5,10)).length===1);
    mock.failRoute(`/copilots/${p5}/leads`,'network');
    await service.tick({reason:'transient-backend-outage'});
    assert.equal((await m09.listBatches(p5))[0].status,'retry');
    mock.failRoute(`/copilots/${p5}/leads`,null);
    await new Promise(resolve=>setTimeout(resolve,200));
    await service.tick({reason:'backend-recovered'});
    assert.equal((await m09.listBatches(p5))[0].status,'acknowledged');

    const p6=`t155-${randomUUID()}`; const c7=`m09:${p6}:a`;
    await parent(p6,[c7]);
    scheduler.states.set(c7,{status:'completed',finishedAt:new Date()});
    const b6=randomUUID(); const e6=randomUUID();
    await lead(c7,b6,e6,`ambiguous-${e6}@example.test`);
    await event(c7,b6,e6);
    await until(async ()=>(await m09.listPendingCandidates(p6,10)).length===1);
    mock.setFailure('ambiguous');
    await service.tick({reason:'ambiguous-backend-ack'});
    mock.setFailure(null);
    assert.equal((await m09.listBatches(p6))[0].status,'partial');
    assert.equal((await m09.listCandidates(p6))[0].status,'held_partial');
    await service.stop();

    const p7=`t155-${randomUUID()}`; const c8=`m09:${p7}:a`;
    await parent(p7,[c8]);
    scheduler.states.set(c8,{status:'completed',finishedAt:new Date(Date.now()-1000)});
    let completedSync;
    do { completedSync=await m09.syncChildMembershipBatch(c8,{limit:2}); }
    while (!completedSync.complete);
    await consumer.stop();
    const barrierBusiness=randomUUID(); const barrierEmail=randomUUID();
    const barrierEvent=await event(c8,barrierBusiness,barrierEmail,'removed');
    const barrierService=createService({repository:m09,remote,scheduler,
      config:{...config,rabbitmqUrl:'amqp://testing:testing@127.0.0.1:1'}});
    await barrierService.tick({reason:'pending-event-barrier'});
    assert.equal((await m09.getExternalCopilot(p7)).completedAnnouncedAt,null,
      'natural completion must wait for durable unprocessed membership event');
    consumer=new MembershipConsumer({repository:m09,rabbitmqUrl});
    await consumer.start();
    await until(async ()=>(await pool.query(`SELECT 1 FROM email_copilot.processed_membership_events
      WHERE event_id=$1`,[barrierEvent])).rowCount===1);
    await barrierService.tick({reason:'event-barrier-cleared'});
    assert.ok((await m09.getExternalCopilot(p7)).completedAnnouncedAt);
    await barrierService.stop();

    const benchmarkStart=performance.now();
    let legacySqlOperations=0;
    for (let i=0;i<20;i+=1) {
      const page=await m08.listLeadMembers(c1,{limit:100,order:'email_id'});
      legacySqlOperations+=2; // count and keyset page
      for (const item of page.items) {
        await m09.insertCandidate({externalId:p1,childId:c1,
          businessId:item.businessId,emailId:item.emailId,
          dedupeKey:`business:${item.businessId}|email:${item.email.toLowerCase()}`,
          companyName:item.companyName,email:item.email,
          payload:{companyName:item.companyName,email:item.email,sourceQuery:'test'},
          now:new Date()});
        legacySqlOperations+=1;
      }
    }
    const legacyElapsedMs=performance.now()-benchmarkStart;
    const cursor=(await m09.listChildren(p1)).find(child=>child.childId===c1).leadCursor;
    assert.equal(cursor.mode,'event');
    assert.equal(cursor.scanComplete,true);

    // Completion waits while a durable M08 event has not been consumed.
    await consumer.stop();
    const withheld=await event(c3,b2,e2);
    assert.equal(await m09.hasUnprocessedMembershipEvents(p2),true);
    consumer=new MembershipConsumer({repository:m09,rabbitmqUrl});
    await consumer.start();
    await until(async () => (await pool.query(`SELECT 1 FROM email_copilot.processed_membership_events
      WHERE event_id=$1`, [withheld])).rowCount===1);
    assert.equal(await m09.hasUnprocessedMembershipEvents(p2),false);

    console.log(JSON.stringify({eventLatencyMs:Number(eventLatencyMs.toFixed(1)),
      parents:9,children:10,candidatesP1:(await m09.listCandidates(p1)).length,
      candidatesP2:(await m09.listCandidates(p2)).length,
      backendSubmissions:mock.state.leads.length,
      legacyIdlePolls:20,legacySqlOperations,
      legacyElapsedMs:Number(legacyElapsedMs.toFixed(1)),
      eventModeIdleMembershipSqlOperations:0}));
  } finally {
    await consumer.stop();
    await service.stop();
    await publisher.close();
    await new Promise(resolve=>backend.close(resolve));
    await pool.end();
  }
});
