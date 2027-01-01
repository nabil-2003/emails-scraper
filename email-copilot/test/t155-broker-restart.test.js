'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const { randomUUID } = require('node:crypto');
const { Pool } = require('pg');
const amqp = require('amqplib');
const { EmailCopilotRepository } = require('../src/repository');
const { CopilotSchedulerRepository } = require('../../copilot-scheduler/src/repository');
const { createMessaging } = require('../../copilot-scheduler/src/messaging');
const { MembershipConsumer, QUEUE } = require('../src/membership-consumer');

const databaseUrl=process.env.T155_DATABASE_URL;
const rabbitmqUrl=process.env.T155_RABBITMQ_URL;
const container=process.env.T155_BROKER_CONTAINER;

async function until(check, timeout=30000) {
  const end=Date.now()+timeout;
  while (Date.now()<end) {
    try { if (await check()) return; } catch { /* broker is restarting */ }
    await new Promise(resolve=>setTimeout(resolve,200));
  }
  throw new Error('Broker restart recovery timed out');
}

test('T15.5 durable membership delivery survives isolated RabbitMQ restart', {
  skip: !databaseUrl || !rabbitmqUrl || !container
}, async () => {
  const pool=new Pool({connectionString:databaseUrl});
  const m08=new CopilotSchedulerRepository(pool);
  const m09=new EmailCopilotRepository(pool);
  const publisher=createMessaging({repository:m08,config:{rabbitmqUrl},
    clock:{now:()=>new Date()}});
  const consumer=new MembershipConsumer({repository:m09,rabbitmqUrl});
  let probe;
  try {
    const row=(await pool.query(`SELECT c.m08_copilot_id AS copilot_id,
      l.business_id,l.email_id FROM email_copilot.child_copilots c
      JOIN copilot_scheduler.copilot_lead_members l ON l.copilot_id=c.m08_copilot_id
      LIMIT 1`)).rows[0];
    assert.ok(row,'the preceding T15.5 integration fixture must exist');
    const eventId=randomUUID();
    await pool.query(`INSERT INTO copilot_scheduler.outbox_events
      (event_id,event_type,routing_key,copilot_id,aggregate_id,payload)
      VALUES ($1,'m08.membership.changed','membership.changed',$2,$3,$4::jsonb)`,
    [eventId,row.copilot_id,row.business_id,JSON.stringify({copilotId:row.copilot_id,
      businessId:row.business_id,emailId:row.email_id,action:'upserted'})]);
    await publisher.connect();
    await publisher.relayOutbox({limit:100});
    await publisher.close();
    probe=await amqp.connect(rabbitmqUrl);
    const channel=await probe.createChannel();
    assert.ok((await channel.checkQueue(QUEUE)).messageCount>0,
      'event must be queued before broker restart');
    await probe.close(); probe=null;

    execFileSync('docker',['restart',container],{timeout:30000,stdio:'ignore'});
    // Docker may assign a new host port after restarting a container launched
    // with an ephemeral port mapping.
    const mapped=execFileSync('docker',['port',container,'5672'],{encoding:'utf8'}).trim();
    const recoveredUrl=new URL(rabbitmqUrl);
    recoveredUrl.port=mapped.split(':').at(-1);
    await until(async ()=>{
      probe=await amqp.connect(recoveredUrl.toString(),{timeout:1000});
      return true;
    });
    await probe.close(); probe=null;
    consumer.rabbitmqUrl=recoveredUrl.toString();
    await consumer.start();
    await until(async ()=>(await pool.query(`SELECT 1 FROM email_copilot.processed_membership_events
      WHERE event_id=$1`,[eventId])).rowCount===1);
    assert.equal((await pool.query(`SELECT count(*)::int AS n FROM
      email_copilot.processed_membership_events WHERE event_id=$1`,[eventId])).rows[0].n,1);
    console.log(JSON.stringify({brokerRestart:'recovered',eventId}));
  } finally {
    await consumer.stop();
    await publisher.close();
    await probe?.close().catch(()=>{});
    await pool.end();
  }
});
