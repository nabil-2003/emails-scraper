'use strict';
const {test}=require('node:test');
const assert=require('node:assert/strict');
const {Pool}=require('pg');
const {randomUUID}=require('node:crypto');
const {migrate,createService}=require('../src/service');
test('PostgreSQL migration and identity uniqueness survive repeated writes',{skip:!process.env.DATABASE_URL},async()=>{
  const pool=new Pool({connectionString:process.env.DATABASE_URL});
  const client=await pool.connect();
  try {
    await migrate(pool);
    await client.query('BEGIN');
    const id=randomUUID(),zone=randomUUID(),hash=randomUUID();
    await client.query(`INSERT INTO coverage_engine.sessions(coverage_id,request_hash,country,city,keywords)
      VALUES($1,$2,'Morocco','Marrakech','["Dentists"]')`,[id,hash]);
    await client.query(`INSERT INTO coverage_engine.zones
      (zone_id,coverage_id,keyword,kind,label,search_query,center,zoom,fingerprint)
      VALUES($1,$2,'Dentists','cell','center','Dentists in Marrakech','{"latitude":31.6,"longitude":-8}',14,'center')`,[zone,id]);
    const duplicate=await client.query(`INSERT INTO coverage_engine.zones
      (zone_id,coverage_id,keyword,kind,label,search_query,center,zoom,fingerprint)
      VALUES($1,$2,'Dentists','cell','center','Dentists in Marrakech','{"latitude":31.6,"longitude":-8}',14,'center')
      ON CONFLICT DO NOTHING`,[randomUUID(),id]);
    assert.equal(duplicate.rowCount,0);
    await client.query(`INSERT INTO coverage_engine.identities(coverage_id,listing_id,first_zone_id)
      VALUES($1,'place-1',$2)`,[id,zone]);
    const repeat=await client.query(`INSERT INTO coverage_engine.identities(coverage_id,listing_id,first_zone_id)
      VALUES($1,'place-1',$2) ON CONFLICT DO NOTHING`,[id,zone]);
    assert.equal(repeat.rowCount,0);
    await client.query('ROLLBACK');
  } finally {client.release();await pool.end();}
});
test('service integrates a saved M04 execution and converges after restart-safe seed',{skip:!process.env.DATABASE_URL},async()=>{
  const pool=new Pool({connectionString:process.env.DATABASE_URL});
  const baseline=(await pool.query(`SELECT e.plan_id,e.search_job_id,e.search_query
    FROM maps_worker.executions e WHERE e.execution_id='5e8e731e-7b81-41e7-a5d7-b2b9a673b8de'`)).rows[0];
  if(!baseline){await pool.end();return;}
  const city=`Marrakech fixture ${randomUUID()}`;
  const fake=async(url)=>{
    let body;
    if(url.endsWith('/discover/city'))body={status:'resolved',resolvedCity:{name:'Marrakesh',region:'Marrakesh-Safi',countryName:'Morocco',latitude:31.63416,longitude:-7.99994},neighborhoods:[]};
    else if(url.endsWith('/plans'))body={planId:baseline.plan_id};
    else if(url.endsWith(`/plans/${baseline.plan_id}`))body={status:'complete'};
    else if(url.includes('/jobs?'))body={jobs:[{jobId:baseline.search_job_id,keyword:'Dentists',searchScope:'whole_city',searchQuery:baseline.search_query}]};
    else throw Error(`Unexpected request ${url}`);
    return {ok:true,json:async()=>body};
  };
  const service=createService({pool,config:{geographicUrl:'http://geo',plannerUrl:'http://planner',workerUrl:'http://worker',requestTimeoutMs:1000,pollMs:10,minResolutionDegrees:0.1,minYieldPerMinute:10,lowYieldObservations:2},logger:{error:()=>{}},fetchImpl:fake});
  let coverageId;
  try {
    ({coverageId}=await service.create({country:'Morocco',city,keywords:['Dentists']}));
    let row;
    for(let i=0;i<100;i++){
      row=await service.get(coverageId);
      if(row.status!=='running')break;
      await new Promise(resolve=>setTimeout(resolve,20));
    }
    assert.equal(row.status,'converged');
    const counts=(await pool.query(`SELECT count(*)::int AS n FROM coverage_engine.identities WHERE coverage_id=$1`,[coverageId])).rows[0];
    assert.equal(counts.n,118);
  } finally {
    await service.shutdown();
    if(coverageId){
      await pool.query('DELETE FROM coverage_engine.identities WHERE coverage_id=$1',[coverageId]);
      await pool.query('DELETE FROM coverage_engine.websites WHERE coverage_id=$1',[coverageId]);
      await pool.query('DELETE FROM coverage_engine.zones WHERE coverage_id=$1',[coverageId]);
      await pool.query('DELETE FROM coverage_engine.sessions WHERE coverage_id=$1',[coverageId]);
    }
    await pool.end();
  }
});
