'use strict';
const { randomUUID, createHash } = require('node:crypto');
const fs=require('node:fs/promises');
const path=require('node:path');
const {fingerprint,initialCenters,splitBounds,centerOf,priority,shouldSplit,nextZoom,sampleNeighborhoods}=require('./algorithm');
const {ensureZoneWorker}=require('./worker-recovery');
const S='coverage_engine';
const delay=(ms)=>new Promise(resolve=>setTimeout(resolve,ms));
async function migrate(pool) {
  const sql=await fs.readFile(path.join(__dirname,'../db/migrations/001_coverage_engine.sql'),'utf8');
  await pool.query(sql);
}
function createService({pool,config,logger,fetchImpl=fetch}) {
  const active=new Set();
  let stopping=false;
  async function api(base,route,body) {
    const response=await fetchImpl(base+route,{method:body===undefined?'GET':'POST',
      headers:{'content-type':'application/json'},body:body===undefined?undefined:JSON.stringify(body),
      signal:AbortSignal.timeout(config.requestTimeoutMs)});
    const value=await response.json();
    if(!response.ok) throw new Error(`${response.status} ${JSON.stringify(value)}`);
    return value;
  }
  async function get(id) {
    const r=await pool.query(`SELECT * FROM ${S}.sessions WHERE coverage_id=$1`,[id]);
    return r.rows[0]||null;
  }
  async function insertZone(coverageId,zone) {
    const fp=zone.kind==='baseline'
      ? `baseline:${fingerprint(zone.keyword,zone.query,zone.center,zone.zoom)}`
      : fingerprint(zone.keyword,zone.query,zone.center,zone.zoom);
    const r=await pool.query(`INSERT INTO ${S}.zones
      (zone_id,coverage_id,parent_zone_id,keyword,kind,label,search_query,bounds,center,zoom,priority,depth,low_yield_streak,fingerprint,plan_id,job_id,status,reused)
      VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18)
      ON CONFLICT(coverage_id,fingerprint) DO NOTHING RETURNING zone_id`,
      [randomUUID(),coverageId,zone.parentZoneId||null,zone.keyword,zone.kind,zone.label,zone.query,
        zone.bounds?JSON.stringify(zone.bounds):null,JSON.stringify(zone.center),zone.zoom,
        zone.priority||0,zone.depth||0,zone.lowYieldStreak||0,fp,zone.planId||null,
        zone.jobId||null,zone.status||'queued',Boolean(zone.reused)]);
    return r.rowCount>0;
  }
  async function create({country,city,keywords}) {
    const canonical=JSON.stringify([country.trim().toLowerCase(),city.trim().toLowerCase(),keywords.map(x=>x.trim())]);
    const hash=createHash('sha256').update(canonical).digest('hex');
    const result=await pool.query(`INSERT INTO ${S}.sessions(coverage_id,request_hash,country,city,keywords)
      VALUES($1,$2,$3,$4,$5) ON CONFLICT(request_hash) DO NOTHING RETURNING *`,
      [randomUUID(),hash,country.trim(),city.trim(),JSON.stringify(keywords.map(x=>x.trim()))]);
    const session=result.rows[0]||(await pool.query(`SELECT * FROM ${S}.sessions WHERE request_hash=$1`,[hash])).rows[0];
    if(result.rowCount) schedule(session.coverage_id);
    return {coverageId:session.coverage_id,status:session.status,idempotent:!result.rowCount};
  }
  async function seed(session) {
    if(session.city_data) return;
    const geo=await api(config.geographicUrl,'/discover/city',{city:session.city,country:session.country});
    if(geo.status!=='resolved'||!geo.resolvedCity) throw new Error(`M01 did not resolve city: ${geo.status}`);
    const city=geo.resolvedCity, point={latitude:city.latitude,longitude:city.longitude};
    const plans={};
    for(const keyword of session.keywords) {
      const p=await api(config.plannerUrl,'/plans',{country:session.country,city:session.city,keywords:[keyword]});
      plans[keyword]=p.planId;
      let plan;
      do { await delay(1000); plan=await api(config.plannerUrl,`/plans/${p.planId}`); }
      while(['queued','processing'].includes(plan.status)&&!stopping);
      if(plan.status!=='complete') throw new Error(`M03 plan ${p.planId}: ${plan.status}`);
      const jobs=await api(config.plannerUrl,`/plans/${p.planId}/jobs?limit=1000&offset=0`);
      const baseline=jobs.jobs.find(j=>j.searchScope==='whole_city'&&j.keyword===keyword);
      const query=baseline?.searchQuery||`${keyword} in ${city.name}, ${city.region}, ${city.countryName}`;
      if(baseline) await insertZone(session.coverage_id,{keyword,query,kind:'baseline',label:'whole city',center:point,
        zoom:14,planId:p.planId,jobId:baseline.jobId,priority:1000,reused:baseline.status==='succeeded'});
      if(city.boundary) for(const [label,center] of initialCenters(city.boundary,point)) {
        await insertZone(session.coverage_id,{keyword,query,kind:'cell',label,center,
          bounds:city.boundary,zoom:14,planId:p.planId,priority:100});
      }
      const neighborhoods=(geo.neighborhoods||[]).filter(n=>Number.isFinite(n.latitude)&&Number.isFinite(n.longitude));
      const sampled=new Set(sampleNeighborhoods(neighborhoods).map(n=>n.geonameId));
      for(const n of neighborhoods) {
        await insertZone(session.coverage_id,{keyword,query:`${keyword} in ${n.name}, ${city.name}, ${city.countryName}`,
          kind:'neighborhood',label:n.name,center:{latitude:n.latitude,longitude:n.longitude},
          zoom:14,planId:p.planId,priority:10,status:sampled.has(n.geonameId)?'queued':'deferred'});
      }
    }
    await pool.query(`UPDATE ${S}.sessions SET city_data=$2,updated_at=now() WHERE coverage_id=$1`,
      [session.coverage_id,JSON.stringify({geography:geo,plans})]);
  }
  async function nextZone(id) {
    const r=await pool.query(`UPDATE ${S}.zones SET status='running',updated_at=now()
      WHERE zone_id=(SELECT zone_id FROM ${S}.zones WHERE coverage_id=$1 AND status='queued'
        ORDER BY priority DESC,created_at,zone_id LIMIT 1 FOR UPDATE SKIP LOCKED)
      RETURNING *`,[id]);
    return r.rows[0]||null;
  }
  async function processZone(session,zone) {
    if(zone.kind!=='baseline'&&!zone.job_id) {
      const jobId=randomUUID();
      const created=await api(config.plannerUrl,`/plans/${zone.plan_id}/coverage-jobs`,{
        jobId,fingerprint:zone.fingerprint,keyword:zone.keyword,
        searchQuery:zone.search_query,
        center:zone.center,zoom:zone.zoom,priority:Math.round(zone.priority)});
      zone.job_id=created.job.jobId;
      await pool.query(`UPDATE ${S}.zones SET job_id=$2 WHERE zone_id=$1`,[zone.zone_id,zone.job_id]);
    }
    let execution;
    while(!stopping) {
      const r=await pool.query(`SELECT * FROM maps_worker.executions WHERE search_job_id=$1`,[zone.job_id]);
      execution=r.rows[0];
      if(execution&&['complete','partial','blocked','failed'].includes(execution.status)) break;
      const sessionNow=await get(session.coverage_id);
      if(sessionNow.status!=='running') return;
      const workerState=await ensureZoneWorker({api,workerUrl:config.workerUrl,plannerUrl:config.plannerUrl,planId:zone.plan_id,
        authorized: async()=>{
          let result;
          try {
            result=await pool.query(`SELECT s.copilot_id FROM copilot_scheduler.copilot_pipeline_stages s
              WHERE s.stage='coverage' AND (s.external_id=$1 OR s.checkpoint->>'coverageId'=$1)`,
              [session.coverage_id]);
          } catch(error) {
            if(error.code==='42P01'||error.code==='3F000') return true;
            throw error;
          }
          if(!result.rows.length) return true;
          const owner=await pool.query(`SELECT 1 FROM copilot_scheduler.scheduling_leases
            WHERE copilot_id=ANY($1::text[]) AND state='active' AND lease_expires_at>NOW() LIMIT 1`,
            [result.rows.map(row=>row.copilot_id)]);
          return owner.rowCount>0;
        }});
      if(workerState.waiting) {
        await pool.query(`UPDATE ${S}.sessions SET error=$2,updated_at=now() WHERE coverage_id=$1`,
          [session.coverage_id,JSON.stringify({code:workerState.reason,zoneId:zone.zone_id,planId:zone.plan_id})]);
      } else if(sessionNow.error?.code?.startsWith('WORKER_') || sessionNow.error?.code === 'SCHEDULER_LEASE_REQUIRED') {
        await pool.query(`UPDATE ${S}.sessions SET error=NULL,updated_at=now() WHERE coverage_id=$1`,[session.coverage_id]);
      }
      await delay(config.pollMs);
    }
    if(!execution) return;
    let metrics=zone.metrics||null;
    const alreadyProcessed=zone.execution_id===execution.execution_id&&Boolean(zone.metrics);
    if(alreadyProcessed) await pool.query(`UPDATE ${S}.zones SET status=$2,updated_at=now() WHERE zone_id=$1`,
      [zone.zone_id,execution.status==='complete'?'complete':execution.status]);
    if(!alreadyProcessed) {
    const client=await pool.connect();
    try {
      await client.query('BEGIN');
      const rows=(await client.query(`SELECT listing_id,place_id,website,latitude,longitude FROM maps_worker.businesses WHERE execution_id=$1`,[execution.execution_id])).rows;
      let newBusinesses=0,newWebsites=0,unreliable=0;
      const boundary=session.city_data.geography.resolvedCity.boundary;
      const cityPoint=session.city_data.geography.resolvedCity;
      const distribution={northEast:0,northWest:0,southEast:0,southWest:0,outsideCityBounds:0};
      for(const b of rows) {
        const added=await client.query(`INSERT INTO ${S}.identities(coverage_id,listing_id,website,latitude,longitude,first_zone_id)
          VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING`,
          [session.coverage_id,b.listing_id,b.website,b.latitude,b.longitude,zone.zone_id]);
        newBusinesses+=added.rowCount;
        if(b.website) {
          const web=await client.query(`INSERT INTO ${S}.websites(coverage_id,website,first_zone_id)
            VALUES($1,$2,$3) ON CONFLICT DO NOTHING`,[session.coverage_id,b.website,zone.zone_id]);
          newWebsites+=web.rowCount;
        }
        const outside=boundary&&b.latitude!=null&&b.longitude!=null&&
          (b.latitude<boundary.south||b.latitude>boundary.north||b.longitude<boundary.west||b.longitude>boundary.east);
        if(b.latitude==null||b.longitude==null||outside) unreliable++;
        if(outside) distribution.outsideCityBounds++;
        else if(b.latitude!=null&&b.longitude!=null) {
          const key=`${b.latitude>=cityPoint.latitude?'north':'south'}${b.longitude>=cityPoint.longitude?'East':'West'}`;
          distribution[key]++;
        }
      }
      const durationMs=execution.finished_at?new Date(execution.finished_at)-new Date(execution.started_at):null;
      const minutes=durationMs?durationMs/60000:0;
      metrics={businesses:rows.length,googlePlaceIds:rows.filter(b=>b.place_id).length,
        newBusinesses,newWebsites,unreliableCoordinates:unreliable,geographicDistribution:distribution,
        duplicateRatio:Number(execution.duplicate_listings)/(rows.length+Number(execution.duplicate_listings)||1),
        durationMs,newPerMinute:minutes?newBusinesses/minutes:0,newWebsitesPerMinute:minutes?newWebsites/minutes:0,
        requestedViewport:{center:zone.center,zoom:zone.zoom},actualViewport:execution.actual_viewport,
        terminationReason:execution.termination_reason,completenessUncertain:execution.completeness_uncertain,
        errors:execution.error};
      await client.query(`UPDATE ${S}.zones SET status=$2,execution_id=$3,metrics=$4,updated_at=now() WHERE zone_id=$1`,
        [zone.zone_id,execution.status==='complete'?'complete':execution.status,execution.execution_id,JSON.stringify(metrics)]);
      if(execution.status!=='complete') await client.query(`INSERT INTO ${S}.anomalies(coverage_id,zone_id,code,details)
        VALUES($1,$2,$3,$4)`,[session.coverage_id,zone.zone_id,execution.status,JSON.stringify({error:execution.error,restriction:execution.provider_restriction})]);
      await client.query('COMMIT');
    } catch(e) { await client.query('ROLLBACK');throw e; } finally {client.release();}
    }
    if(execution.status==='blocked') {
      await pool.query(`UPDATE ${S}.sessions SET status='blocked',error=$1,updated_at=now()
        WHERE coverage_id=$2 AND status='running'`,
        [JSON.stringify({message:'Provider restriction',restriction:execution.provider_restriction,
          sourceCoverageId:session.coverage_id}),session.coverage_id]);
      return;
    }
    if(!['complete','partial'].includes(execution.status)) {
      await pool.query(`UPDATE ${S}.sessions SET status='failed',error=$2,updated_at=now() WHERE coverage_id=$1`,
        [session.coverage_id,JSON.stringify({message:`M04 execution ${execution.status}`,executionId:execution.execution_id})]);
      return;
    }
    if(zone.kind==='neighborhood') {
      const recent=await pool.query(`SELECT (metrics->>'newPerMinute')::float AS yield
        FROM ${S}.zones WHERE coverage_id=$1 AND keyword=$2 AND kind='neighborhood'
          AND status IN ('complete','partial') ORDER BY updated_at DESC LIMIT $3`,
        [session.coverage_id,zone.keyword,Math.max(3,config.lowYieldObservations)]);
      const enough=recent.rows.length>=Math.max(3,config.lowYieldObservations);
      const allLow=enough&&recent.rows.every(r=>r.yield<config.minYieldPerMinute);
      if(allLow) await pool.query(`UPDATE ${S}.zones SET status='skipped_converged',updated_at=now()
        WHERE coverage_id=$1 AND keyword=$2 AND kind='neighborhood' AND status='deferred'`,
        [session.coverage_id,zone.keyword]);
      else await pool.query(`UPDATE ${S}.zones SET status='queued',updated_at=now()
        WHERE zone_id=(SELECT zone_id FROM ${S}.zones WHERE coverage_id=$1 AND keyword=$2
          AND kind='neighborhood' AND status='deferred' ORDER BY priority DESC,created_at LIMIT 1 FOR UPDATE SKIP LOCKED)`,
        [session.coverage_id,zone.keyword]);
    }
    const root=session.city_data.geography.resolvedCity.boundary;
    const rootSpan=root?Math.max(root.north-root.south,root.east-root.west):0;
    const resolution={...config,minResolutionDegrees:Math.max(config.minResolutionDegrees,
      rootSpan*(config.minResolutionFraction||0))};
    if(shouldSplit(zone,metrics,resolution)) {
      for(const bounds of splitBounds(zone.bounds)) await insertZone(session.coverage_id,{
        keyword:zone.keyword,query:zone.search_query,
        kind:'cell',label:`${zone.label}/${zone.depth+1}`,bounds,center:centerOf(bounds),
        zoom:nextZoom(zone.zoom,metrics.newPerMinute,config.minYieldPerMinute),planId:zone.plan_id,
        parentZoneId:zone.zone_id,depth:zone.depth+1,
        lowYieldStreak:metrics.newPerMinute<config.minYieldPerMinute?zone.low_yield_streak+1:0,
        priority:priority({...metrics,depth:zone.depth+1})});
    }
    if(execution.status==='partial') await pool.query(`UPDATE ${S}.zones
      SET metrics=jsonb_set(metrics,'{continuationApplied}','true'),updated_at=now() WHERE zone_id=$1`,[zone.zone_id]);
  }
  function schedule(id) {
    if(active.has(id)||stopping) return;
    active.add(id);
    setImmediate(async()=>{try {
      let session=await get(id);
      if(session?.status!=='running') return;
      await seed(session);
      while(!stopping) {
        session=await get(id);
        if(session.status!=='running') break;
        const zone=await nextZone(id);
        if(!zone) {
          const outstanding=await pool.query(`SELECT count(*)::int AS n FROM ${S}.zones
            WHERE coverage_id=$1 AND status IN ('running','deferred')`,[id]);
          if(outstanding.rows[0].n>0) {
            const deferred=await pool.query(`SELECT count(*)::int AS n FROM ${S}.zones
              WHERE coverage_id=$1 AND status='deferred'`,[id]);
            if(deferred.rows[0].n===outstanding.rows[0].n) {
              await pool.query(`UPDATE ${S}.zones SET status='skipped_converged',updated_at=now()
                WHERE coverage_id=$1 AND status='deferred'`,[id]);
            } else {
              await pool.query(`UPDATE ${S}.zones SET status='queued',updated_at=now() WHERE coverage_id=$1 AND status='running'`,[id]);
              await delay(config.pollMs);
            }
            continue;
          }
          await pool.query(`UPDATE ${S}.sessions SET status='converged',convergence_reason='all_generated_cells_evaluated_at_configured_resolution_or_low_yield',finished_at=now(),updated_at=now() WHERE coverage_id=$1`,[id]);
          break;
        }
        await processZone(session,zone);
      }
    } catch(e) {
      logger.error({err:e,coverageId:id},'Coverage processing failed');
      await pool.query(`UPDATE ${S}.sessions SET status='failed',error=$2,updated_at=now() WHERE coverage_id=$1`,[id,JSON.stringify({message:e.message})]).catch(()=>{});
    } finally {
      active.delete(id);
      if(!stopping) {
        const current=await get(id).catch(()=>null);
        if(current?.status==='running') schedule(id);
      }
    } });
  }
  async function recover() {
    await pool.query(`UPDATE ${S}.zones SET status='queued' WHERE status='running'`);
    const r=await pool.query(`SELECT coverage_id FROM ${S}.sessions WHERE status='running'`);
    for(const row of r.rows) schedule(row.coverage_id);
  }
  async function pause(id) {
    const r=await pool.query(`UPDATE ${S}.sessions SET status='paused',updated_at=now() WHERE coverage_id=$1 AND status='running' RETURNING *`,[id]);
    if(r.rows[0]) await pool.query(`UPDATE ${S}.zones SET status='queued',updated_at=now() WHERE coverage_id=$1 AND status='running'`,[id]);
    return r.rows[0]||null;
  }
  async function resume(id) {
    const r=await pool.query(`UPDATE ${S}.sessions SET status='running',error=NULL,updated_at=now() WHERE coverage_id=$1 AND status IN ('paused','failed','running') RETURNING *`,[id]);
    if(r.rows[0] && !active.has(id)) {
      await pool.query(`UPDATE ${S}.zones SET status='queued',updated_at=now() WHERE coverage_id=$1
        AND (status='running' OR (status='partial' AND COALESCE(metrics->>'continuationApplied','false')<>'true'))`,[id]);
      schedule(id);
    }
    return r.rows[0]||null;
  }
  async function shutdown() {stopping=true;}
  return {migrate,create,get,schedule,recover,pause,resume,shutdown};
}
module.exports={migrate,createService};
