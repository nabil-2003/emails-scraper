'use strict';
const Fastify=require('fastify');
function createApp({pool,service}) {
  const app=Fastify({logger:true});
  const uuid='^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[1-8][0-9a-fA-F]{3}-[89abAB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}$';
  const params={type:'object',required:['coverageId'],properties:{coverageId:{type:'string',pattern:uuid}}};
  const list=async(table,id,limit,offset,order,condition='TRUE')=>{
    const r=await pool.query(`SELECT * FROM coverage_engine.${table} WHERE coverage_id=$1 AND ${condition} ORDER BY ${order} LIMIT $2 OFFSET $3`,[id,limit,offset]);
    const n=await pool.query(`SELECT count(*)::int AS total FROM coverage_engine.${table} WHERE coverage_id=$1 AND ${condition}`,[id]);
    return {total:n.rows[0].total,items:r.rows};
  };
  app.get('/health',async(_req,reply)=>{
    try {await pool.query('SELECT 1');return {status:'ok',service:'coverage-engine'};}
    catch {return reply.code(503).send({status:'unavailable',service:'coverage-engine'});}
  });
  app.post('/coverage',{schema:{body:{type:'object',additionalProperties:false,required:['country','city'],
    properties:{country:{type:'string',minLength:1},city:{type:'string',minLength:1},
      keyword:{type:'string',minLength:1},keywords:{type:'array',minItems:1,items:{type:'string',minLength:1}}}}}},
  async(req,reply)=>{
    const {country,city,keyword,keywords}=req.body;
    const terms=keywords||(keyword?[keyword]:null);
    if(!terms) return reply.code(400).send({error:'KEYWORD_REQUIRED'});
    return reply.code(202).send(await service.create({country,city,keywords:terms}));
  });
  app.get('/coverage/:coverageId',{schema:{params}},async(req,reply)=>
    await service.get(req.params.coverageId)||reply.code(404).send({error:'NOT_FOUND'}));
  for(const [route,table,order] of [
    ['zones','zones','priority DESC,created_at'],['jobs','zones','created_at'],
    ['businesses','identities','listing_id'],['anomalies','anomalies','created_at']]) {
    app.get(`/coverage/:coverageId/${route}`,{schema:{params}},async(req)=>{
      const limit=Math.min(1000,Math.max(1,Number(req.query.limit)||100));
      const offset=Math.max(0,Number(req.query.offset)||0);
      const result=await list(table,req.params.coverageId,limit,offset,order,
        route==='jobs'?'job_id IS NOT NULL':'TRUE');
      return result;
    });
  }
  app.get('/coverage/:coverageId/metrics',{schema:{params}},async(req)=>{
    const id=req.params.coverageId;
    const [counts,zones]=await Promise.all([
      pool.query(`SELECT (SELECT count(*)::int FROM coverage_engine.identities WHERE coverage_id=$1) businesses,
        (SELECT count(*)::int FROM coverage_engine.websites WHERE coverage_id=$1) websites`,[id]),
      pool.query(`SELECT status,kind,count(*)::int count,sum((metrics->>'durationMs')::numeric) duration_ms,
        sum((metrics->>'newBusinesses')::numeric) new_businesses,
        sum((metrics->>'newWebsites')::numeric) new_websites
        FROM coverage_engine.zones WHERE coverage_id=$1 GROUP BY status,kind`,[id])]);
    return {coverageId:id,...counts.rows[0],groups:zones.rows};
  });
  for(const action of ['pause','resume']) app.post(`/coverage/:coverageId/${action}`,
    {schema:{params}},async(req,reply)=>await service[action](req.params.coverageId)||reply.code(409).send({error:'INVALID_STATE'}));
  return app;
}
module.exports={createApp};
