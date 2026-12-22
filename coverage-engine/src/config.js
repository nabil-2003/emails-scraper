'use strict';
function loadConfig(env=process.env) {
  const number=(name,fallback)=>{const n=Number(env[name]||fallback);if(!Number.isFinite(n)||n<=0)throw Error(`${name} must be positive`);return n;};
  return {
    host:env.COVERAGE_HOST||'0.0.0.0',port:number('COVERAGE_PORT',3005),databaseUrl:env.DATABASE_URL,
    geographicUrl:env.GEOGRAPHIC_DISCOVERY_URL||'http://geographic-discovery:3001',
    plannerUrl:env.SEARCH_PLANNER_URL||'http://search-planner:3003',
    workerUrl:env.MAPS_WORKER_URL||'http://maps-worker:3004',
    requestTimeoutMs:number('COVERAGE_REQUEST_TIMEOUT_MS',30000),pollMs:number('COVERAGE_POLL_MS',2000),
    minResolutionDegrees:number('COVERAGE_MIN_RESOLUTION_DEGREES',0.08),
    minResolutionFraction:number('COVERAGE_MIN_RESOLUTION_FRACTION',0.5),
    minYieldPerMinute:number('COVERAGE_MIN_YIELD_PER_MINUTE',10),
    lowYieldObservations:number('COVERAGE_LOW_YIELD_OBSERVATIONS',2)
  };
}
module.exports={loadConfig};
