'use strict';
const {Pool}=require('pg');
const pino=require('pino');
const {loadConfig}=require('./config');
const {migrate,createService}=require('./service');
const {createApp}=require('./app');
async function main() {
  const config=loadConfig();
  if(!config.databaseUrl)throw Error('DATABASE_URL is required');
  const pool=new Pool({connectionString:config.databaseUrl});
  await migrate(pool);
  const service=createService({pool,config,logger:pino()});
  const app=createApp({pool,service});
  await app.listen({host:config.host,port:config.port});
  await service.recover();
  const shutdown=async()=>{await service.shutdown();await app.close();await pool.end();};
  process.once('SIGTERM',()=>void shutdown());process.once('SIGINT',()=>void shutdown());
}
main().catch(e=>{console.error(e);process.exitCode=1;});
