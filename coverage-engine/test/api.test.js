'use strict';
const {test}=require('node:test');
const assert=require('node:assert/strict');
const {createApp}=require('../src/app');
test('coverage API validates input and exposes pause and resume',async()=>{
  const service={create:async()=>({coverageId:'test',status:'running'}),get:async()=>({status:'running'}),
    pause:async()=>({status:'paused'}),resume:async()=>({status:'running'})};
  const app=createApp({pool:{},service});
  try {
    let response=await app.inject({method:'POST',url:'/coverage',payload:{country:'Morocco',city:'Marrakech'}});
    assert.equal(response.statusCode,400);
    response=await app.inject({method:'POST',url:'/coverage',payload:{country:'Morocco',city:'Marrakech',keyword:'Dentists'}});
    assert.equal(response.statusCode,202);
    const id='00000000-0000-4000-8000-000000000000';
    response=await app.inject({method:'POST',url:`/coverage/${id}/pause`});
    assert.equal(response.json().status,'paused');
    response=await app.inject({method:'POST',url:`/coverage/${id}/resume`});
    assert.equal(response.json().status,'running');
  } finally {await app.close();}
});
