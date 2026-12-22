'use strict';
const {test}=require('node:test');
const assert=require('node:assert/strict');
const {fingerprint,initialCenters,splitBounds,centerOf,priority,shouldSplit,nextZoom,sampleNeighborhoods}=require('../src/algorithm');
test('geographic centers and subdivisions cover the actual rectangle',()=>{
  const bounds={north:32,south:30,east:-7,west:-9};
  const point={latitude:31,longitude:-8};
  const centers=initialCenters(bounds,point);
  assert.equal(centers.length,5);
  assert.deepEqual(centers.map(x=>x[0]),['center','north','south','east','west']);
  const children=splitBounds(bounds);
  assert.equal(children.length,4);
  assert.deepEqual(children.map(centerOf),[
    {latitude:31.5,longitude:-8.5},{latitude:31.5,longitude:-7.5},
    {latitude:30.5,longitude:-8.5},{latitude:30.5,longitude:-7.5}]);
  assert.notEqual(fingerprint('Dentists','q',point,14),fingerprint('Dentists','q',point,16));
});
test('convergence depends on resolution and repeated low yield',()=>{
  const config={minResolutionDegrees:0.1,minYieldPerMinute:10,lowYieldObservations:2};
  const zone={bounds:{north:1,south:0,east:1,west:0},low_yield_streak:0};
  assert.equal(shouldSplit(zone,{newPerMinute:0},config),true);
  assert.equal(shouldSplit({...zone,low_yield_streak:2},{newPerMinute:0},config),false);
  assert.equal(shouldSplit({...zone,bounds:{north:0.1,south:0,east:0.1,west:0}},{newPerMinute:100},config),false);
  assert.ok(priority({newPerMinute:20})>priority({newPerMinute:1}));
  assert.equal(nextZoom(14,20,10),15);
  assert.equal(nextZoom(14,2,10),13);
  assert.deepEqual(sampleNeighborhoods([{longitude:3},{longitude:1},{longitude:2},{longitude:4}]).map(x=>x.longitude),[1,2,4]);
});
