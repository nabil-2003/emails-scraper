'use strict';
const { createHash } = require('node:crypto');
function fingerprint(keyword, query, center, zoom) {
  return createHash('sha256').update(JSON.stringify([keyword,query,
    +center.latitude.toFixed(6),+center.longitude.toFixed(6),zoom])).digest('hex');
}
function midpoint(a,b) { return (a+b)/2; }
function initialCenters(bounds, point) {
  return [
    ['center',point],
    ['north',{latitude:midpoint(point.latitude,bounds.north),longitude:point.longitude}],
    ['south',{latitude:midpoint(point.latitude,bounds.south),longitude:point.longitude}],
    ['east',{latitude:point.latitude,longitude:midpoint(point.longitude,bounds.east)}],
    ['west',{latitude:point.latitude,longitude:midpoint(point.longitude,bounds.west)}]
  ];
}
function splitBounds(b) {
  const lat=midpoint(b.north,b.south),lon=midpoint(b.east,b.west);
  if (lat===b.north||lat===b.south||lon===b.east||lon===b.west) return [];
  return [
    {north:b.north,south:lat,east:lon,west:b.west},
    {north:b.north,south:lat,east:b.east,west:lon},
    {north:lat,south:b.south,east:lon,west:b.west},
    {north:lat,south:b.south,east:b.east,west:lon}
  ];
}
function centerOf(b) { return {latitude:midpoint(b.north,b.south),longitude:midpoint(b.east,b.west)}; }
function priority({newPerMinute=0,depth=0,lowYieldStreak=0,kind='cell'}) {
  return newPerMinute/(depth+1) + (kind==='neighborhood'?2:0) + 1/(1+lowYieldStreak);
}
function shouldSplit(zone, metrics, config) {
  if (!zone.bounds) return false;
  const b=zone.bounds;
  if (Math.max(b.north-b.south,b.east-b.west)<=config.minResolutionDegrees*(1+1e-9)) return false;
  return metrics.newPerMinute>=config.minYieldPerMinute || zone.low_yield_streak<config.lowYieldObservations;
}
function nextZoom(current, newPerMinute, minYieldPerMinute) {
  return Math.min(18,Math.max(10,current+(newPerMinute>=minYieldPerMinute?1:-1)));
}
function sampleNeighborhoods(items) {
  if(items.length<=3) return items;
  const ordered=[...items].sort((a,b)=>a.longitude-b.longitude);
  return [ordered[0],ordered[Math.floor((ordered.length-1)/2)],ordered.at(-1)];
}
module.exports={fingerprint,initialCenters,splitBounds,centerOf,priority,shouldSplit,nextZoom,sampleNeighborhoods};
