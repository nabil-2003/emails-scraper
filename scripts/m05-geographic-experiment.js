'use strict';

// One-off M05 experiment. Runs the existing M04 browser search with only its
// requested Maps URL varied. Results are saved outside the production schema.
const fs = require('node:fs');
const { chromium } = require('/app/node_modules/playwright');
const { BrowserManager, runGoogleMapsSearch, buildMapsSearchUrl } = require('/app/maps-worker/src/browser');

const output = process.argv[2] || '/tmp/m05-results.json';
const city = { latitude: 31.63416, longitude: -7.99994 };
const box = { north: 31.76363819531519, south: 31.50468982187119, east: -7.847653230632135, west: -8.152217069660834 };
const mid = { latitude: (box.north + box.south) / 2, longitude: (box.east + box.west) / 2 };
const variants = [
  { name: 'center14', center: city, zoom: 14 },
  { name: 'north14', center: { latitude: (city.latitude + box.north) / 2, longitude: city.longitude }, zoom: 14 },
  { name: 'south14', center: { latitude: (city.latitude + box.south) / 2, longitude: city.longitude }, zoom: 14 },
  { name: 'east14', center: { latitude: city.latitude, longitude: (city.longitude + box.east) / 2 }, zoom: 14 },
  { name: 'west14', center: { latitude: city.latitude, longitude: (city.longitude + box.west) / 2 }, zoom: 14 },
  { name: 'center12', center: city, zoom: 12 },
  { name: 'center16', center: city, zoom: 16 },
  { name: 'gueliz14', center: { latitude: 31.65603, longitude: -8.01631 }, zoom: 14, neighborhood: 'Gueliz' },
  { name: 'hivernage14', center: { latitude: 31.62123, longitude: -8.01203 }, zoom: 14, neighborhood: 'Hivernage' },
  { name: 'medina14', center: { latitude: 31.6205, longitude: -7.98466 }, zoom: 14, neighborhood: 'Medina' }
];
const config = { headless: true, locale: 'en-US', navigationTimeoutMs: 30000, loadingTimeoutMs: 45000, stagnationTimeoutMs: 60000, scrollSettleMs: 900 };
const manager = new BrowserManager(config, chromium);
const results = fs.existsSync(output) ? JSON.parse(fs.readFileSync(output, 'utf8')) : [];
function save() { fs.writeFileSync(output, JSON.stringify(results, null, 2)); }

(async () => {
  try {
    for (const variant of variants) {
      if (results.some((item) => item.name === variant.name)) continue;
      const query = variant.neighborhood
        ? `Dentists in ${variant.neighborhood}, Marrakesh, Morocco`
        : 'Dentists in Marrakesh, Marrakesh-Safi, Morocco';
      const job = { jobId: `m05-${variant.name}`, searchQuery: query, coordinates: variant.center };
      const desiredUrl = buildMapsSearchUrl(job).replace(/\/@[^?]+/, `/@${variant.center.latitude},${variant.center.longitude},${variant.zoom}z`);
      const businesses = new Map();
      const observedUrls = [];
      let duplicates = 0;
      let scrolls = 0;
      const wrapper = {
        createPage: async () => {
          const session = await manager.createPage();
          const page = session.page;
          const originalGoto = page.goto.bind(page);
          page.goto = (url, options) => originalGoto(desiredUrl, options);
          const timer = setInterval(() => observedUrls.push({ at: new Date().toISOString(), url: page.url() }), 1000);
          return { page, close: async () => { observedUrls.push({ at: new Date().toISOString(), url: page.url() }); clearInterval(timer); await session.close(); } };
        }
      };
      const startedAt = new Date();
      let outcome = null;
      let error = null;
      try {
        outcome = await runGoogleMapsSearch({
          browserManager: wrapper, config, job,
          onBusiness: async (business) => { businesses.set(business.listingId, business); return true; },
          onDuplicate: async () => { duplicates++; },
          onScroll: async () => { scrolls++; },
          shouldPause: () => false
        });
      } catch (e) { error = { name: e.name, message: e.message, reason: e.reason || e.restriction || null }; }
      const item = { name: variant.name, requested: { center: variant.center, zoom: variant.zoom, query, url: desiredUrl }, startedAt: startedAt.toISOString(), finishedAt: new Date().toISOString(), durationMs: Date.now() - startedAt.getTime(), outcome, error, duplicates, scrolls, observedUrls, businesses: [...businesses.values()] };
      results.push(item);
      save();
      console.log(JSON.stringify({ name: item.name, count: businesses.size, durationMs: item.durationMs, outcome, error, actualUrl: observedUrls.at(-1)?.url }));
      if (error?.name === 'ProviderRestrictionError') break;
    }
  } finally { await manager.close(); }
})().catch((error) => { console.error(error); process.exitCode = 1; });
