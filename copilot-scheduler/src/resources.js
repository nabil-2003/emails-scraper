'use strict';

const os = require('node:os');

const PIPELINE_RESOURCES = Object.freeze({
  maps: 1,
  dedup: 0,
  extraction: 0,
  browser: 1
});

function createDefaultResourceProvider() {
  return {
    freeMemoryRatio() {
      const total = os.totalmem();
      if (!total) return 1;
      return os.freemem() / total;
    },
    loadAverage() {
      return os.loadavg();
    },
    cpuCount() {
      return os.cpus().length || 1;
    }
  };
}

function createResourceManager({ config, resourceProvider = createDefaultResourceProvider() }) {
  const capacities = {
    mapsWorkerSlots: config.mapsWorkerSlots,
    dedupConcurrency: config.dedupConcurrency,
    extractionConcurrency: config.extractionConcurrency,
    browserCapacity: config.browserCapacity
  };

  function slotKeys() {
    const keys = [];
    for (let index = 1; index <= capacities.mapsWorkerSlots; index += 1) {
      keys.push(`maps-worker-${index}`);
    }
    return keys;
  }

  function usedResources(activeLeases = []) {
    const used = { maps: 0, dedup: 0, extraction: 0, browser: 0 };
    const slots = new Set();
    for (const lease of activeLeases) {
      if (!lease || !['active', 'releasing'].includes(lease.state)) continue;
      const resources = lease.resources || PIPELINE_RESOURCES;
      used.maps += Number(resources.maps || 0);
      // Persisted legacy Maps leases may contain enrichment reservations.
      // Job ledgers now account for enrichment capacity independently.
      used.browser += Number(resources.browser || 0);
      if (lease.slotKey) slots.add(lease.slotKey);
    }
    return { used, slots };
  }

  function memoryStatus() {
    const freeRatio = Number(resourceProvider.freeMemoryRatio());
    const minRatio = config.minFreeMemoryRatio;
    return {
      freeRatio,
      minRatio,
      ok: !Number.isFinite(freeRatio) ? true : freeRatio >= minRatio
    };
  }

  function checkAvailability(activeLeases = [], requested = PIPELINE_RESOURCES) {
    const { used, slots } = usedResources(activeLeases);
    const freeSlots = slotKeys().filter((slotKey) => !slots.has(slotKey));
    const memory = memoryStatus();
    const withinCapacity =
      used.maps + Number(requested.maps || 0) <= capacities.mapsWorkerSlots &&
      used.dedup + Number(requested.dedup || 0) <= capacities.dedupConcurrency &&
      used.extraction + Number(requested.extraction || 0) <= capacities.extractionConcurrency &&
      used.browser + Number(requested.browser || 0) <= capacities.browserCapacity;
    let reason = null;
    if (!memory.ok) reason = 'MEMORY_PRESSURE';
    else if (!withinCapacity) reason = 'SLOTS_SATURATED';
    else if (!freeSlots.length) reason = 'SLOTS_SATURATED';
    return {
      available: reason === null,
      reason,
      slotKey: reason === null ? freeSlots[0] : null,
      freeSlots,
      capacities: { ...capacities },
      used,
      remaining: {
        maps: Math.max(0, capacities.mapsWorkerSlots - used.maps),
        dedup: Math.max(0, capacities.dedupConcurrency - used.dedup),
        extraction: Math.max(0, capacities.extractionConcurrency - used.extraction),
        browser: Math.max(0, capacities.browserCapacity - used.browser)
      },
      memory
    };
  }

  function snapshot(activeLeases = []) {
    const availability = checkAvailability(activeLeases, { maps: 0, dedup: 0, extraction: 0, browser: 0 });
    const load = resourceProvider.loadAverage();
    const cpuCount = resourceProvider.cpuCount();
    return {
      capacities: { ...capacities },
      used: availability.used,
      remaining: availability.remaining,
      freeSlots: availability.freeSlots,
      memory: availability.memory,
      load: {
        average1m: Array.isArray(load) ? Number(load[0]) : null,
        cpuCount
      },
      activeLeases: activeLeases
        .filter((lease) => lease && ['active', 'releasing'].includes(lease.state))
        .map((lease) => ({
          leaseId: lease.leaseId,
          slotKey: lease.slotKey,
          copilotId: lease.copilotId,
          state: lease.state,
          resources: lease.resources,
          leaseExpiresAt: lease.leaseExpiresAt,
          quantumExpiresAt: lease.quantumExpiresAt
        })),
      limits: {
        supportedMapsWorkerSlots: 1,
        note: capacities.mapsWorkerSlots === 1
          ? 'The validated M04 Maps Worker supports one active execution slot; M08 schedules one pipeline at a time against that slot.'
          : 'Scheduling across the configured compatible slots.'
      }
    };
  }

  return {
    capacities,
    resourcesPerPipeline: { ...PIPELINE_RESOURCES },
    slotKeys,
    checkAvailability,
    snapshot,
    memoryStatus
  };
}

module.exports = {
  PIPELINE_RESOURCES,
  createDefaultResourceProvider,
  createResourceManager
};
