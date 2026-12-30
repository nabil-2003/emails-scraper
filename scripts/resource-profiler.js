#!/usr/bin/env node
'use strict';

const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');

const MiB = 1024 * 1024;
const GiB = 1024 * MiB;

function readText(filePath) {
  try {
    return fs.readFileSync(filePath, 'utf8').trim();
  } catch {
    return null;
  }
}

function parseCpusetCount(spec) {
  if (!spec) return null;
  let count = 0;
  for (const part of spec.split(',')) {
    const trimmed = part.trim();
    if (!trimmed) continue;
    if (trimmed.includes('-')) {
      const [startRaw, endRaw] = trimmed.split('-');
      const start = Number(startRaw);
      const end = Number(endRaw);
      if (Number.isInteger(start) && Number.isInteger(end) && end >= start) {
        count += (end - start) + 1;
      }
    } else if (Number.isInteger(Number(trimmed))) {
      count += 1;
    }
  }
  return count > 0 ? count : null;
}

function parseMeminfo(text) {
  const out = {};
  if (!text) return out;
  for (const line of text.split('\n')) {
    const match = line.match(/^([A-Za-z0-9_()]+):\s+(\d+)\s*kB$/);
    if (match) out[match[1]] = Number(match[2]) * 1024;
  }
  return out;
}

function detectSystemSnapshot() {
  const hostCpus = Math.max(1, os.cpus().length);
  const hostTotalBytes = os.totalmem();
  const hostFreeBytes = os.freemem();

  const meminfo = parseMeminfo(readText('/proc/meminfo'));
  const availableBytes = meminfo.MemAvailable || hostFreeBytes;
  const swapTotalBytes = meminfo.SwapTotal || 0;
  const swapFreeBytes = meminfo.SwapFree || 0;

  // Cgroup v2/v1 CPU quota and cpuset.
  let cgroupCpuQuota = null;
  const cpuMax = readText('/sys/fs/cgroup/cpu.max');
  if (cpuMax) {
    const [quotaRaw, periodRaw] = cpuMax.split(/\s+/);
    if (quotaRaw !== 'max' && Number(quotaRaw) > 0 && Number(periodRaw) > 0) {
      cgroupCpuQuota = Number(quotaRaw) / Number(periodRaw);
    }
  } else {
    const quotaV1 = Number(readText('/sys/fs/cgroup/cpu/cpu.cfs_quota_us'));
    const periodV1 = Number(readText('/sys/fs/cgroup/cpu/cpu.cfs_period_us'));
    if (quotaV1 > 0 && periodV1 > 0) cgroupCpuQuota = quotaV1 / periodV1;
  }
  const cpusetSpec = readText('/sys/fs/cgroup/cpuset.cpus.effective') ||
    readText('/sys/fs/cgroup/cpuset/cpuset.cpus');
  const cpusetCount = parseCpusetCount(cpusetSpec);

  // Cgroup v2/v1 memory limit and current usage.
  let cgroupMemoryLimitBytes = null;
  const memMaxV2 = readText('/sys/fs/cgroup/memory.max');
  if (memMaxV2 && memMaxV2 !== 'max' && Number(memMaxV2) > 0) {
    cgroupMemoryLimitBytes = Number(memMaxV2);
  } else {
    const memMaxV1 = Number(readText('/sys/fs/cgroup/memory/memory.limit_in_bytes'));
    if (memMaxV1 > 0 && memMaxV1 < hostTotalBytes * 2) {
      cgroupMemoryLimitBytes = memMaxV1;
    }
  }
  const cgroupMemoryUsedBytes = Number(readText('/sys/fs/cgroup/memory.current')) ||
    Number(readText('/sys/fs/cgroup/memory/memory.usage_in_bytes')) || 0;

  let diskAvailableBytes = null;
  try {
    const stat = fs.statfsSync(process.cwd());
    diskAvailableBytes = Number(stat.bavail) * Number(stat.bsize);
  } catch {
    diskAvailableBytes = null;
  }

  return {
    hostCpus,
    cgroupCpuQuota,
    cpusetCount,
    hostTotalBytes,
    hostFreeBytes,
    availableBytes,
    cgroupMemoryLimitBytes,
    cgroupMemoryUsedBytes,
    swapTotalBytes,
    swapFreeBytes,
    diskAvailableBytes,
    platform: os.platform(),
    arch: os.arch()
  };
}

function clampInt(value, min, max) {
  return Math.max(min, Math.min(max, Math.floor(value)));
}

function profileResources(snapshot = detectSystemSnapshot()) {
  const hostCpus = Math.max(1, Number(snapshot.hostCpus) || 1);
  let effectiveCpus = hostCpus;
  if (Number.isFinite(snapshot.cpusetCount) && snapshot.cpusetCount > 0) {
    effectiveCpus = Math.min(effectiveCpus, snapshot.cpusetCount);
  }
  if (Number.isFinite(snapshot.cgroupCpuQuota) && snapshot.cgroupCpuQuota > 0) {
    effectiveCpus = Math.min(effectiveCpus, snapshot.cgroupCpuQuota);
  }
  effectiveCpus = Math.max(0.5, effectiveCpus);

  const hostTotalBytes = Math.max(0, Number(snapshot.hostTotalBytes) || 0);
  const effectiveMemoryBytes = (Number.isFinite(snapshot.cgroupMemoryLimitBytes) && snapshot.cgroupMemoryLimitBytes > 0)
    ? Math.min(hostTotalBytes || snapshot.cgroupMemoryLimitBytes, snapshot.cgroupMemoryLimitBytes)
    : hostTotalBytes;

  const existingUsedBytes = Math.max(
    0,
    Number(snapshot.cgroupMemoryUsedBytes) ||
      (hostTotalBytes > 0 && Number.isFinite(snapshot.availableBytes)
        ? Math.max(0, hostTotalBytes - snapshot.availableBytes)
        : 0)
  );
  const usableMemoryBytes = Math.max(0, effectiveMemoryBytes - existingUsedBytes);

  // Calibrated baseline footprints (bytes).
  const osAndServicesReserveBytes = Math.min(
    Math.round(effectiveMemoryBytes * 0.25),
    1536 * MiB
  );
  const postgresReserveBytes = clampInt(effectiveMemoryBytes * 0.12, 256 * MiB, 2 * GiB);
  const rabbitmqReserveBytes = clampInt(effectiveMemoryBytes * 0.05, 192 * MiB, 768 * MiB);
  const safetyHeadroomBytes = Math.max(256 * MiB, Math.round(effectiveMemoryBytes * 0.10));
  const coreServicesMinBytes = 768 * MiB; // M01 + M03 + M05 + M06 + M08 + M09 baseline

  const fixedOverheadBytes = osAndServicesReserveBytes + postgresReserveBytes +
    rabbitmqReserveBytes + safetyHeadroomBytes + coreServicesMinBytes;

  const minimumRequiredBytes = 2048 * MiB;
  if (effectiveMemoryBytes < minimumRequiredBytes) {
    return {
      feasible: false,
      reason: `Effective memory (${Math.round(effectiveMemoryBytes / MiB)} MiB) is below minimum required (${Math.round(minimumRequiredBytes / MiB)} MiB).`,
      detected: { effectiveCpus, effectiveMemoryBytes, usableMemoryBytes, existingUsedBytes },
      env: {}
    };
  }

  const workloadPoolBytes = Math.max(0, usableMemoryBytes - fixedOverheadBytes);
  // Conservative calibrated costs per worker:
  // M04 detail browser context ~ 280 MiB, M07 browser context ~ 250 MiB,
  // M07 HTTP worker ~ 16 MiB, M07 DNS worker ~ 4 MiB.
  const m04InitialBudgetBytes = Math.round(workloadPoolBytes * 0.45);
  const m07InitialBudgetBytes = Math.max(0, workloadPoolBytes - m04InitialBudgetBytes);

  const detailConcurrency = clampInt(
    Math.min(effectiveCpus, m04InitialBudgetBytes / (280 * MiB)),
    1,
    4
  );
  const m04AllocatedBytes = detailConcurrency * 280 * MiB;
  const unusedM04Bytes = Math.max(0, m04InitialBudgetBytes - m04AllocatedBytes);
  const m07EffectiveBudgetBytes = m07InitialBudgetBytes + unusedM04Bytes;

  const extractorBrowserConcurrency = clampInt(
    Math.min(Math.max(1, Math.floor(effectiveCpus / 2)), m07EffectiveBudgetBytes / (300 * MiB)),
    1,
    4
  );
  const m07BrowserAllocatedBytes = extractorBrowserConcurrency * 300 * MiB;
  const m07WorkerBudgetBytes = Math.max(0, m07EffectiveBudgetBytes - m07BrowserAllocatedBytes);
  // If M07 hits its caps, note unused headroom in budgets (never exceeds usableMemoryBytes).
  const httpMax = clampInt(
    Math.min(effectiveCpus * 6, Math.max(4, Math.floor((m07WorkerBudgetBytes * 0.75) / (20 * MiB)))),
    4,
    48
  );
  const httpMin = clampInt(Math.max(2, Math.floor(httpMax * 0.2)), 2, Math.min(8, httpMax));
  const dnsMax = clampInt(
    Math.min(effectiveCpus * 6, Math.max(4, Math.floor((m07WorkerBudgetBytes * 0.25) / (6 * MiB)))),
    4,
    48
  );
  const dnsMin = clampInt(Math.max(2, Math.floor(dnsMax * 0.2)), 2, Math.min(8, dnsMax));
  const m07WorkersAllocatedBytes = (httpMax * 20 * MiB) + (dnsMax * 6 * MiB);
  const heapBudgetBytes = Math.max(0, m07EffectiveBudgetBytes -
    m07BrowserAllocatedBytes - m07WorkersAllocatedBytes);
  const extractorHeapMiB = Math.max(128, Math.floor(
    heapBudgetBytes * 0.7 / MiB));
  const m07AllocatedBytes = m07BrowserAllocatedBytes + m07WorkersAllocatedBytes + extractorHeapMiB * MiB;
  const domainConcurrency = clampInt(Math.min(3, Math.floor(httpMax / 6)), 1, 3);
  const extractionWorkerCapacity = clampInt(httpMax, 4, 64);
  const minFreeMemoryRatio = effectiveMemoryBytes <= 4 * GiB ? 0.08 : (effectiveMemoryBytes <= 8 * GiB ? 0.06 : 0.05);
  const totalAllocatedBytes = fixedOverheadBytes + m04AllocatedBytes + m07AllocatedBytes;

  // Every variable emitted here matches an actual env var consumed by compose.yaml and service config.js.
  const env = {
    EXTRACTOR_NODE_OPTIONS: `--dns-result-order=ipv4first --max-old-space-size=${extractorHeapMiB}`,
    MAPS_DETAIL_CONCURRENCY: String(detailConcurrency),
    EXTRACTOR_HTTP_CONCURRENCY: String(httpMax),
    EXTRACTOR_HTTP_MIN_CONCURRENCY: String(httpMin),
    EXTRACTOR_DNS_CONCURRENCY: String(dnsMax),
    EXTRACTOR_DNS_MIN_CONCURRENCY: String(dnsMin),
    EXTRACTOR_BROWSER_CONCURRENCY: String(extractorBrowserConcurrency),
    EXTRACTOR_DOMAIN_CONCURRENCY: String(domainConcurrency),
    COPILOT_SCHEDULER_EXTRACTION_WORKER_CAPACITY: String(extractionWorkerCapacity),
    COPILOT_SCHEDULER_MIN_FREE_MEMORY_RATIO: String(minFreeMemoryRatio)
  };

  return {
    feasible: totalAllocatedBytes <= effectiveMemoryBytes,
    detected: {
      hostCpus,
      effectiveCpus: Number(effectiveCpus.toFixed(2)),
      hostTotalMiB: Math.round(hostTotalBytes / MiB),
      effectiveMemoryMiB: Math.round(effectiveMemoryBytes / MiB),
      existingUsedMiB: Math.round(existingUsedBytes / MiB),
      usableMemoryMiB: Math.round(usableMemoryBytes / MiB),
      swapTotalMiB: Math.round((Number(snapshot.swapTotalBytes) || 0) / MiB),
      swapFreeMiB: Math.round((Number(snapshot.swapFreeBytes) || 0) / MiB),
      diskAvailableMiB: snapshot.diskAvailableBytes === null
        ? null
        : Math.round(snapshot.diskAvailableBytes / MiB)
    },
    budgetsMiB: {
      osAndServicesReserve: Math.round(osAndServicesReserveBytes / MiB),
      postgresReserve: Math.round(postgresReserveBytes / MiB),
      rabbitmqReserve: Math.round(rabbitmqReserveBytes / MiB),
      safetyHeadroom: Math.round(safetyHeadroomBytes / MiB),
      coreServicesMin: Math.round(coreServicesMinBytes / MiB),
      workloadPool: Math.round(workloadPoolBytes / MiB),
      m04InitialBudget: Math.round(m04InitialBudgetBytes / MiB),
      m04Allocated: Math.round(m04AllocatedBytes / MiB),
      reassignedToM07: Math.round(unusedM04Bytes / MiB),
      m07EffectiveBudget: Math.round(m07EffectiveBudgetBytes / MiB),
      m07Allocated: Math.round(m07AllocatedBytes / MiB),
      totalAllocated: Math.round(totalAllocatedBytes / MiB)
    },
    env
  };
}

function formatEnvFile(profile) {
  const lines = [
    '# Auto-generated by scripts/resource-profiler.js (no secrets).',
    ...Object.entries(profile.env).map(([k, v]) => `${k}=${JSON.stringify(v)}`)
  ];
  return `${lines.join('\n')}\n`;
}

if (require.main === module) {
  const outArg = process.argv.indexOf('--out');
  const outPath = outArg >= 0 && process.argv[outArg + 1]
    ? path.resolve(process.argv[outArg + 1])
    : null;
  const profile = profileResources();
  if (!profile.feasible) {
    console.error(JSON.stringify(profile, null, 2));
    process.exit(1);
  }
  if (outPath) {
    fs.writeFileSync(outPath, formatEnvFile(profile), { mode: 0o600 });
  }
  console.log(JSON.stringify(profile, null, 2));
}

module.exports = { detectSystemSnapshot, profileResources, formatEnvFile, parseCpusetCount, parseMeminfo };
