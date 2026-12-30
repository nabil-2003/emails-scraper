#!/usr/bin/env node
'use strict';

const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { execFileSync } = require('node:child_process');

const MiB = 1024 * 1024;
const GiB = 1024 * MiB;
// The failing Oracle E2E retained about 1.96 GiB after GC. This is a
// provisional safety high-water mark, not a measured normal requirement.
// The short T13.2 fixture is too small to replace it for deployment sizing.
const OBSERVED_M07_RETAINED_HEAP_BYTES = Math.ceil(1.96 * GiB);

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

function parseDockerMemory(value) {
  const match = String(value || '').match(/^\s*([\d.]+)\s*(B|KiB|MiB|GiB|TiB)/i);
  if (!match) return 0;
  const units = { b: 1, kib: 1024, mib: MiB, gib: GiB, tib: 1024 * GiB };
  return Number(match[1]) * units[match[2].toLowerCase()];
}

function runningServiceMemory() {
  try {
    const projectDir = path.resolve(__dirname, '..');
    const ids = execFileSync('docker', ['compose', 'ps', '-q'], {
      cwd: projectDir, encoding: 'utf8', timeout: 5000
    }).trim().split(/\s+/).filter(Boolean);
    if (!ids.length) return { core: 0, maps: 0, extractor: 0 };
    const output = execFileSync('docker', ['stats', '--no-stream',
      '--format', '{{.Name}}\t{{.MemUsage}}', ...ids], { encoding: 'utf8', timeout: 5000 });
    return output.split('\n').reduce((usage, line) => {
      const [name, memoryText] = line.split('\t');
      const bytes = parseDockerMemory(memoryText);
      if (/email-extractor/.test(name || '')) usage.extractor += bytes;
      else if (/maps-worker/.test(name || '')) usage.maps += bytes;
      else if (/(?:postgres|rabbitmq|geographic-discovery|search-planner|coverage-engine|deduplication|copilot-scheduler|email-copilot)/.test(name || '')) usage.core += bytes;
      return usage;
    }, { core: 0, maps: 0, extractor: 0 });
  } catch { return { core: 0, maps: 0, extractor: 0 }; }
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

  const runningServices = runningServiceMemory();
  return {
    hostCpus,
    cgroupCpuQuota,
    cpusetCount,
    hostTotalBytes,
    hostFreeBytes,
    availableBytes,
    cgroupMemoryLimitBytes,
    cgroupMemoryUsedBytes,
    runningCoreServicesBytes: runningServices.core,
    runningMapsBytes: runningServices.maps,
    runningExtractorBytes: runningServices.extractor,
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

  const hostAvailableBytes = Number.isFinite(snapshot.availableBytes)
    ? Math.max(0, Number(snapshot.availableBytes)) : effectiveMemoryBytes;
  const cgroupHeadroomBytes = Number.isFinite(snapshot.cgroupMemoryLimitBytes) &&
    snapshot.cgroupMemoryLimitBytes > 0 && Number.isFinite(snapshot.cgroupMemoryUsedBytes)
    ? Math.max(0, snapshot.cgroupMemoryLimitBytes - snapshot.cgroupMemoryUsedBytes)
    : effectiveMemoryBytes;
  const usableMemoryBytes = Math.min(effectiveMemoryBytes, hostAvailableBytes, cgroupHeadroomBytes);
  const existingUsedBytes = Math.max(0, effectiveMemoryBytes - usableMemoryBytes);
  const detected = {
    hostCpus, effectiveCpus: Number(effectiveCpus.toFixed(2)),
    hostTotalMiB: Math.round(hostTotalBytes / MiB),
    effectiveMemoryMiB: Math.round(effectiveMemoryBytes / MiB),
    existingUsedMiB: Math.round(existingUsedBytes / MiB),
    usableMemoryMiB: Math.round(usableMemoryBytes / MiB),
    swapTotalMiB: Math.round((Number(snapshot.swapTotalBytes) || 0) / MiB),
    swapFreeMiB: Math.round((Number(snapshot.swapFreeBytes) || 0) / MiB),
    diskAvailableMiB: snapshot.diskAvailableBytes === null || snapshot.diskAvailableBytes === undefined
      ? null : Math.round(snapshot.diskAvailableBytes / MiB)
  };

  // Availability already accounts for host and operating-system memory use.
  const postgresReserveBytes = clampInt(effectiveMemoryBytes * 0.12, 256 * MiB, 2 * GiB);
  const rabbitmqReserveBytes = clampInt(effectiveMemoryBytes * 0.05, 192 * MiB, 768 * MiB);
  const safetyHeadroomBytes = Math.max(256 * MiB, Math.round(usableMemoryBytes * 0.10));
  const coreServicesMinBytes = 768 * MiB; // M01 + M03 + M05 + M06 + M08 + M09 baseline

  const runningServicesReserveBytes = postgresReserveBytes + rabbitmqReserveBytes + coreServicesMinBytes;
  // Host/cgroup availability already excludes OS use. Offset service reserves
  // only with measured running core containers, not unrelated host processes.
  // A container can be credited only against memory already absent from the
  // available host/cgroup budget. This also guards synthetic or stale stats.
  let measuredUsedBytes = existingUsedBytes;
  const coveredServicesBytes = Math.min(runningServicesReserveBytes, measuredUsedBytes,
    Math.max(0, Number(snapshot.runningCoreServicesBytes) || 0));
  measuredUsedBytes -= coveredServicesBytes;
  const uncoveredServicesBytes = runningServicesReserveBytes - coveredServicesBytes;
  const fixedOverheadBytes = uncoveredServicesBytes + safetyHeadroomBytes;

  const runningMapsBytes = Math.min(measuredUsedBytes,
    Math.max(0, Number(snapshot.runningMapsBytes) || 0));
  measuredUsedBytes -= runningMapsBytes;
  const runningExtractorBytes = Math.min(measuredUsedBytes,
    Math.max(0, Number(snapshot.runningExtractorBytes) || 0));
  const workloadPoolBytes = usableMemoryBytes - fixedOverheadBytes +
    runningMapsBytes + runningExtractorBytes;
  const observedRetainedHeapBytes = Number(snapshot.observedExtractorRetainedHeapBytes) > 0
    ? Number(snapshot.observedExtractorRetainedHeapBytes) : OBSERVED_M07_RETAINED_HEAP_BYTES;
  let extractorHeapMiB = Math.ceil(observedRetainedHeapBytes / 0.85 / MiB);
  let extractorHeapBytes = extractorHeapMiB * MiB;
  // Native Node allocations include TLS, DNS, response buffers and V8 metadata.
  let nodeNativeReserveBytes = Math.ceil(extractorHeapBytes * 0.15);
  // Browser base includes the shared Chromium process; later contexts add less.
  const m04BrowserCost = count => count ? 280 * MiB + (count - 1) * 180 * MiB : 0;
  const m07BrowserCost = count => count ? 300 * MiB + (count - 1) * 180 * MiB : 0;
  const httpNativeCostBytes = 4 * MiB; // bounded response buffer plus TLS overhead
  const dnsNativeCostBytes = MiB; // resolver/socket state outside old space
  const baseWorkloadBytes = extractorHeapBytes + nodeNativeReserveBytes +
    m04BrowserCost(1) + m07BrowserCost(1) + httpNativeCostBytes + dnsNativeCostBytes;
  if (workloadPoolBytes < baseWorkloadBytes) {
    return {
      feasible: false,
      reason: `Available workload memory (${Math.floor(Math.max(0, workloadPoolBytes) / MiB)} MiB) cannot cover the measured M07 heap (${extractorHeapMiB} MiB), native reserve, one browser per service and one HTTP/DNS worker (${Math.ceil(baseWorkloadBytes / MiB)} MiB required).`,
      detected,
      budgetsMiB: { uncoveredServicesReserve: Math.ceil(uncoveredServicesBytes / MiB),
        safetyHeadroom: Math.ceil(safetyHeadroomBytes / MiB), requiredWorkload: Math.ceil(baseWorkloadBytes / MiB) },
      env: {}
    };
  }
  let remainingBytes = workloadPoolBytes - baseWorkloadBytes;
  let detailConcurrency = 1;
  let extractorBrowserConcurrency = 1;
  let httpMax = 1;
  let dnsMax = 1;
  const cpuWorkerCap = Math.max(1, Math.floor(effectiveCpus * 6));
  // Add workers only when their incremental native cost fits. JS working sets
  // already live inside the reserved heap and are not charged again here.
  for (;;) {
    let added = false;
    for (const kind of ['http', 'dns']) {
      const count = kind === 'http' ? httpMax : dnsMax;
      if (count >= Math.min(48, cpuWorkerCap)) continue;
      const retainedIncrement = kind === 'http'
        ? (count >= 18 ? 20 * MiB : 0)
        : (count >= 20 ? 6 * MiB : 0);
      const heapIncrement = Math.ceil(retainedIncrement / 0.85);
      const cost = (kind === 'http' ? httpNativeCostBytes : dnsNativeCostBytes) +
        heapIncrement + Math.ceil(heapIncrement * 0.15);
      if (remainingBytes < cost) continue;
      if (kind === 'http') httpMax++;
      else dnsMax++;
      remainingBytes -= cost;
      extractorHeapBytes += heapIncrement;
      nodeNativeReserveBytes += Math.ceil(heapIncrement * 0.15);
      added = true;
    }
    if (!added) break;
  }
  while (remainingBytes >= 180 * MiB && extractorBrowserConcurrency < Math.min(4, Math.max(1, Math.floor(effectiveCpus / 2)))) {
    extractorBrowserConcurrency++; remainingBytes -= 180 * MiB;
  }
  while (remainingBytes >= 180 * MiB && detailConcurrency < Math.min(4, Math.max(1, Math.floor(effectiveCpus)))) {
    detailConcurrency++; remainingBytes -= 180 * MiB;
  }
  const httpMin = Math.min(httpMax, Math.max(1, Math.floor(httpMax * 0.2)));
  const dnsMin = Math.min(dnsMax, Math.max(1, Math.floor(dnsMax * 0.2)));
  const m04AllocatedBytes = m04BrowserCost(detailConcurrency);
  extractorHeapMiB = Math.ceil(extractorHeapBytes / MiB);
  const m07BrowserAllocatedBytes = m07BrowserCost(extractorBrowserConcurrency);
  const m07WorkersAllocatedBytes = httpMax * httpNativeCostBytes + dnsMax * dnsNativeCostBytes;
  const m07AllocatedBytes = extractorHeapBytes + nodeNativeReserveBytes + m07BrowserAllocatedBytes + m07WorkersAllocatedBytes;
  const m07EffectiveBudgetBytes = Math.max(0, workloadPoolBytes - m04AllocatedBytes);
  const domainConcurrency = Math.min(3, Math.max(1, Math.floor(httpMax / 6)));
  const extractionWorkerCapacity = httpMax;
  const minFreeMemoryRatio = effectiveMemoryBytes <= 4 * GiB ? 0.08 : (effectiveMemoryBytes <= 8 * GiB ? 0.06 : 0.05);
  const totalAllocatedBytes = fixedOverheadBytes +
    Math.max(0, m04AllocatedBytes - runningMapsBytes) +
    Math.max(0, m07AllocatedBytes - runningExtractorBytes);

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
    feasible: totalAllocatedBytes <= usableMemoryBytes,
    detected,
    budgetsMiB: {
      postgresReserve: Math.round(postgresReserveBytes / MiB),
      rabbitmqReserve: Math.round(rabbitmqReserveBytes / MiB),
      safetyHeadroom: Math.round(safetyHeadroomBytes / MiB),
      coreServicesMin: Math.round(coreServicesMinBytes / MiB),
      runningCoreServices: Math.round(coveredServicesBytes / MiB),
      runningMaps: Math.round(runningMapsBytes / MiB),
      runningExtractor: Math.round(runningExtractorBytes / MiB),
      uncoveredServicesReserve: Math.round(uncoveredServicesBytes / MiB),
      nodeHeap: extractorHeapMiB,
      nodeNativeReserve: Math.ceil(nodeNativeReserveBytes / MiB),
      workloadPool: Math.round(workloadPoolBytes / MiB),
      m04Allocated: Math.round(m04AllocatedBytes / MiB),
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
