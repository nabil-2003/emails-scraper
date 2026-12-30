'use strict';

class Semaphore {
  constructor(max) {
    this.max = Math.max(1, max);
    this.active = 0;
    this.queue = [];
  }

  get available() {
    return Math.max(0, this.max - this.active);
  }

  acquire() {
    if (this.active < this.max) {
      this.active += 1;
      return Promise.resolve(this.release.bind(this));
    }
    return new Promise((resolve) => {
      this.queue.push(() => {
        this.active += 1;
        resolve(this.release.bind(this));
      });
    });
  }

  tryAcquire() {
    if (this.active >= this.max) return null;
    this.active += 1;
    let released = false;
    return () => {
      if (released) return;
      released = true;
      this.release();
    };
  }

  release() {
    this.active = Math.max(0, this.active - 1);
    while (this.active < this.max && this.queue.length) {
      const next = this.queue.shift();
      next();
    }
  }

  setMax(max) {
    this.max = Math.max(1, max);
    while (this.active < this.max && this.queue.length) {
      const next = this.queue.shift();
      next();
    }
  }

  async run(fn) {
    const release = await this.acquire();
    try {
      return await fn();
    } finally {
      release();
    }
  }

  snapshot() {
    return { active: this.active, queued: this.queue.length, limit: this.max };
  }
}

class AdaptiveSemaphore {
  constructor({
    max,
    min = 1,
    adaptive = true,
    intervalMs = 5000,
    clock = () => Date.now(),
    loadProvider = defaultLoadProvider,
    logger = null,
    name = 'pool'
  }) {
    this.name = name;
    this.max = Math.max(1, max);
    this.min = Math.max(1, Math.min(min, this.max));
    this.adaptive = adaptive;
    this.intervalMs = intervalMs;
    this.clock = clock;
    this.loadProvider = loadProvider;
    this.logger = logger;
    this.semaphore = new Semaphore(this.max);
    this.lastAdjustAt = clock();
    this.windowStartedAt = clock();
    this.completed = 0;
    this.failures = 0;
    this.totalLatencyMs = 0;
    this.totalQueueWaitMs = 0;
    this.latencies = [];
    this.rateLimitErrors = 0;
    this.limit = this.max;
  }

  get active() {
    return this.semaphore.active;
  }

  get queued() {
    return this.semaphore.queue.length;
  }

  async run(fn) {
    const enqueuedAt = this.clock();
    const release = await this.semaphore.acquire();
    const executionStartedAt = this.clock();
    const queueWaitMs = Math.max(0, executionStartedAt - enqueuedAt);
    let failed = false;
    try {
      return await fn();
    } catch (error) {
      failed = true;
      throw error;
    } finally {
      release();
      const finishedAt = this.clock();
      const executionLatencyMs = Math.max(0, finishedAt - executionStartedAt);
      this.completed += 1;
      this.totalQueueWaitMs += queueWaitMs;
      this.totalLatencyMs += executionLatencyMs;
      this.latencies.push(executionLatencyMs);
      if (!this.adaptive && this.latencies.length > 256) this.latencies.shift();
      if (failed) this.failures += 1;
      this.maybeAdjust(finishedAt);
    }
  }

  noteRateLimited() {
    this.rateLimitErrors += 1;
  }

  medianLatencyMs() {
    if (!this.latencies.length) return 0;
    const sorted = this.latencies.slice().sort((a, b) => a - b);
    const mid = Math.floor(sorted.length / 2);
    return sorted.length % 2 === 1
      ? sorted[mid]
      : (sorted[mid - 1] + sorted[mid]) / 2;
  }

  maybeAdjust(now = this.clock()) {
    if (!this.adaptive) return;
    if (now - this.lastAdjustAt < this.intervalMs) return;
    const sample = this.completed;
    const load = this.loadProvider();
    const resourcePressure = load.cpuRatio > 0.9 || load.memoryRatio > 0.92 ||
      Number(load.heapRatio || 0) > 0.85 ||
      Boolean(load.activeSwapPressure) || Number(load.ioPressureSomeAvg10 || 0) > 60;
    // Pressure must reduce admission even when no request has completed yet.
    // Conversely, an idle pool must be able to regain capacity after GC.
    if (sample < 4 && !resourcePressure && !(sample === 0 && this.semaphore.max < this.max)) return;
    const failureRate = sample ? this.failures / sample : 0;
    const rateLimitRate = sample ? this.rateLimitErrors / sample : 0;
    const avgLatency = sample ? this.totalLatencyMs / sample : 0;
    const avgQueueWait = sample ? this.totalQueueWaitMs / sample : 0;
    const medianLatency = this.medianLatencyMs();
    const previousLimit = this.semaphore.max;
    let next = previousLimit;
    let reason = 'steady';

    const systemicFailures = failureRate > 0.25 || rateLimitRate > 0.25;
    const systemicLatency = medianLatency > load.latencyBudgetMs;

    if (resourcePressure || systemicFailures || systemicLatency) {
      next = Math.max(this.min, previousLimit - Math.max(1, Math.ceil(previousLimit * 0.15)));
      reason = resourcePressure
        ? 'resource_pressure'
        : (systemicFailures ? 'systemic_failures' : 'systemic_latency');
    } else if (load.cpuRatio < 0.7 && load.memoryRatio < 0.85 &&
               Number(load.heapRatio || 0) < 0.7 &&
               !load.activeSwapPressure && Number(load.ioPressureSomeAvg10 || 0) < 35 &&
               failureRate < 0.05 &&
               rateLimitRate <= 0.1 && medianLatency < load.latencyBudgetMs * 0.6) {
      next = Math.min(this.max, previousLimit + Math.max(1, Math.ceil(this.max * 0.1)));
      reason = this.queued > 0 ? 'healthy_backlog_recovery' : 'healthy_headroom';
    }
    if (next !== previousLimit) {
      this.semaphore.setMax(next);
      this.limit = next;
      this.logger?.info?.({
        pool: this.name,
        previousLimit,
        limit: next,
        reason,
        sample,
        queued: this.queued,
        active: this.active,
        failureRate,
        rateLimitRate,
        rateLimitErrors: this.rateLimitErrors,
        avgLatencyMs: Math.round(avgLatency),
        medianLatencyMs: Math.round(medianLatency),
        avgQueueWaitMs: Math.round(avgQueueWait),
        load
      }, 'Adjusted concurrency');
    }
    this.lastAdjustAt = now;
    this.windowStartedAt = now;
    this.completed = 0;
    this.failures = 0;
    this.totalLatencyMs = 0;
    this.totalQueueWaitMs = 0;
    this.latencies = [];
    this.rateLimitErrors = 0;
  }

  snapshot() {
    return {
      name: this.name,
      max: this.max,
      min: this.min,
      limit: this.semaphore.max,
      active: this.semaphore.active,
      queued: this.semaphore.queue.length,
      adaptive: this.adaptive,
      completed: this.completed,
      failures: this.failures,
      avgLatencyMs: this.completed ? Math.round(this.totalLatencyMs / this.completed) : 0,
      medianLatencyMs: Math.round(this.medianLatencyMs()),
      avgQueueWaitMs: this.completed ? Math.round(this.totalQueueWaitMs / this.completed) : 0,
      rateLimitErrors: this.rateLimitErrors
    };
  }
}

let prevCpuStat = null;
let prevVmSwap = null;

function readProcFile(filePath) {
  try {
    return require('node:fs').readFileSync(filePath, 'utf8');
  } catch {
    return null;
  }
}

function sampleCpuUtilization() {
  const text = readProcFile('/proc/stat');
  if (!text) return null;
  const line = text.split('\n').find((l) => l.startsWith('cpu '));
  if (!line) return null;
  const parts = line.trim().split(/\s+/).slice(1).map(Number);
  if (parts.length < 5 || parts.some((n) => !Number.isFinite(n))) return null;
  const idle = (parts[3] || 0) + (parts[4] || 0); // idle + iowait
  const total = parts.reduce((sum, n) => sum + n, 0);
  if (!prevCpuStat) {
    prevCpuStat = { idle, total };
    return 0;
  }
  const totalDelta = total - prevCpuStat.total;
  const idleDelta = idle - prevCpuStat.idle;
  prevCpuStat = { idle, total };
  if (totalDelta <= 0) return 0;
  return Math.min(1, Math.max(0, 1 - idleDelta / totalDelta));
}

function sampleActiveSwap() {
  const text = readProcFile('/proc/vmstat');
  if (!text) return false;
  let pswpin = 0;
  let pswpout = 0;
  for (const line of text.split('\n')) {
    if (line.startsWith('pswpin ')) pswpin = Number(line.split(/\s+/)[1]) || 0;
    else if (line.startsWith('pswpout ')) pswpout = Number(line.split(/\s+/)[1]) || 0;
  }
  if (!prevVmSwap) {
    prevVmSwap = { pswpin, pswpout };
    return false;
  }
  const delta = (pswpin - prevVmSwap.pswpin) + (pswpout - prevVmSwap.pswpout);
  prevVmSwap = { pswpin, pswpout };
  return delta > 256;
}

function samplePsiSomeAvg10(resource) {
  const text = readProcFile(`/proc/pressure/${resource}`);
  if (!text) return 0;
  const line = text.split('\n').find((l) => l.startsWith('some '));
  const match = line && line.match(/avg10=([0-9.]+)/);
  return match ? Number(match[1]) : 0;
}

function defaultLoadProvider() {
  const os = require('node:os');
  const v8 = require('node:v8');
  const totalMem = os.totalmem();
  const freeMem = os.freemem();
  let memoryRatio = totalMem > 0 ? (totalMem - freeMem) / totalMem : 0;

  const meminfo = readProcFile('/proc/meminfo');
  if (meminfo) {
    const totalMatch = meminfo.match(/^MemTotal:\s+(\d+)\s*kB$/m);
    const availMatch = meminfo.match(/^MemAvailable:\s+(\d+)\s*kB$/m);
    if (totalMatch && availMatch && Number(totalMatch[1]) > 0) {
      memoryRatio = Math.min(1, Math.max(0, 1 - Number(availMatch[1]) / Number(totalMatch[1])));
    }
  }
  const cgroupMax = readProcFile('/sys/fs/cgroup/memory.max')?.trim();
  const cgroupCur = readProcFile('/sys/fs/cgroup/memory.current')?.trim();
  if (cgroupMax && cgroupMax !== 'max' && Number(cgroupMax) > 0 && Number(cgroupCur) >= 0) {
    memoryRatio = Math.max(memoryRatio, Math.min(1, Number(cgroupCur) / Number(cgroupMax)));
  }

  // Use actual /proc/stat CPU counter deltas (never normalized loadavg).
  const cpuRatio = sampleCpuUtilization();
  const activeSwapPressure = sampleActiveSwap();
  const ioPressureSomeAvg10 = samplePsiSomeAvg10('io');
  const processMemory = process.memoryUsage();
  const heapLimit = v8.getHeapStatistics().heap_size_limit;
  return {
    cpuRatio: cpuRatio === null ? 0 : cpuRatio,
    memoryRatio,
    heapRatio: heapLimit > 0 ? processMemory.heapUsed / heapLimit : 0,
    heapUsedBytes: processMemory.heapUsed,
    heapLimitBytes: heapLimit,
    rssBytes: processMemory.rss,
    externalBytes: processMemory.external,
    activeSwapPressure,
    ioPressureSomeAvg10,
    latencyBudgetMs: 10000
  };
}

class DomainScheduler {
  constructor({ maxConcurrentPerDomain = 2, minDelayMs = 150, rateLimitBackoffMs = 5000, clock = () => Date.now() } = {}) {
    this.maxConcurrentPerDomain = Math.max(1, maxConcurrentPerDomain);
    this.minDelayMs = Math.max(0, minDelayMs);
    this.rateLimitBackoffMs = Math.max(0, rateLimitBackoffMs);
    this.clock = clock;
    this.domains = new Map();
    this.rateLimited = 0;
    this.accesses = 0;
  }

  state(hostname) {
    if (++this.accesses % 256 === 0) this.prune();
    let state = this.domains.get(hostname);
    if (!state) {
      state = { active: 0, nextAllowedAt: 0, backoffLevel: 0, lastUsedAt: this.clock() };
      this.domains.set(hostname, state);
    }
    state.lastUsedAt = this.clock();
    return state;
  }

  prune() {
    const now = this.clock();
    for (const [host, state] of this.domains) {
      if (state.active === 0 && state.nextAllowedAt <= now &&
          now - state.lastUsedAt > 60000) this.domains.delete(host);
    }
  }

  tryAcquire(hostname) {
    const key = String(hostname || '').toLowerCase();
    const state = this.state(key);
    const now = this.clock();
    if (state.active >= this.maxConcurrentPerDomain || now < state.nextAllowedAt) return null;
    state.active += 1;
    state.nextAllowedAt = now + this.minDelayMs;
    let released = false;
    return () => {
      if (released) return;
      released = true;
      state.active = Math.max(0, state.active - 1);
    };
  }

  delayMs(hostname) {
    const state = this.domains.get(String(hostname || '').toLowerCase());
    if (!state) return 0;
    return Math.max(0, state.nextAllowedAt - this.clock());
  }

  async acquire(hostname, { shouldStop = () => false, pollMs = 50, signal = null } = {}) {
    const key = String(hostname || '').toLowerCase();
    while (true) {
      if (shouldStop() || signal?.aborted) return null;
      const release = this.tryAcquire(key);
      if (release) return release;
      const state = this.state(key);
      const now = this.clock();
      await new Promise((resolve) => {
        const finish = () => {
          clearTimeout(timer);
          signal?.removeEventListener('abort', finish);
          resolve();
        };
        const timer = setTimeout(finish, Math.min(pollMs, Math.max(10, state.nextAllowedAt - now || pollMs)));
        signal?.addEventListener('abort', finish, { once: true });
      });
    }
  }

  recordRateLimit(hostname, retryAfterMs = null) {
    const key = String(hostname || '').toLowerCase();
    const state = this.state(key);
    state.backoffLevel = Math.min(8, state.backoffLevel + 1);
    const delay = retryAfterMs && retryAfterMs > 0
      ? retryAfterMs
      : Math.min(300000, this.rateLimitBackoffMs * (2 ** (state.backoffLevel - 1)));
    state.nextAllowedAt = Math.max(state.nextAllowedAt, this.clock() + delay);
    this.rateLimited += 1;
    return delay;
  }

  recordSuccess(hostname) {
    const state = this.domains.get(String(hostname || '').toLowerCase());
    if (state) state.backoffLevel = 0;
  }

  snapshot() {
    let active = 0;
    let delayed = 0;
    const now = this.clock();
    for (const state of this.domains.values()) {
      active += state.active;
      if (state.nextAllowedAt > now) delayed += 1;
    }
    return {
      domains: this.domains.size,
      active,
      delayed,
      rateLimited: this.rateLimited,
      maxConcurrentPerDomain: this.maxConcurrentPerDomain,
      minDelayMs: this.minDelayMs
    };
  }
}

class BoundedQueue {
  constructor(maxSize = 100) {
    this.maxSize = Math.max(1, maxSize);
    this.items = [];
  }

  push(item) {
    if (this.items.length >= this.maxSize) return false;
    this.items.push(item);
    return true;
  }

  shift() {
    return this.items.shift();
  }

  get length() {
    return this.items.length;
  }
}

module.exports = {
  Semaphore,
  AdaptiveSemaphore,
  DomainScheduler,
  BoundedQueue,
  defaultLoadProvider
};
