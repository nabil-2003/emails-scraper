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
    const started = this.clock();
    const release = await this.semaphore.acquire();
    let failed = false;
    try {
      return await fn();
    } catch (error) {
      failed = true;
      throw error;
    } finally {
      release();
      const now = this.clock();
      this.completed += 1;
      this.totalLatencyMs += Math.max(0, now - started);
      if (failed) this.failures += 1;
      if (this.lastErrorRateLimited) this.rateLimitErrors += 1;
      this.lastErrorRateLimited = false;
      this.maybeAdjust(now);
    }
  }

  noteRateLimited() {
    this.lastErrorRateLimited = true;
  }

  maybeAdjust(now = this.clock()) {
    if (!this.adaptive) return;
    if (now - this.lastAdjustAt < this.intervalMs) return;
    const elapsed = Math.max(1, now - this.windowStartedAt);
    const sample = this.completed;
    if (sample < 4) return;
    const failureRate = this.failures / sample;
    const avgLatency = this.totalLatencyMs / sample;
    const load = this.loadProvider();
    let next = this.semaphore.max;
    const unhealthy = load.cpuRatio > 0.9 || load.memoryRatio > 0.92 ||
      failureRate > 0.25 || this.rateLimitErrors > 0 || avgLatency > load.latencyBudgetMs;
    if (unhealthy) {
      next = Math.max(this.min, this.semaphore.max - Math.max(1, Math.ceil(this.semaphore.max * 0.15)));
    } else if (load.cpuRatio < 0.7 && load.memoryRatio < 0.85 && failureRate < 0.05 &&
               avgLatency < load.latencyBudgetMs * 0.6) {
      next = Math.min(this.max, this.semaphore.max + Math.max(1, Math.ceil(this.max * 0.1)));
    }
    if (next !== this.semaphore.max) {
      this.semaphore.setMax(next);
      this.limit = next;
      this.logger?.info?.({ pool: this.name, limit: next, failureRate, avgLatency, load }, 'Adjusted concurrency');
    }
    this.lastAdjustAt = now;
    this.windowStartedAt = now;
    this.completed = 0;
    this.failures = 0;
    this.totalLatencyMs = 0;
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
      avgLatencyMs: this.completed ? Math.round(this.totalLatencyMs / this.completed) : 0
    };
  }
}

function defaultLoadProvider() {
  const os = require('node:os');
  const cpuCount = Math.max(1, os.cpus().length);
  const load1 = os.loadavg()[0] / cpuCount;
  const totalMem = os.totalmem();
  const freeMem = os.freemem();
  const memoryRatio = totalMem > 0 ? (totalMem - freeMem) / totalMem : 0;
  return { cpuRatio: Math.min(1, Math.max(0, load1)), memoryRatio, latencyBudgetMs: 10000 };
}

class DomainScheduler {
  constructor({ maxConcurrentPerDomain = 2, minDelayMs = 150, rateLimitBackoffMs = 5000, clock = () => Date.now() } = {}) {
    this.maxConcurrentPerDomain = Math.max(1, maxConcurrentPerDomain);
    this.minDelayMs = Math.max(0, minDelayMs);
    this.rateLimitBackoffMs = Math.max(0, rateLimitBackoffMs);
    this.clock = clock;
    this.domains = new Map();
    this.rateLimited = 0;
  }

  state(hostname) {
    let state = this.domains.get(hostname);
    if (!state) {
      state = { active: 0, nextAllowedAt: 0, backoffLevel: 0 };
      this.domains.set(hostname, state);
    }
    return state;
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
        const timer = setTimeout(resolve, Math.min(pollMs, Math.max(10, state.nextAllowedAt - now || pollMs)));
        const finish = () => {
          clearTimeout(timer);
          resolve();
        };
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
