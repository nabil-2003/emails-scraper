'use strict';

const { replenishWebsites, FairWebsiteSlots } = require('./website-workers');
const { socialProfileScope, socialPageInScope } = require('./social-scope');
const { isUnicodeDataError } = require('./unicode');
const { randomUUID, createHash } = require('node:crypto');
const { SsrfGuard } = require('./security');
const { HttpFetcher } = require('./fetcher');
const { BrowserManager } = require('./browser');
const { DnsValidator } = require('./dns');
const { DohResolver } = require('./doh-resolver');
const { AdaptiveSemaphore, Semaphore, DomainScheduler, defaultLoadProvider } = require('./concurrency');
const { extractPage, needsBrowserFallback } = require('./extract');
const { classifyPage } = require('./discovery');
const {
  normalizePageUrl,
  normalizeCity,
  normalizeCountryCode
} = require('./normalize');
const {
  computeAssociation,
  computeEmailQuality,
  METHOD_SCORES,
  associationStatusRank
} = require('./ranking');
const { jobToJson } = require('./repository');

const TERMINAL_PAGE_STATUSES = new Set(['completed', 'failed', 'skipped']);

function sleep(ms, signal = null) {
  if (ms <= 0) return Promise.resolve();
  return new Promise((resolve) => {
    let timer;
    const finish = () => {
      clearTimeout(timer);
      signal?.removeEventListener('abort', finish);
      resolve();
    };
    timer = setTimeout(finish, ms);
    timer.unref?.();
    if (signal) {
      if (signal.aborted) {
        finish();
        return;
      }
      signal.addEventListener('abort', finish, { once: true });
    }
  });
}

function bestOccurrence(occurrences) {
  return [...occurrences].sort((a, b) => {
    const methodDiff = (METHOD_SCORES[b.extractionMethod] ?? 0) - (METHOD_SCORES[a.extractionMethod] ?? 0);
    if (methodDiff !== 0) return methodDiff;
    return a.extractionMethod.localeCompare(b.extractionMethod);
  })[0];
}

function pickSourceUrl(pageTask) {
  return pageTask.url || pageTask.normalized_url;
}

class ExtractionService {
  constructor({
    repository,
    config,
    guard = null,
    fetcher = null,
    browserManager = null,
    dnsValidator = null,
    logger = null,
    clock = () => Date.now(),
    maxConcurrentJobs = null,
    loadProvider = defaultLoadProvider
  }) {
    this.repository = repository;
    this.config = config;
    this.logger = logger;
    this.clock = clock;
    this.dnsResolver = new DohResolver({ config, clock });
    this.guard = guard || new SsrfGuard({ resolve: this.dnsResolver.lookup.bind(this.dnsResolver), allowPrivateNetwork: config.allowPrivateNetwork });
    this.fetcher = fetcher || new HttpFetcher({ config, guard: this.guard });
    this.ownsFetcher = !fetcher;
    this.browserManager = browserManager || new BrowserManager({ config, guard: this.guard, logger });
    this.ownsBrowser = !browserManager;
    this.dnsValidator = dnsValidator || new DnsValidator({ repository, config, resolver: this.dnsResolver, logger, clock });
    this.httpPool = new AdaptiveSemaphore({
      max: config.httpConcurrency,
      min: config.httpMinConcurrency,
      adaptive: config.adaptiveConcurrency,
      intervalMs: config.adaptiveIntervalMs,
      logger,
      name: 'http'
    });
    this.browserPool = new Semaphore(config.browserConcurrency);
    this.domainScheduler = new DomainScheduler({
      maxConcurrentPerDomain: config.domainConcurrency,
      minDelayMs: config.domainMinDelayMs,
      rateLimitBackoffMs: config.domainRateLimitBackoffMs,
      clock
    });
    this.websiteConcurrency = Math.max(1, config.httpConcurrency);
    this.websiteSlots = new FairWebsiteSlots(this.websiteConcurrency);
    this.jobLoops = new Map();
    this.jobControls = new Map();
    this.maxConcurrentJobs = Math.max(1, maxConcurrentJobs || Math.min(
      config.httpConcurrency, config.dnsConcurrency, config.databasePoolSize || 10));
    this.loadProvider = loadProvider;
    this.memoryPaused = false;
    this.dispatching = false;
    this.leaseSeconds = 120;
    this.started = false;
    this.stopping = false;
    this.cacheCompactionInFlight = null;
    this.stats = {
      jobsStarted: 0,
      jobsCompleted: 0,
      jobsFailed: 0,
      pagesFetchedHttp: 0,
      pagesFetchedBrowser: 0,
      cacheHits: 0,
      cooperativeYields: 0,
      socialPagesSkipped: 0
    };
  }

  getControl(jobId) {
    let control = this.jobControls.get(jobId);
    if (!control) {
      control = {
        paused: false,
        abort: new AbortController(),
        startedAt: this.clock(),
        refresh: false
      };
      this.jobControls.set(jobId, control);
    }
    return control;
  }

  getPoolSnapshots() {
    return {
      http: this.httpPool.snapshot(),
      browser: this.browserPool.snapshot(),
      dns: this.dnsValidator.snapshot(),
      doh: { ...this.dnsResolver.metrics, byType: { ...this.dnsResolver.metrics.byType } },
      domains: this.domainScheduler.snapshot(),
      activeJobs: this.jobLoops.size,
      jobCapacity: this.maxConcurrentJobs,
      memoryPaused: this.memoryPaused
    };
  }

  shouldAdmitWork() {
    if (!this.loadProvider) return true;
    const load = this.loadProvider();
    const pressure = Number(load.heapRatio || 0) >= 0.8 || Number(load.memoryRatio || 0) >= 0.9 ||
      Boolean(load.activeSwapPressure);
    const recovered = Number(load.heapRatio || 0) < 0.7 && Number(load.memoryRatio || 0) < 0.85 &&
      !load.activeSwapPressure;
    if (this.memoryPaused ? recovered : pressure) {
      this.memoryPaused = !this.memoryPaused;
      this.logger?.info?.({ memoryPaused: this.memoryPaused, heapRatio: load.heapRatio,
        memoryRatio: load.memoryRatio, rssBytes: load.rssBytes, externalBytes: load.externalBytes },
      'Extractor memory admission changed');
    }
    return !this.memoryPaused;
  }

  async dispatchJobs() {
    if (!this.started || this.stopping || this.dispatching || !this.repository.listRunnableJobIds) return;
    this.dispatching = true;
    try {
      this.httpPool.maybeAdjust();
      this.dnsValidator.pool?.maybeAdjust?.();
      if (!this.shouldAdmitWork()) return;
      const available = Math.max(0, this.maxConcurrentJobs - this.jobLoops.size);
      const ids = await this.repository.listRunnableJobIds(Math.max(1, available), [...this.jobLoops.keys()]);
      if (!available && ids.length) {
        const oldest = [...this.jobControls.values()].sort((a, b) => a.startedAt - b.startedAt)[0];
        if (oldest && this.clock() - oldest.startedAt >= 1000) oldest.yieldRequested = true;
        return;
      }
      for (const id of ids.slice(0, available)) this.scheduleJob(id);
    } catch (error) {
      this.logger?.warn?.({ err: error }, 'Extraction job dispatch failed');
    } finally {
      this.dispatching = false;
    }
  }

  async start() {
    if (this.started) return { recoveredJobs: [] };
    this.started = true;
    this.stopping = false;
    let recovered;
    try {
      recovered = await this.repository.recoverJobs({ force: true, limit: this.maxConcurrentJobs });
    } catch (error) {
      this.started = false;
      throw error;
    }
    this.recoveryTimer = setInterval(() => {
      this.domainScheduler.prune();
      this.dnsResolver.prune();
      Promise.resolve().then(() => this.repository.reclaimExpiredRunningTasks?.()).catch((error) => {
        this.logger?.warn?.({ err: error }, 'Expired lease recovery failed');
      });
    }, 5000);
    this.recoveryTimer.unref?.();
    const compactCache = () => {
      if (this.cacheCompactionInFlight || !this.repository.compactParsedCacheHtmlBatch) return;
      this.cacheCompactionInFlight = this.repository.compactParsedCacheHtmlBatch(
        this.config.cacheCompactBatchSize || 50
      ).then((rows) => {
        if (rows) this.logger?.info?.({ rows, component: 'crawl_cache_compaction' },
          'Removed redundant cached HTML');
      }).catch((error) => {
        this.logger?.warn?.({ err: error }, 'Crawl cache compaction failed');
      }).finally(() => { this.cacheCompactionInFlight = null; });
    };
    this.cacheCompactionTimer = setInterval(compactCache, this.config.cacheCompactIntervalMs || 30000);
    this.cacheCompactionTimer.unref?.();
    compactCache();
    this.dispatchTimer = setInterval(() => { void this.dispatchJobs(); }, 1000);
    this.dispatchTimer.unref?.();
    await this.dispatchJobs();
    return { recoveredJobs: recovered };
  }

  async stop({ closeResources = true } = {}) {
    this.started = false;
    this.stopping = true;
    if (this.recoveryTimer) clearInterval(this.recoveryTimer);
    if (this.cacheCompactionTimer) clearInterval(this.cacheCompactionTimer);
    if (this.dispatchTimer) clearInterval(this.dispatchTimer);
    for (const control of this.jobControls.values()) {
      control.abort.abort();
    }
    const pending = [...this.jobLoops.values()];
    await Promise.allSettled(pending);
    if (this.cacheCompactionInFlight) await this.cacheCompactionInFlight;
    this.jobLoops.clear();
    this.jobControls.clear();
    this.domainScheduler.domains.clear();
    this.dnsValidator.inFlight?.clear?.();
    if (closeResources) {
      if (this.ownsBrowser && this.browserManager?.close) {
        await this.browserManager.close().catch(() => {});
      }
      if (this.ownsFetcher && this.fetcher?.close) {
        await this.fetcher.close().catch(() => {});
      }
      if (this.dnsResolver?.close) await this.dnsResolver.close().catch(() => {});
    }
  }

  async waitForIdle(timeoutMs = 0) {
    if (!this.jobLoops.size) return true;
    const pending = Promise.allSettled([...this.jobLoops.values()]);
    if (!timeoutMs) {
      await pending;
      return true;
    }
    let timer;
    const timeout = new Promise((resolve) => {
      timer = setTimeout(() => resolve(false), timeoutMs);
      timer.unref?.();
    });
    const result = await Promise.race([pending.then(() => true), timeout]);
    clearTimeout(timer);
    return result;
  }

  async waitForJob(jobId, timeoutMs = 0) {
    const loop = this.jobLoops.get(jobId);
    if (!loop) return true;
    if (!timeoutMs) {
      await loop.catch(() => {});
      return true;
    }
    let timer;
    const timeout = new Promise((resolve) => {
      timer = setTimeout(() => resolve(false), timeoutMs);
      timer.unref?.();
    });
    const result = await Promise.race([loop.catch(() => {}).then(() => true), timeout]);
    clearTimeout(timer);
    return result;
  }

  normalizeFilters(filters = {}) {
    const normalized = {};
    if (filters.country) normalized.country = normalizeCountryCode(filters.country);
    if (filters.city) normalized.city = String(filters.city).trim();
    if (filters.businessId) normalized.businessId = filters.businessId;
    if (filters.businessIds !== undefined) {
      if (!Array.isArray(filters.businessIds) || !filters.businessIds.length ||
          filters.businessIds.some(id => typeof id !== 'string' || !/^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(id))) {
        throw new Error('businessIds must be a nonempty array of UUIDs');
      }
      normalized.businessIds = [...new Set(filters.businessIds.map(id => id.toLowerCase()))].sort();
    }
    if (filters.websiteId) normalized.websiteId = filters.websiteId;
    if (filters.sourceSessionId) normalized.sourceSessionId = filters.sourceSessionId;
    if (filters.planId) normalized.planId = filters.planId;
    if (filters.domain) normalized.domain = String(filters.domain).trim().toLowerCase();
    if (filters.includeSocial !== undefined) normalized.includeSocial = Boolean(filters.includeSocial);
    if (filters.refresh !== undefined) normalized.refresh = Boolean(filters.refresh);
    return normalized;
  }

  async createJob({ mode = 'incremental', idempotencyKey = null, batchSize = null, filters = {} } = {}) {
    const resolvedMode = mode === 'backfill' ? 'backfill' : 'incremental';
    const normalizedFilters = this.normalizeFilters(filters);
    const resolvedBatchSize = Number.isInteger(batchSize) && batchSize > 0
      ? Math.min(10000, batchSize)
      : this.config.defaultBatchSize;
    const result = await this.repository.createJob({
      jobId: randomUUID(),
      idempotencyKey: idempotencyKey || null,
      mode: resolvedMode,
      filters: normalizedFilters,
      batchSize: resolvedBatchSize,
      maxAttempts: this.config.maxAttempts
    });
    if (result.created && this.started) this.scheduleJob(result.job.job_id);
    return result;
  }

  scheduleJob(jobId) {
    if (this.jobLoops.has(jobId)) return this.jobLoops.get(jobId);
    if (!this.started || this.stopping || this.jobLoops.size >= this.maxConcurrentJobs ||
        !this.shouldAdmitWork()) {
      if (this.started) void this.dispatchJobs();
      return null;
    }
    const loop = this.runJob(jobId)
      .catch((error) => {
        this.logger?.error?.({ jobId, err: error }, 'Extraction job loop crashed');
      })
      .finally(() => {
        this.jobLoops.delete(jobId);
        if (this.started) void this.dispatchJobs();
      });
    this.jobLoops.set(jobId, loop);
    return loop;
  }

  async createWebsiteDnsRetryJob(sourceJobId) {
    const result = await this.repository.createWebsiteDnsRetryJob(
      sourceJobId, randomUUID(), `m07-dns-retry:${sourceJobId}`, this.config.maxAttempts
    );
    if (this.started && result.created) this.scheduleJob(result.job.job_id);
    return result;
  }

  async getJobStatus(jobId) {
    const job = await this.repository.getJob(jobId);
    if (!job) return null;
    const liveMetrics = await this.repository.getJobLiveMetrics(jobId);
    Object.assign(liveMetrics, this.workerMetrics(jobId, liveMetrics, job.started_at));
    const requestedIds = job.filters?.businessIds || (job.filters?.businessId ? [job.filters.businessId] : []);
    liveMetrics.settledBusinessIds = await this.repository.listSettledBusinessIds(jobId, requestedIds);
    return {
      ...jobToJson(job),
      liveMetrics,
      pools: this.getPoolSnapshots(),
      workerId: this.config.workerId,
      algorithmVersion: this.config.algorithmVersion
    };
  }

  async pauseJob(jobId) {
    const paused = await this.repository.pauseJob(jobId);
    if (!paused) return null;
    const control = this.jobControls.get(jobId);
    if (control) {
      control.paused = true;
      control.abort.abort();
    }
    return paused;
  }

  async resumeJob(jobId) {
    // Never replace an aborted control while its old tasks still own slots.
    const previous = this.jobLoops.get(jobId);
    if (previous && this.jobControls.get(jobId)?.abort.signal.aborted) await previous;
    const resumed = await this.repository.resumeJob(jobId);
    if (!resumed) return null;
    const control = this.jobControls.get(jobId);
    if (control) {
      control.paused = false;
      control.abort = new AbortController();
    }
    if (this.started) this.scheduleJob(jobId);
    return resumed;
  }

  async runJob(jobId) {
    const control = this.getControl(jobId);
    control.paused = false;
    control.abort = new AbortController();
    control.startedAt = this.clock();
    control.yieldRequested = false;
    control.activeWebsiteWorkers = 0;
    try {
      while (!this.stopping) {
        const job = await this.repository.markJobRunning(jobId);
        if (!job) return;
        control.refresh = Boolean(job.filters?.refresh);
        this.stats.jobsStarted += 1;
        this.logger?.info?.({ jobId, mode: job.mode, filters: job.filters }, 'Extraction job started');
        await this.processJob(job, control);
        if (control.yieldRequested && !control.paused && !this.stopping) {
          this.logger?.info?.({ jobId }, 'Extraction job yielded its in-memory slot');
          return;
        }
        const after = await this.repository.getJob(jobId);
        if (!after) return;
        if (after.status === 'paused' || control.paused) return;
        if (this.stopping) return;
        if (after.status !== 'running') return;
        const counts = await this.repository.getJobTaskCounts(jobId);
        const active = (counts.websites_pending || 0) + (counts.websites_running || 0) +
          (counts.websites_deferred || 0);
        if (active > 0) {
          const waitMs = this.nextWaitMs(counts);
          await sleep(waitMs, control.abort.signal);
          if (control.paused || this.stopping) return;
          continue;
        }
        const finalized = await this.finalizeJob(jobId, control);
        if (finalized) {
          this.stats.jobsCompleted += 1;
          this.logger?.info?.({ jobId, metrics: finalized.metrics }, 'Extraction job completed');
        }
        return;
      }
    } catch (error) {
      this.stats.jobsFailed += 1;
      this.logger?.error?.({ jobId, err: error }, 'Extraction job failed');
      await this.repository.updateJobStatus(jobId, 'failed', {
        error: { message: error.message, stack: error.stack?.slice(0, 2000) }
      }).catch(() => {});
    } finally {
      control.paused = false;
      this.jobControls.delete(jobId);
    }
  }

  nextWaitMs(counts) {
    const now = this.clock();
    const candidates = [];
    if (counts.next_website_attempt_at) {
      candidates.push(new Date(counts.next_website_attempt_at).getTime() - now);
    }
    if (counts.next_page_attempt_at) {
      candidates.push(new Date(counts.next_page_attempt_at).getTime() - now);
    }
    if (!candidates.length) return 200;
    const min = Math.min(...candidates);
    return Math.max(50, Math.min(1000, min > 0 ? min : 50));
  }

  async processJob(job, control) {
    const jobId = job.job_id;
    let crawling = true;
    let validationError;
    const stopped = () => control.paused || control.abort.signal.aborted ||
      control.yieldRequested || this.stopping;
    // Observations and validation state live in PostgreSQL. After a crash this
    // loop picks up pending/due emails even if no website remains to crawl.
    const validation = (async () => {
      while (crawling && !stopped()) {
        await this.validateJobEmails(jobId, control);
        await sleep(200, control.abort.signal);
      }
    })().catch(error => { validationError = error; });
    try {
      await replenishWebsites({
        capacity: this.websiteConcurrency,
        shouldStop: () => !crawling || stopped() || Boolean(validationError),
        claim: async slots => {
          if (!slots || stopped()) return [];
          const current = await this.repository.getJob(jobId);
          if (!current || current.status !== 'running') { crawling = false; return []; }
          await this.repository.reclaimExpiredTasks(jobId);
          if (stopped()) return [];
          return this.repository.claimWebsiteTasks(jobId, slots, this.config.workerId, this.leaseSeconds);
        },
        acquireSlot: async () => {
          if (stopped() || !this.shouldAdmitWork() ||
              !(await this.repository.countEligibleWebsiteTasks(jobId))) return null;
          return this.websiteSlots.acquire(jobId, control.abort.signal);
        },
        process: async task => {
          await this.processWebsiteTask(job, task, control);
          control.completedWebsiteWorkers = (control.completedWebsiteWorkers || 0) + 1;
          await this.persistJobProgress(jobId, control);
        },
        onActive: count => { control.activeWebsiteWorkers = count; },
        idle: async () => {
          if (!crawling || stopped()) return false;
          const counts = await this.repository.getJobTaskCounts(jobId);
          if (!(Number(counts.websites_pending || 0) + Number(counts.websites_running || 0) +
              Number(counts.websites_deferred || 0))) return false;
          await sleep(this.nextWaitMs(counts), control.abort.signal);
          return true;
        }
      });
    } finally {
      crawling = false;
      await validation;
    }
    if (validationError) throw validationError;
  }

  workerMetrics(jobId, live, persistedStart = null) {
    const control = this.jobControls.get(jobId);
    const active = control?.activeWebsiteWorkers || 0;
    const elapsed = Math.max(1, this.clock() - new Date(persistedStart || control?.startedAt || this.clock()).getTime());
    return { activeWebsiteWorkers: active, availableWebsiteSlots: this.websiteSlots.available,
      websiteWorkerCapacity: this.websiteConcurrency, activeValidations: control?.activeValidations || 0,
      pendingWebsiteTasks: Number(live.websites_pending || 0), deferredWebsiteTasks: Number(live.websites_deferred || 0),
      websitesPerMinute: (Number(live.websites_completed || 0) + Number(live.websites_failed || 0) +
        Number(live.websites_skipped || 0)) * 60000 / elapsed,
      cooperativeYields: this.stats.cooperativeYields,
      socialPagesSkipped: this.stats.socialPagesSkipped };
  }

  async persistJobProgress(jobId, control) {
    try {
      const live = await this.repository.getJobLiveMetrics(jobId);
      const metrics = {
        ...live,
        ...this.workerMetrics(jobId, live),
        durationMs: this.clock() - control.startedAt,
        algorithmVersion: this.config.algorithmVersion,
        pools: this.getPoolSnapshots()
      };
      await this.repository.updateJobProgress(jobId, {
        lastUpdatedAt: new Date(this.clock()).toISOString(),
        websitesProcessed: (live.websites_completed || 0) + (live.websites_failed || 0) +
          (live.websites_deferred || 0) + (live.websites_skipped || 0)
      }, metrics);
    } catch (error) {
      this.logger?.warn?.({ jobId, err: error }, 'Failed to persist job progress');
    }
  }

  acceptDiscoveredLink(websiteTask, link) {
    if (!link?.url) return false;
    const scope = socialProfileScope(websiteTask?.normalized_url);
    if (!scope) return true;
    return socialPageInScope(scope, link.url);
  }

  async otherWebsitesWaiting(jobId, taskId) {
    try {
      return (await this.repository.countEligibleWebsiteTasks(jobId, taskId)) > 0;
    } catch (error) {
      this.logger?.warn?.({ jobId, taskId, err: error }, 'Fair-share eligibility check failed');
      return false;
    }
  }

  async skipOutsideSocialProfile(job, task) {
    const scope = socialProfileScope(task.normalized_url);
    if (!scope) return 0;
    let skipped = 0;
    let cursor = null;
    for (;;) {
      const open = await this.repository.listOpenPageTasks(task.task_id, { afterId: cursor, limit: 250 });
      if (!open.length) break;
      const outside = open.filter((page) => !socialPageInScope(scope, page.normalized_url));
      if (outside.length) skipped += await this.repository.skipPageTasks(
        outside.map((page) => page.page_task_id), 'outside_social_profile');
      cursor = open[open.length - 1].page_task_id;
      if (open.length < 250) break;
    }
    if (!skipped) return 0;
    this.stats.socialPagesSkipped += skipped;
    await this.repository.updateWebsiteTaskProgress(task.task_id, {
      checkpoint: {
        ...(task.checkpoint || {}),
        socialScopeSkipped: skipped,
        socialProfileUrl: task.normalized_url
      },
      workerId: this.config.workerId,
      leaseGeneration: task.lease_generation
    }).catch(() => {});
    await this.repository.recordAnomaly(job.job_id, 'social_scope_skipped', {
      skipped,
      profileUrl: task.normalized_url,
      registeredDomain: scope.registeredDomain
    }, {
      websiteId: task.website_id,
      websiteTaskId: task.task_id
    }).catch(() => {});
    return skipped;
  }

  async enqueueDiscoveredLinks(job, websiteTask, pageTask, links) {
    let discoveredCount = 0;
    for (const link of links || []) {
      if (!this.acceptDiscoveredLink(websiteTask, link)) continue;
      const created = await this.repository.createPageTask({
        jobId: job.job_id,
        websiteTaskId: websiteTask.task_id,
        websiteId: websiteTask.website_id,
        url: link.url,
        normalizedUrl: link.url,
        parentUrl: pageTask.normalized_url,
        depth: pageTask.depth + 1,
        priority: link.priority,
        pageKind: link.pageKind,
        discoveryReason: link.reason,
        anchorText: link.anchorText,
        maxAttempts: this.config.maxAttempts
      });
      if (created?.inserted) discoveredCount += 1;
    }
    return discoveredCount;
  }

  async yieldWebsiteTask(task, checkpoint) {
    const saved = await this.repository.updateWebsiteTaskProgress(task.task_id, {
      checkpoint,
      workerId: this.config.workerId,
      leaseGeneration: task.lease_generation
    });
    if (!saved) return false;
    const released = await this.repository.releaseWebsiteTask(task.task_id, {
      decrementAttempt: true,
      workerId: this.config.workerId,
      leaseGeneration: task.lease_generation
    });
    if (released) this.stats.cooperativeYields += 1;
    return released;
  }

  crawlFrontierOpen(counts = {}) {
    return Number(counts.pending || 0) + Number(counts.running || 0) + Number(counts.deferred || 0) > 0;
  }

  reserveDomain(hostname, signal) {
    if (signal?.aborted) return null;
    const release = this.domainScheduler.tryAcquire(hostname);
    if (release) return { release };
    return { delayMs: Math.max(1, this.domainScheduler.delayMs(hostname) || this.config.domainRateLimitBackoffMs || 1000) };
  }

  async deferWebsite(task, baseMetrics, counts, waitMs) {
    const nextAttemptAt = new Date(this.clock() + Math.max(Number(waitMs) || 0, 50)).toISOString();
    return this.repository.completeWebsiteTask(task.task_id, {
      status: 'deferred',
      nextAttemptAt,
      metrics: { ...baseMetrics, pages: counts },
      checkpoint: { ...(task.checkpoint || {}), deferredUntil: nextAttemptAt },
      pagesDiscovered: counts.total,
      pagesCompleted: counts.completed,
      pagesFailed: (counts.failed || 0) + (counts.skipped || 0),
      emailsFound: await this.repository.getWebsiteTaskEmailsFound(task.task_id),
      workerId: this.config.workerId,
      leaseGeneration: task.lease_generation
    });
  }

  async processWebsiteTask(job, task, control) {
    const jobId = job.job_id;
    const baseMetrics = { ...(task.metrics || {}) };
    try {
      await this.skipOutsideSocialProfile(job, task);
      while (!this.stopping) {
        if (control.paused || control.abort.signal.aborted || control.yieldRequested) {
          await this.repository.releaseWebsiteTask(task.task_id, {
            decrementAttempt: false, workerId: this.config.workerId, leaseGeneration: task.lease_generation
          });
          return;
        }
        const currentJob = await this.repository.getJob(jobId);
        if (!currentJob || currentJob.status !== 'running') {
          await this.repository.releaseWebsiteTask(task.task_id, {
            decrementAttempt: false, workerId: this.config.workerId, leaseGeneration: task.lease_generation
          });
          return;
        }
        const owned = await this.repository.renewWebsiteTaskLease(
          task.task_id, this.config.workerId, this.leaseSeconds, task.lease_generation
        );
        if (!owned) return;
        if (control.paused || control.abort.signal.aborted) continue;
        if (!this.shouldAdmitWork()) {
          const counts = await this.repository.getPageTaskCounts(task.task_id);
          await this.deferWebsite(task, baseMetrics, counts, 1000);
          return;
        }
        const pageTask = await this.repository.claimNextPageTask(
          task.task_id, this.config.workerId, this.leaseSeconds
        );
        if (!pageTask) {
          const counts = await this.repository.getPageTaskCounts(task.task_id);
          if (this.crawlFrontierOpen(counts)) {
            const nextDue = await this.repository.getNextPageTaskDueAt(task.task_id);
            const waitMs = nextDue ? Math.max(0, new Date(nextDue).getTime() - this.clock()) : 0;
            if (waitMs > 0 || counts.pending === 0) {
              await this.deferWebsite(task, baseMetrics, counts, waitMs);
              return;
            }
            continue;
          }
          break;
        }
        if (!this.acceptDiscoveredLink(task, { url: pageTask.normalized_url })) {
          await this.repository.failPageTask(pageTask.page_task_id, {
            status: 'skipped',
            failureReason: 'outside_social_profile',
            workerId: this.config.workerId,
            leaseGeneration: pageTask.lease_generation
          });
          continue;
        }
        const outcome = await this.processPageTask(job, task, pageTask, control);
        if (outcome?.deferred) {
          const counts = await this.repository.getPageTaskCounts(task.task_id);
          const nextDue = await this.repository.getNextPageTaskDueAt(task.task_id);
          const waitMs = nextDue
            ? Math.max(0, new Date(nextDue).getTime() - this.clock())
            : (outcome.retryAfterMs || 1000);
          await this.deferWebsite(task, baseMetrics, counts, waitMs);
          return;
        }
        const counts = await this.repository.getPageTaskCounts(task.task_id);
        const checkpoint = {
          ...(task.checkpoint || {}),
          lastPageTaskId: pageTask.page_task_id,
          lastUrl: pageTask.normalized_url,
          lastPageStatus: counts.pending > 0 ? 'in_progress' : 'drained'
        };
        const shareSlot = !outcome?.deferred && await this.otherWebsitesWaiting(jobId, task.task_id);
        if (shareSlot) {
          checkpoint.yieldedAt = new Date(this.clock()).toISOString();
          checkpoint.yieldReason = 'fair_share';
        }
        await this.repository.updateWebsiteTaskProgress(task.task_id, {
          checkpoint,
          metrics: { ...baseMetrics, pages: counts },
          pagesDiscovered: counts.total,
          pagesCompleted: counts.completed,
          pagesFailed: counts.failed + counts.skipped,
          emailsFound: await this.repository.getWebsiteTaskEmailsFound(task.task_id),
          workerId: this.config.workerId,
          leaseGeneration: task.lease_generation
        });
        if (shareSlot) {
          await this.yieldWebsiteTask(task, checkpoint);
          return;
        }
      }
      if (this.stopping) {
        await this.repository.releaseWebsiteTask(task.task_id, {
          decrementAttempt: false, workerId: this.config.workerId, leaseGeneration: task.lease_generation
        });
        return;
      }
      await this.finishWebsiteTask(job, task, baseMetrics);
    } catch (error) {
      this.logger?.error?.({ jobId, websiteId: task.website_id, err: error }, 'Website task failed unexpectedly');
      const recordAnomaly = this.repository.recordAnomaly;
      if (typeof recordAnomaly === 'function') {
        await recordAnomaly.call(this.repository, jobId, 'website_task_error', {
          message: error.message,
          stack: error.stack?.slice(0, 1000)
        }, {
          websiteId: task.website_id,
          websiteTaskId: task.task_id
        }).catch(() => {});
      }
      await this.repository.completeWebsiteTask(task.task_id, {
        status: 'failed',
        terminationReason: 'internal_error',
        failureReason: 'internal_error',
        lastError: error.message,
        metrics: baseMetrics
      }).catch(() => {});
    }
  }

  async finishWebsiteTask(job, task, baseMetrics) {
    const jobId = job.job_id;
    const counts = await this.repository.getPageTaskCounts(task.task_id);
    const failureSummary = await this.repository.getPageFailureSummary(task.task_id);
    const emailsFound = await this.repository.getWebsiteTaskEmailsFound(task.task_id);
    const metrics = {
      ...baseMetrics,
      pages: counts,
      failureReasons: failureSummary,
      restrictedPages: (failureSummary.captcha || 0) + (failureSummary.access_restricted || 0) +
        (failureSummary.rate_limited || 0)
    };
    const common = {
      metrics,
      checkpoint: { ...(task.checkpoint || {}), finishedAt: new Date(this.clock()).toISOString() },
      pagesDiscovered: counts.total,
      pagesCompleted: counts.completed,
      pagesFailed: counts.failed + counts.skipped,
      emailsFound
    };
    if (this.crawlFrontierOpen(counts)) {
      const nextDue = await this.repository.getNextPageTaskDueAt(task.task_id);
      const waitMs = nextDue ? Math.max(0, new Date(nextDue).getTime() - this.clock()) : 1000;
      await this.repository.completeWebsiteTask(task.task_id, {
        ...common,
        status: 'deferred',
        nextAttemptAt: new Date(this.clock() + Math.max(waitMs, 50)).toISOString(),
        workerId: this.config.workerId,
        leaseGeneration: task.lease_generation
      });
      return;
    }
    if (counts.completed > 0) {
      await this.repository.completeWebsiteTask(task.task_id, {
        ...common,
        status: 'completed',
        terminationReason: 'crawl_completed',
        workerId: this.config.workerId,
        leaseGeneration: task.lease_generation
      });
      return;
    }
    const reasons = Object.keys(failureSummary);
    let terminationReason = 'fetch_failed';
    let failureReason = reasons[0] || 'no_pages_completed';
    if (reasons.includes('ssrf_blocked')) {
      terminationReason = 'ssrf_blocked';
      failureReason = 'ssrf_blocked';
    } else if (reasons.includes('captcha') || reasons.includes('access_restricted')) {
      terminationReason = 'access_restricted';
      failureReason = reasons.includes('captcha') ? 'captcha' : 'access_restricted';
    } else if (reasons.includes('rate_limited')) {
      terminationReason = 'rate_limited';
      failureReason = 'rate_limited';
    } else if (reasons.includes('dns_error')) {
      terminationReason = 'dns_error';
      failureReason = 'dns_error';
    } else if (reasons.includes('not_found')) {
      terminationReason = 'not_found';
      failureReason = 'not_found';
    } else if (reasons.includes('unsupported_content_type')) {
      terminationReason = 'unsupported_content';
      failureReason = 'unsupported_content_type';
    } else if (reasons.includes('response_too_large')) {
      terminationReason = 'response_too_large';
      failureReason = 'response_too_large';
    } else if (reasons.includes('invalid_redirect') || reasons.includes('too_many_redirects')) {
      terminationReason = 'redirect_error';
      failureReason = reasons.find((reason) => reason.includes('redirect'));
    }
    await this.repository.recordAnomaly(jobId, 'website_failed', {
      terminationReason,
      failureReason,
      failureReasons: failureSummary
    }, {
      websiteId: task.website_id,
      websiteTaskId: task.task_id
    });
    await this.repository.completeWebsiteTask(task.task_id, {
      ...common,
      status: 'failed',
      terminationReason,
      failureReason,
      workerId: this.config.workerId,
      leaseGeneration: task.lease_generation
    });
  }

  async maybeRenderWithBrowser({
    job, websiteTask, pageTask, control, hostname, extractOptions, refs,
    result, extraction, fetchMethod, isJsRendered, browserFallbackPending
  }) {
    const shouldTry = !isJsRendered && (browserFallbackPending || (
      fetchMethod === 'http' && this.config.browserFallback && needsBrowserFallback({
        html: result.html,
        status: result.status,
        occurrences: extraction.occurrences,
        links: extraction.links,
        metadata: extraction.metadata
      })
    ));
    if (!shouldTry) return { result, extraction, fetchMethod, isJsRendered };
    const browserResult = await this.fetchWithBrowser(pageTask.normalized_url, hostname, control);
    if (control.paused || control.abort.signal.aborted || browserResult?.aborted) {
      await this.repository.releasePageTask(pageTask.page_task_id, {
        decrementAttempt: true, workerId: this.config.workerId, leaseGeneration: pageTask.lease_generation
      });
      return { aborted: true };
    }
    if (browserResult?.deferred) {
      const delayMs = browserResult.retryAfterMs || 1000;
      const nextAttemptAt = new Date(this.clock() + delayMs).toISOString();
      await this.writeCacheSuccess({
        pageTask,
        result,
        extraction,
        pageKind: pageTask.page_kind || 'other',
        fetchMethod: 'http'
      }).catch(() => {});
      await this.repository.releasePageTask(pageTask.page_task_id, {
        decrementAttempt: true,
        workerId: this.config.workerId,
        leaseGeneration: pageTask.lease_generation,
        nextAttemptAt,
        metadata: {
          browserFallbackPending: true,
          retryDelayMs: delayMs,
          deferred: true,
          reason: browserResult.reason || 'domain_backoff'
        }
      });
      return { deferred: true, retryAfterMs: delayMs };
    }
    if (browserResult?.ok) {
      const browserExtraction = extractPage(browserResult.html, browserResult.finalUrl, {
        ...extractOptions,
        rendered: true
      });
      const addsValue = browserExtraction.occurrences.length > extraction.occurrences.length ||
        browserExtraction.links.length > extraction.links.length ||
        browserExtraction.metadata.visibleTextLength > extraction.metadata.visibleTextLength + 100;
      if (addsValue) {
        result = {
          ...result,
          finalUrl: browserResult.finalUrl || result.finalUrl,
          redirectChain: browserResult.redirectChain || result.redirectChain,
          contentType: result.contentType || 'text/html',
          html: browserResult.html,
          bytes: browserResult.html?.length ?? result.bytes,
          fetchMethod: 'browser'
        };
        extraction = browserExtraction;
        fetchMethod = 'browser';
        isJsRendered = true;
      }
    } else if (browserResult?.restricted) {
      await this.repository.recordAnomaly(job.job_id, 'browser_restricted', {
        reason: browserResult.restrictionReason || browserResult.errorReason,
        status: browserResult.status,
        url: pageTask.normalized_url
      }, refs);
    }
    return { result, extraction, fetchMethod, isJsRendered };
  }

  async fetchWithBrowser(url, hostname, control) {
    if (control?.abort?.signal?.aborted) return { aborted: true };
    if (!this.shouldAdmitWork()) return { deferred: true, retryAfterMs: 1000, reason: 'memory_pressure' };
    const reserved = this.reserveDomain(hostname, control.abort.signal);
    if (!reserved?.release) return { deferred: true, retryAfterMs: reserved?.delayMs || 1000 };
    const releaseDomain = reserved.release;
    const releaseBrowser = this.browserPool.tryAcquire();
    if (!releaseBrowser) {
      releaseDomain();
      return { deferred: true, retryAfterMs: 250, reason: 'browser_busy' };
    }
    try {
      const result = await this.browserManager.fetchPage(url, { signal: control.abort.signal });
      if (result?.ok) {
        this.stats.pagesFetchedBrowser += 1;
        this.domainScheduler.recordSuccess(hostname);
      } else if (result?.restricted) {
        this.domainScheduler.recordRateLimit(hostname, result.retryAfterMs || null);
      }
      return result;
    } catch (error) {
      return {
        ok: false,
        status: null,
        finalUrl: url,
        errorReason: 'browser_error',
        errorMessage: error.message,
        temporary: true
      };
    } finally {
      releaseBrowser();
      releaseDomain();
    }
  }

  async processPageTask(job, websiteTask, pageTask, control) {
    const jobId = job.job_id;
    const started = this.clock();
    const urlInfo = normalizePageUrl(pageTask.normalized_url) || {
      url: pageTask.normalized_url,
      hostname: websiteTask.hostname,
      registeredDomain: websiteTask.registered_domain,
      path: '/'
    };
    const hostname = urlInfo.hostname || websiteTask.hostname;
    const siteInfo = {
      hostname: websiteTask.hostname,
      registeredDomain: websiteTask.registered_domain,
      path: normalizePageUrl(websiteTask.normalized_url)?.path || '/'
    };
    const extractOptions = {
      maxTextExcerptChars: this.config.maxTextExcerptChars,
      maxLinks: this.config.maxLinksPerPage,
      businesses: websiteTask.businesses || []
    };
    const refs = {
      websiteId: websiteTask.website_id,
      websiteTaskId: websiteTask.task_id,
      pageTaskId: pageTask.page_task_id
    };

    let result = null;
    let extraction = null;
    let cacheHit = false;
    let fetchMethod = null;
    let isJsRendered = false;
    const pageMeta = pageTask.metadata && typeof pageTask.metadata === 'object' ? pageTask.metadata : {};
    let browserFallbackPending = pageMeta.browserFallbackPending === true;

    const cacheEnabled = this.config.cacheFreshnessHours > 0 && !control.refresh;
    if (cacheEnabled) {
      try {
        const cached = await this.repository.getFreshCache(pageTask.normalized_url);
        if (cached) {
          if (cached.extraction && cached.extraction.metadata && Array.isArray(cached.extraction.occurrences)) {
            extraction = cached.extraction;
          } else if (cached.html) {
            extraction = extractPage(cached.html, cached.final_url || pageTask.normalized_url, {
              ...extractOptions,
              rendered: cached.fetch_method === 'browser'
            });
          }
          if (extraction) {
            const cachedBrowser = cached.fetch_method === 'browser';
            result = {
              ok: true,
              status: cached.http_status,
              finalUrl: cached.final_url || pageTask.normalized_url,
              redirectChain: cached.redirect_chain || [],
              contentType: cached.content_type || 'text/html',
              bytes: cached.html_bytes,
              html: cached.html || null
            };
            if (browserFallbackPending && !cachedBrowser) {
              fetchMethod = 'http';
              isJsRendered = false;
            } else {
              browserFallbackPending = false;
              cacheHit = true;
              fetchMethod = 'cache';
              isJsRendered = cachedBrowser;
              this.stats.cacheHits += 1;
            }
          }
        }
      } catch (error) {
        this.logger?.warn?.({ jobId, url: pageTask.normalized_url, err: error }, 'Cache read failed');
      }
    }

    if (!extraction) {
      const reserved = this.reserveDomain(hostname, control.abort.signal);
      if (!reserved?.release) {
        const delayMs = reserved?.delayMs || 1000;
        await this.repository.releasePageTask(pageTask.page_task_id, {
          decrementAttempt: true,
          nextAttemptAt: new Date(this.clock() + delayMs).toISOString(),
          metadata: { retryDelayMs: delayMs, deferred: true },
          workerId: this.config.workerId,
          leaseGeneration: pageTask.lease_generation
        });
        return { deferred: true };
      }
      const releaseDomain = reserved.release;
      let httpResult;
      try {
        httpResult = await this.httpPool.run(() => this.fetcher.fetchPage(pageTask.normalized_url, {
          signal: control.abort.signal,
          onRateLimit: (retryAfterMs) => {
            this.httpPool.noteRateLimited();
            this.domainScheduler.recordRateLimit(hostname, retryAfterMs);
          }
        }));
      } catch (error) {
        httpResult = {
          ok: false,
          status: null,
          finalUrl: pageTask.normalized_url,
          errorReason: 'fetch_error',
          errorMessage: error.message,
          temporary: true,
          cacheable: false
        };
      } finally {
        releaseDomain();
      }

      if (httpResult.aborted || control.paused || control.abort.signal.aborted) {
        await this.repository.releasePageTask(pageTask.page_task_id, {
          decrementAttempt: true, workerId: this.config.workerId, leaseGeneration: pageTask.lease_generation
        });
        return;
      }

      if (!httpResult.ok) {
        await this.handlePageFailure(job, websiteTask, pageTask, httpResult, control, refs);
        return;
      }

      this.stats.pagesFetchedHttp += 1;
      fetchMethod = 'http';
      result = httpResult;
      extraction = extractPage(httpResult.html, httpResult.finalUrl, {
        ...extractOptions,
        rendered: false
      });
      this.domainScheduler.recordSuccess(hostname);
    }

    if (extraction && result) {
      const rendered = await this.maybeRenderWithBrowser({
        job, websiteTask, pageTask, control, hostname, extractOptions, refs,
        result, extraction, fetchMethod, isJsRendered, browserFallbackPending
      });
      if (rendered.aborted) return;
      if (rendered.deferred) return rendered;
      result = rendered.result;
      extraction = rendered.extraction;
      fetchMethod = rendered.fetchMethod;
      isJsRendered = rendered.isJsRendered;
    }

    const finalUrlInfo = normalizePageUrl(result.finalUrl) || urlInfo;
    const baseKind = pageTask.page_kind && pageTask.page_kind !== 'other' ? pageTask.page_kind : null;
    let pageKind = baseKind;
    if (!pageKind) {
      if (pageTask.depth === 0 && finalUrlInfo.path === '/') pageKind = 'homepage';
      else pageKind = classifyPage({ urlInfo: finalUrlInfo, anchorText: pageTask.anchor_text, title: extraction.metadata.title });
    }
    if (!pageKind) pageKind = 'other';

    const sourceUrl = pickSourceUrl(pageTask);
    const pageFinalUrl = result.finalUrl || pageTask.normalized_url;
    const pageInfo = {
      path: finalUrlInfo.path,
      title: extraction.metadata.title,
      description: extraction.metadata.description,
      headings: extraction.metadata.headings,
      textExcerpt: extraction.metadata.textExcerpt,
      anchorText: pageTask.anchor_text,
      pageKind
    };

    await this.persistPageEmails({
      job,
      websiteTask,
      pageTask,
      siteInfo,
      pageInfo,
      sourceUrl,
      pageFinalUrl,
      pageKind,
      fetchMethod,
      extraction
    });

    const discoveredCount = await this.enqueueDiscoveredLinks(job, websiteTask, pageTask, extraction.links);

    const elapsedMs = this.clock() - started;
    const metadata = {
      title: extraction.metadata.title,
      description: extraction.metadata.description,
      headings: extraction.metadata.headings.slice(0, 8),
      language: extraction.metadata.language,
      pageKind,
      finalPath: finalUrlInfo.path,
      visibleTextLength: extraction.metadata.visibleTextLength,
      rendered: Boolean(extraction.metadata.rendered),
      filtered: extraction.filtered,
      jsFallbackUsed: isJsRendered,
      finalHostname: finalUrlInfo.hostname
    };

    await this.repository.completePageTask(pageTask.page_task_id, {
      httpStatus: result.status,
      contentType: result.contentType || 'text/html',
      finalUrl: pageFinalUrl,
      redirectChain: result.redirectChain || [],
      fetchMethod,
      cacheHit,
      isJsRendered,
      responseBytes: result.bytes ?? (result.html ? Buffer.byteLength(result.html) : null),
      elapsedMs,
      extractedCount: extraction.occurrences.length,
      discoveredCount,
      metadata,
      workerId: this.config.workerId,
      leaseGeneration: pageTask.lease_generation
    });

    if (!cacheHit) {
      await this.writeCacheSuccess({
        pageTask,
        result,
        extraction,
        pageKind,
        fetchMethod
      });
    }

    this.logger?.debug?.({
      jobId,
      websiteId: websiteTask.website_id,
      url: pageTask.normalized_url,
      pageKind,
      emails: extraction.occurrences.length,
      discovered: discoveredCount,
      fetchMethod,
      cacheHit,
      elapsedMs
    }, 'Page crawled');
  }

  async writeCacheSuccess({ pageTask, result, extraction, pageKind, fetchMethod }) {
    try {
      // The parsed occurrences/links below are the reusable cache value.
      // Keeping the source HTML as well duplicated the largest TOAST payload.
      const html = null;
      const htmlBytes = result.bytes ?? (result.html ? Buffer.byteLength(result.html) : null);
      const contentHash = createHash('sha256')
        .update(typeof result.html === 'string' ? result.html : JSON.stringify(extraction))
        .digest('hex');
      const expiresAt = new Date(
        this.clock() + this.config.cacheFreshnessHours * 3600 * 1000
      ).toISOString();
      await this.repository.upsertCacheSuccess({
        normalizedUrl: pageTask.normalized_url,
        httpStatus: result.status,
        finalUrl: result.finalUrl || pageTask.normalized_url,
        redirectChain: result.redirectChain || [],
        contentType: result.contentType || 'text/html',
        fetchMethod,
        html,
        htmlBytes,
        contentHash,
        extraction: {
          occurrences: extraction.occurrences,
          links: extraction.links,
          metadata: extraction.metadata,
          filtered: extraction.filtered,
          pageKind
        },
        expiresAt
      });
    } catch (error) {
      this.logger?.warn?.({ url: pageTask.normalized_url, err: error }, 'Cache write failed');
    }
  }

  async handlePageFailure(job, websiteTask, pageTask, result, control, refs) {
    const jobId = job.job_id;
    const elapsedMs = Math.max(0, this.clock() - (pageTask.updated_at ? new Date(pageTask.updated_at).getTime() : this.clock()));
    const errorReason = result.errorReason || 'fetch_failed';
    const temporary = Boolean(result.temporary || result.retryable);
    const restricted = Boolean(result.restricted);
    const attempts = pageTask.attempts;

    try {
      await this.repository.recordCacheFailure({
        normalizedUrl: pageTask.normalized_url,
        availability: restricted ? 'restricted' : errorReason === 'ssrf_blocked' ? 'blocked' : 'unavailable',
        httpStatus: result.status ?? null,
        finalUrl: result.finalUrl || pageTask.normalized_url,
        redirectChain: result.redirectChain || [],
        contentType: result.contentType || null,
        fetchMethod: null,
        failureReason: result.restrictionReason || errorReason,
        errorMessage: result.errorMessage || null,
        transient: temporary
      });
    } catch (error) {
      this.logger?.warn?.({ url: pageTask.normalized_url, err: error }, 'Cache failure write failed');
    }

    const shouldRetry = temporary && attempts < pageTask.max_attempts && !this.stopping &&
      !control.paused && !control.abort.signal.aborted;

    if (shouldRetry) {
      let delayMs = Math.min(
        this.config.maxRetryDelayMs,
        this.config.retryBaseMs * (2 ** Math.max(0, attempts - 1))
      );
      if (result.retryAfterMs) delayMs = result.retryAfterMs;
      else delayMs = Math.min(delayMs, this.config.maxRetryDelayMs);
      const nextAttemptAt = new Date(this.clock() + delayMs).toISOString();
      await this.repository.failPageTask(pageTask.page_task_id, {
        status: 'pending',
        httpStatus: result.status ?? null,
        contentType: result.contentType || null,
        finalUrl: result.finalUrl || pageTask.normalized_url,
        redirectChain: result.redirectChain || [],
        fetchMethod: null,
        failureReason: result.restrictionReason || errorReason,
        errorMessage: result.errorMessage || null,
        elapsedMs,
        nextAttemptAt,
        metadata: {
          retryScheduledAt: new Date(this.clock()).toISOString(),
          retryDelayMs: delayMs,
          attemptsRemaining: pageTask.max_attempts - attempts
        },
        workerId: this.config.workerId,
        leaseGeneration: pageTask.lease_generation
      });
      if (restricted) {
        await this.repository.recordAnomaly(jobId, 'page_restricted', {
          reason: result.restrictionReason || errorReason,
          httpStatus: result.status ?? null,
          url: pageTask.normalized_url,
          retryInMs: delayMs,
          finalAttempt: false
        }, refs);
      }
      return;
    }

    await this.repository.failPageTask(pageTask.page_task_id, {
      status: 'failed',
      httpStatus: result.status ?? null,
      contentType: result.contentType || null,
      finalUrl: result.finalUrl || pageTask.normalized_url,
      redirectChain: result.redirectChain || [],
      fetchMethod: null,
      failureReason: result.restrictionReason || errorReason,
      errorMessage: result.errorMessage || null,
      elapsedMs,
      metadata: {
        failedAt: new Date(this.clock()).toISOString(),
        attempts
      },
      workerId: this.config.workerId,
      leaseGeneration: pageTask.lease_generation
    });

    if (restricted) {
      await this.repository.recordAnomaly(jobId, 'page_restricted', {
        reason: result.restrictionReason || errorReason,
        httpStatus: result.status ?? null,
        url: pageTask.normalized_url,
        finalAttempt: true
      }, refs);
    } else if (['ssrf_blocked', 'response_too_large', 'invalid_redirect', 'too_many_redirects'].includes(errorReason)) {
      await this.repository.recordAnomaly(jobId, `page_${errorReason}`, {
        url: pageTask.normalized_url,
        message: result.errorMessage || null,
        httpStatus: result.status ?? null
      }, refs);
    }
  }

  async persistPageEmails({
    job, websiteTask, pageTask, siteInfo, pageInfo, sourceUrl, pageFinalUrl,
    pageKind, fetchMethod, extraction
  }) {
    if (!extraction.occurrences.length) return;
    const grouped = new Map();
    for (const occurrence of extraction.occurrences) {
      const list = grouped.get(occurrence.normalizedEmail) || [];
      list.push(occurrence);
      grouped.set(occurrence.normalizedEmail, list);
    }
    for (const [normalizedEmail, occurrences] of grouped) {
      const primary = bestOccurrence(occurrences);
      const ctx = primary.context || {};
      const emailRow = await this.repository.findOrCreateEmail({
        emailId: randomUUID(),
        normalizedEmail,
        originalValue: primary.originalValue,
        localPart: ctx.localPart || normalizedEmail.split('@')[0],
        domain: ctx.domain || normalizedEmail.split('@')[1],
        registeredDomain: ctx.registeredDomain || null,
        isExternalProvider: Boolean(ctx.isExternalProvider),
        role: ctx.role || 'personal',
        validationStatus: 'pending',
        syntaxValid: true
      });

      let insertedObservations = 0;
      for (const occurrence of occurrences) {
        try {
          const inserted = await this.repository.insertObservation({
            emailId: emailRow.email_id,
            jobId: job.job_id,
            websiteId: websiteTask.website_id,
            websiteTaskId: websiteTask.task_id,
            pageTaskId: pageTask.page_task_id,
            sourceUrl,
            pageFinalUrl,
            pageKind,
            originalValue: occurrence.originalValue,
            extractionMethod: occurrence.extractionMethod,
            fetchMethod,
            context: occurrence.context || {}
          });
          if (inserted) insertedObservations += 1;
        } catch (error) {
          if (!isUnicodeDataError(error)) throw error;
          const recordAnomaly = this.repository.recordAnomaly;
          if (typeof recordAnomaly === 'function') {
            await recordAnomaly.call(this.repository, job.job_id, 'observation_unicode', {
              message: error.message,
              extractionMethod: occurrence.extractionMethod
            }, {
              websiteId: websiteTask.website_id,
              websiteTaskId: websiteTask.task_id,
              pageTaskId: pageTask.page_task_id,
              emailId: emailRow.email_id
            }).catch(() => {});
          }
        }
      }

      const emailInfo = {
        normalizedEmail,
        localPart: emailRow.local_part,
        domain: emailRow.domain,
        registeredDomain: emailRow.registered_domain,
        role: emailRow.role,
        isExternalProvider: emailRow.is_external_provider,
        validationStatus: emailRow.validation_status
      };
      const associations = computeAssociation({
        email: emailInfo,
        website: siteInfo,
        page: pageInfo,
        businesses: websiteTask.businesses || []
      });
      const bestAssociation = associations
        .filter((assoc) => assoc.status === 'confirmed' || assoc.status === 'likely')
        .sort((a, b) => associationStatusRank(b.status) - associationStatusRank(a.status) ||
          b.associationScore - a.associationScore)[0] || null;

      const websiteQuality = computeEmailQuality({
        email: emailInfo,
        website: siteInfo,
        page: pageInfo,
        extractionMethod: primary.extractionMethod,
        validationStatus: emailRow.validation_status,
        role: emailRow.role,
        isExternalProvider: emailRow.is_external_provider,
        association: bestAssociation
      }).score;

      await this.repository.updateEmailQuality(emailRow.email_id, websiteQuality);
      await this.repository.upsertWebsiteEmail({
        websiteId: websiteTask.website_id,
        emailId: emailRow.email_id,
        bestSourceUrl: sourceUrl,
        bestPageKind: pageKind,
        bestExtractionMethod: primary.extractionMethod,
        qualityScore: websiteQuality,
        observationCount: insertedObservations,
        lastJobId: job.job_id
      });

      for (const association of associations) {
        const businessId = association.business.businessId ||
          association.business.business_id;
        if (!businessId) continue;
        const associationQuality = computeEmailQuality({
          email: emailInfo,
          website: siteInfo,
          page: pageInfo,
          extractionMethod: primary.extractionMethod,
          validationStatus: emailRow.validation_status,
          role: emailRow.role,
          isExternalProvider: emailRow.is_external_provider,
          association
        }).score;
        await this.repository.upsertBusinessEmail({
          businessId,
          emailId: emailRow.email_id,
          websiteId: websiteTask.website_id,
          status: association.status,
          associationScore: association.associationScore,
          qualityScore: associationQuality,
          evidence: association.evidence,
          bestSourceUrl: sourceUrl,
          bestPageKind: pageKind,
          bestExtractionMethod: primary.extractionMethod,
          observationCount: insertedObservations,
          lastJobId: job.job_id
        });
      }
    }
  }

  async validateJobEmails(jobId, control) {
    if (!this.shouldAdmitWork()) return { validated: 0, aborted: false };
    const emails = await this.repository.getPendingEmailsForJob(jobId);
    if (!emails.length) return { validated: 0, aborted: false };
    const queue = [...emails];
    let validated = 0;
    let aborted = false;
    control.activeValidations ||= 0;
    const workerCount = Math.min(Math.max(1, this.config.dnsConcurrency), queue.length);
    const workers = Array.from({ length: workerCount }, async () => {
      while (queue.length) {
        if (!this.shouldAdmitWork()) return;
        if (control.paused || control.abort.signal.aborted || this.stopping) {
          aborted = true;
          return;
        }
        const email = queue.shift();
        let validationSaved = false;
        try {
          control.activeValidations += 1;
          const result = await this.dnsValidator.validateEmail(email.normalized_email, { signal: control.abort.signal });
          if (control.paused || control.abort.signal.aborted || this.stopping) {
            aborted = true;
            return;
          }
          await this.repository.updateEmailValidation(email.email_id, result, {
            jobId,
            retrySeconds: this.config.validationRetrySeconds
          });
          validationSaved = true;
          // Publish DNS-adjusted quality before waiting for other DNS workers.
          await this.recomputeJobQuality(jobId, [email.email_id]);
          validated += 1;
        } catch (error) {
          if (control.paused || control.abort.signal.aborted || this.stopping) {
            aborted = true;
            return;
          }
          if (validationSaved) throw error;
          this.logger?.warn?.({ jobId, emailId: email.email_id, err: error }, 'Email validation failed');
          await this.repository.recordAnomaly(jobId, 'validation_error', {
            message: error.message
          }, { emailId: email.email_id }).catch(() => {});
          // Persist a due retry rather than hot-looping a failed validator.
          await this.repository.updateEmailValidation(email.email_id, {
            status: 'temporary_failure', temporary: true, syntaxValid: true,
            reason: 'validation_error', dnsStatus: 'temporary_failure'
          }, { jobId, retrySeconds: Math.max(1, this.config.validationRetrySeconds) });
        } finally {
          control.activeValidations = Math.max(0, control.activeValidations - 1);
        }
      }
    });
    await Promise.all(workers);
    return { validated, aborted };
  }

  async recomputeJobQuality(jobId, emailIds = null) {
    const pageSize = 500;
    let processed = 0;
    for (let offset = 0;; offset += pageSize) {
      const rows = await this.repository.getJobQualityInputs(jobId, emailIds, { limit: pageSize, offset });
      const emailBest = new Map();
      const websiteBest = new Map();
      const businessBest = new Map();
      const pageCache = new Map();
      for (const row of rows) {
      const pageKey = `${row.page_task_id || row.source_url}|${row.page_kind || ''}`;
      let page = pageCache.get(pageKey);
      if (!page) {
        const urlInfo = normalizePageUrl(row.source_url);
        const metadata = row.page_metadata || {};
        page = {
          path: metadata.finalPath || urlInfo?.path || '/',
          title: metadata.title || '',
          description: metadata.description || '',
          headings: metadata.headings || [],
          textExcerpt: metadata.textExcerpt || '',
          pageKind: row.page_kind || metadata.pageKind || 'other'
        };
        pageCache.set(pageKey, page);
      }
      const email = {
        normalizedEmail: row.normalized_email,
        localPart: row.local_part,
        domain: row.domain,
        registeredDomain: row.registered_domain,
        role: row.role,
        isExternalProvider: row.is_external_provider,
        validationStatus: row.validation_status
      };
      const website = {
        hostname: row.hostname,
        registeredDomain: row.website_registered_domain,
        path: row.website_path || '/'
      };
      const association = row.business_id ? {
        business: { businessId: row.business_id },
        status: row.association_status,
        evidence: row.evidence || {},
        associationScore: Number(row.association_score || 0)
      } : null;
      const quality = computeEmailQuality({
        email,
        website,
        page,
        extractionMethod: row.extraction_method,
        validationStatus: row.validation_status,
        role: row.role,
        isExternalProvider: row.is_external_provider,
        association
      }).score;

      const emailKey = row.email_id;
      emailBest.set(emailKey, Math.max(emailBest.get(emailKey) || 0, quality));
      const websiteKey = `${row.website_id}|${row.email_id}`;
      websiteBest.set(websiteKey, {
        websiteId: row.website_id,
        emailId: row.email_id,
        score: Math.max(websiteBest.get(websiteKey)?.score || 0, quality)
      });
      if (row.business_id) {
        const businessKey = `${row.business_id}|${row.email_id}`;
        businessBest.set(businessKey, {
          businessId: row.business_id,
          emailId: row.email_id,
          score: Math.max(businessBest.get(businessKey)?.score || 0, quality),
          associationScore: Math.max(businessBest.get(businessKey)?.associationScore || 0, Number(row.association_score || 0))
        });
      }
      }
      for (const [emailId, score] of emailBest) {
        await this.repository.updateEmailQualityExact(emailId, score);
      }
      for (const item of websiteBest.values()) {
        await this.repository.updateWebsiteEmailQuality(item.websiteId, item.emailId, item.score);
      }
      for (const item of businessBest.values()) {
        await this.repository.updateBusinessEmailQuality(
          item.businessId, item.emailId, item.score, item.associationScore
        );
      }
      processed += rows.length;
      if (rows.length < pageSize) break;
    }
    return this.repository.getJobQualityCounts ?
      this.repository.getJobQualityCounts(jobId, emailIds) : { observations: processed };
  }

  async finalizeJob(jobId, control) {
    const job = await this.repository.getJob(jobId);
    if (!job || job.status !== 'running') return null;
    let validation;
    let validatedTotal = 0;
    do {
      while (!this.shouldAdmitWork() && !control.paused && !this.stopping) {
        await sleep(200, control.abort.signal);
      }
      if (control.paused || this.stopping) return null;
      validation = await this.validateJobEmails(jobId, control);
      validatedTotal += validation.validated;
    } while (!validation.aborted && (await this.repository.getPendingEmailsForJob(jobId, 1)).length);
    validation.validated = validatedTotal;
    if (validation.aborted || control.paused || this.stopping) return null;
    const current = await this.repository.getJob(jobId);
    if (!current || current.status !== 'running') return null;
    await this.recomputeJobQuality(jobId);
    const live = await this.repository.getJobLiveMetrics(jobId);
    const durationMs = Math.max(0, this.clock() - control.startedAt);
    const metrics = {
      ...live,
      ...this.workerMetrics(jobId, live, job.started_at),
      validation: {
        validatedInJob: validation.validated,
        validationByStatus: live.validationByStatus
      },
      durationMs,
      averageWebsiteMs: live.websites_total > 0 ? Math.round(durationMs / live.websites_total) : 0,
      algorithmVersion: this.config.algorithmVersion,
      pools: this.getPoolSnapshots(),
      serviceStats: { ...this.stats },
      completedAt: new Date(this.clock()).toISOString()
    };
    const checkpoint = {
      completedAt: new Date(this.clock()).toISOString(),
      websitesTotal: live.websites_total,
      websitesCompleted: live.websites_completed,
      websitesFailed: live.websites_failed,
      pagesCompleted: live.pages_completed
    };
    return this.repository.markJobCompleted(jobId, checkpoint, metrics);
  }
}

function createExtractionService(options) {
  return new ExtractionService(options);
}

module.exports = {
  ExtractionService,
  createExtractionService,
  bestOccurrence
};
