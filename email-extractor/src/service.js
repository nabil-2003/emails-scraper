'use strict';

const { randomUUID, createHash } = require('node:crypto');
const { SsrfGuard } = require('./security');
const { HttpFetcher } = require('./fetcher');
const { BrowserManager } = require('./browser');
const { DnsValidator } = require('./dns');
const { DohResolver } = require('./doh-resolver');
const { AdaptiveSemaphore, Semaphore, DomainScheduler } = require('./concurrency');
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
    const timer = setTimeout(resolve, ms);
    timer.unref?.();
    if (signal) {
      const onAbort = () => {
        clearTimeout(timer);
        resolve();
      };
      if (signal.aborted) {
        clearTimeout(timer);
        resolve();
        return;
      }
      signal.addEventListener('abort', onAbort, { once: true });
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
    maxConcurrentJobs = 1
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
    this.jobSlot = new Semaphore(maxConcurrentJobs);
    this.jobLoops = new Map();
    this.jobControls = new Map();
    this.websiteConcurrency = Math.max(1, Math.min(config.httpConcurrency, 32));
    this.leaseSeconds = 120;
    this.started = false;
    this.stopping = false;
    this.stats = {
      jobsStarted: 0,
      jobsCompleted: 0,
      jobsFailed: 0,
      pagesFetchedHttp: 0,
      pagesFetchedBrowser: 0,
      cacheHits: 0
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
      activeJobs: this.jobLoops.size
    };
  }

  async start() {
    if (this.started) return { recoveredJobs: [] };
    this.started = true;
    this.stopping = false;
    const recovered = await this.repository.recoverJobs({ force: true });
    for (const jobId of recovered) this.scheduleJob(jobId);
    return { recoveredJobs: recovered };
  }

  async stop({ closeResources = true } = {}) {
    this.started = false;
    this.stopping = true;
    for (const control of this.jobControls.values()) {
      control.abort.abort();
    }
    const pending = [...this.jobLoops.values()];
    await Promise.allSettled(pending);
    this.jobLoops.clear();
    if (closeResources) {
      if (this.ownsBrowser && this.browserManager?.close) {
        await this.browserManager.close().catch(() => {});
      }
      if (this.ownsFetcher && this.fetcher?.close) {
        await this.fetcher.close().catch(() => {});
      }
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
    if (filters.websiteId) normalized.websiteId = filters.websiteId;
    if (filters.sourceSessionId) normalized.sourceSessionId = filters.sourceSessionId;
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
    if (result.created && this.started) {
      this.scheduleJob(result.job.job_id);
    }
    return result;
  }

  scheduleJob(jobId) {
    if (this.jobLoops.has(jobId)) return this.jobLoops.get(jobId);
    const loop = this.runJob(jobId)
      .catch((error) => {
        this.logger?.error?.({ jobId, err: error }, 'Extraction job loop crashed');
      })
      .finally(() => {
        this.jobLoops.delete(jobId);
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
    const releaseSlot = await this.jobSlot.acquire();
    const control = this.getControl(jobId);
    control.paused = false;
    control.abort = new AbortController();
    control.startedAt = this.clock();
    let slotReleased = false;
    const release = () => {
      if (!slotReleased) {
        slotReleased = true;
        releaseSlot();
      }
    };
    try {
      while (!this.stopping) {
        const job = await this.repository.markJobRunning(jobId);
        if (!job) return;
        control.refresh = Boolean(job.filters?.refresh);
        this.stats.jobsStarted += 1;
        this.logger?.info?.({ jobId, mode: job.mode, filters: job.filters }, 'Extraction job started');
        await this.processJob(job, control);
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
      release();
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
    while (!this.stopping) {
      if (control.paused || control.abort.signal.aborted) return;
      const current = await this.repository.getJob(jobId);
      if (!current || current.status !== 'running') return;
      const tasks = await this.repository.claimWebsiteTasks(
        jobId, this.websiteConcurrency, this.config.workerId, this.leaseSeconds
      );
      if (!tasks.length) {
        const counts = await this.repository.getJobTaskCounts(jobId);
        const active = (counts.websites_pending || 0) + (counts.websites_running || 0) +
          (counts.websites_deferred || 0);
        if (active === 0) return;
        await sleep(this.nextWaitMs(counts), control.abort.signal);
        continue;
      }
      await Promise.all(tasks.map((task) => this.processWebsiteTask(job, task, control)));
      if (control.paused || this.stopping) return;
      await this.persistJobProgress(jobId, control);
    }
  }

  async persistJobProgress(jobId, control) {
    try {
      const live = await this.repository.getJobLiveMetrics(jobId);
      const metrics = {
        ...live,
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

  async processWebsiteTask(job, task, control) {
    const jobId = job.job_id;
    const baseMetrics = { ...(task.metrics || {}) };
    try {
      while (!this.stopping) {
        if (control.paused || control.abort.signal.aborted) {
          await this.repository.releaseWebsiteTask(task.task_id, { decrementAttempt: false });
          return;
        }
        const currentJob = await this.repository.getJob(jobId);
        if (!currentJob || currentJob.status !== 'running') {
          await this.repository.releaseWebsiteTask(task.task_id, { decrementAttempt: false });
          return;
        }
        await this.repository.renewWebsiteTaskLease(task.task_id, this.config.workerId, this.leaseSeconds);
        const pageTask = await this.repository.claimNextPageTask(
          task.task_id, this.config.workerId, this.leaseSeconds
        );
        if (!pageTask) {
          const counts = await this.repository.getPageTaskCounts(task.task_id);
          if (counts.pending > 0) {
            const nextDue = await this.repository.getNextPageTaskDueAt(task.task_id);
            const waitMs = nextDue ? Math.max(0, new Date(nextDue).getTime() - this.clock()) : 0;
            if (waitMs > 1500) {
              await this.repository.completeWebsiteTask(task.task_id, {
                status: 'deferred',
                nextAttemptAt: new Date(this.clock() + waitMs).toISOString(),
                metrics: { ...baseMetrics, pages: counts },
                checkpoint: { deferredUntil: new Date(this.clock() + waitMs).toISOString() },
                pagesDiscovered: counts.total,
                pagesCompleted: counts.completed,
                pagesFailed: counts.failed + counts.skipped,
                emailsFound: await this.repository.getWebsiteTaskEmailsFound(task.task_id)
              });
              return;
            }
            if (waitMs > 0) {
              await sleep(waitMs, control.abort.signal);
            }
            continue;
          }
          break;
        }
        await this.processPageTask(job, task, pageTask, control);
        const counts = await this.repository.getPageTaskCounts(task.task_id);
        await this.repository.updateWebsiteTaskProgress(task.task_id, {
          checkpoint: {
            lastPageTaskId: pageTask.page_task_id,
            lastUrl: pageTask.normalized_url,
            lastPageStatus: counts.pending > 0 ? 'in_progress' : 'drained'
          },
          metrics: { ...baseMetrics, pages: counts },
          pagesDiscovered: counts.total,
          pagesCompleted: counts.completed,
          pagesFailed: counts.failed + counts.skipped,
          emailsFound: await this.repository.getWebsiteTaskEmailsFound(task.task_id)
        });
      }
      if (this.stopping) {
        await this.repository.releaseWebsiteTask(task.task_id, { decrementAttempt: false });
        return;
      }
      await this.finishWebsiteTask(job, task, baseMetrics);
    } catch (error) {
      this.logger?.error?.({ jobId, websiteId: task.website_id, err: error }, 'Website task failed unexpectedly');
      await this.repository.recordAnomaly(jobId, 'website_task_error', {
        message: error.message,
        stack: error.stack?.slice(0, 1000)
      }, {
        websiteId: task.website_id,
        websiteTaskId: task.task_id
      }).catch(() => {});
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
    if (counts.pending > 0) {
      const nextDue = await this.repository.getNextPageTaskDueAt(task.task_id);
      const nextAttemptAt = nextDue
        ? new Date(nextDue).toISOString()
        : new Date(this.clock() + 1000).toISOString();
      await this.repository.completeWebsiteTask(task.task_id, {
        ...common,
        status: 'deferred',
        nextAttemptAt
      });
      return;
    }
    if (counts.completed > 0) {
      const terminationReason = counts.total >= this.config.maxPagesPerWebsite
        ? 'max_pages_reached'
        : 'crawl_completed';
      await this.repository.completeWebsiteTask(task.task_id, {
        ...common,
        status: 'completed',
        terminationReason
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
      failureReason
    });
  }

  async fetchWithBrowser(url, hostname, control) {
    const releaseDomain = await this.domainScheduler.acquire(hostname, {
      shouldStop: () => control.paused || control.abort.signal.aborted || this.stopping
    });
    if (!releaseDomain) return null;
    try {
      const result = await this.browserPool.run(() =>
        this.browserManager.fetchPage(url, { signal: control.abort.signal })
      );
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
            cacheHit = true;
            fetchMethod = 'cache';
            isJsRendered = cached.fetch_method === 'browser';
            result = {
              ok: true,
              status: cached.http_status,
              finalUrl: cached.final_url || pageTask.normalized_url,
              redirectChain: cached.redirect_chain || [],
              contentType: cached.content_type || 'text/html',
              bytes: cached.html_bytes,
              html: cached.html || null
            };
            this.stats.cacheHits += 1;
          }
        }
      } catch (error) {
        this.logger?.warn?.({ jobId, url: pageTask.normalized_url, err: error }, 'Cache read failed');
      }
    }

    if (!extraction) {
      const releaseDomain = await this.domainScheduler.acquire(hostname, {
        shouldStop: () => control.paused || control.abort.signal.aborted || this.stopping
      });
      if (!releaseDomain) {
        await this.repository.releasePageTask(pageTask.page_task_id, { decrementAttempt: true });
        return;
      }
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
        await this.repository.releasePageTask(pageTask.page_task_id, { decrementAttempt: true });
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

      if (this.config.browserFallback && needsBrowserFallback({
        html: httpResult.html,
        status: httpResult.status,
        occurrences: extraction.occurrences,
        links: extraction.links,
        metadata: extraction.metadata
      })) {
        const browserResult = await this.fetchWithBrowser(pageTask.normalized_url, hostname, control);
        if (control.paused || control.abort.signal.aborted) {
          await this.repository.releasePageTask(pageTask.page_task_id, { decrementAttempt: true });
          return;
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
              ...httpResult,
              finalUrl: browserResult.finalUrl || httpResult.finalUrl,
              redirectChain: browserResult.redirectChain || httpResult.redirectChain,
              contentType: httpResult.contentType || 'text/html',
              html: browserResult.html,
              bytes: browserResult.html?.length ?? httpResult.bytes,
              fetchMethod: 'browser'
            };
            extraction = browserExtraction;
            fetchMethod = 'browser';
            isJsRendered = true;
          }
        } else if (browserResult?.restricted) {
          await this.repository.recordAnomaly(jobId, 'browser_restricted', {
            reason: browserResult.restrictionReason || browserResult.errorReason,
            status: browserResult.status,
            url: pageTask.normalized_url
          }, refs);
        }
      }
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

    let discoveredCount = 0;
    if (pageTask.depth < this.config.maxDepth) {
      const countsBefore = await this.repository.getPageTaskCounts(websiteTask.task_id);
      let remaining = Math.max(0, this.config.maxPagesPerWebsite - countsBefore.total);
      if (remaining > 0) {
        for (const link of extraction.links) {
          if (remaining <= 0) break;
          const created = await this.repository.createPageTask({
            jobId,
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
          if (created?.inserted) {
            discoveredCount += 1;
            remaining -= 1;
          }
        }
      }
    }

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
      metadata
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
      const html = typeof result.html === 'string' && result.html.length <= this.config.maxHtmlCacheBytes
        ? result.html
        : null;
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
      if (result.retryAfterMs) delayMs = Math.max(delayMs, result.retryAfterMs);
      delayMs = Math.min(delayMs, this.config.maxRetryDelayMs);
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
        }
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
      }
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
    const emails = await this.repository.getPendingEmailsForJob(jobId);
    if (!emails.length) return { validated: 0, aborted: false };
    const queue = [...emails];
    let validated = 0;
    let aborted = false;
    const workerCount = Math.min(Math.max(1, this.config.dnsConcurrency), queue.length);
    const workers = Array.from({ length: workerCount }, async () => {
      while (queue.length) {
        if (control.paused || control.abort.signal.aborted || this.stopping) {
          aborted = true;
          return;
        }
        const email = queue.shift();
        try {
          const result = await this.dnsValidator.validateEmail(email.normalized_email);
          if (control.paused || control.abort.signal.aborted || this.stopping) {
            aborted = true;
            return;
          }
          await this.repository.updateEmailValidation(email.email_id, result, {
            jobId,
            retrySeconds: this.config.validationRetrySeconds
          });
          validated += 1;
        } catch (error) {
          this.logger?.warn?.({ jobId, emailId: email.email_id, err: error }, 'Email validation failed');
          await this.repository.recordAnomaly(jobId, 'validation_error', {
            message: error.message
          }, { emailId: email.email_id }).catch(() => {});
        }
      }
    });
    await Promise.all(workers);
    return { validated, aborted };
  }

  async recomputeJobQuality(jobId) {
    const rows = await this.repository.getJobQualityInputs(jobId);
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
    return {
      emails: emailBest.size,
      websiteEmails: websiteBest.size,
      businessEmails: businessBest.size
    };
  }

  async finalizeJob(jobId, control) {
    const job = await this.repository.getJob(jobId);
    if (!job || job.status !== 'running') return null;
    const validation = await this.validateJobEmails(jobId, control);
    if (validation.aborted || control.paused || this.stopping) return null;
    const current = await this.repository.getJob(jobId);
    if (!current || current.status !== 'running') return null;
    await this.recomputeJobQuality(jobId);
    const live = await this.repository.getJobLiveMetrics(jobId);
    const durationMs = Math.max(0, this.clock() - control.startedAt);
    const metrics = {
      ...live,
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
