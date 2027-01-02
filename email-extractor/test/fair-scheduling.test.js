'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { Semaphore } = require('../src/concurrency');
const { EmailExtractorRepository } = require('../src/repository');
const { ExtractionService } = require('../src/service');
const { socialPageInScope, socialProfileScope } = require('../src/social-scope');
const { compareWebsiteClaim, replenishWebsites, FairWebsiteSlots, WEBSITE_CLAIM_ORDER } = require('../src/website-workers');

function gate() {
  let resolve;
  const promise = new Promise((done) => { resolve = done; });
  return { promise, resolve };
}

function page(id, url) {
  return { page_task_id: id, normalized_url: url, lease_generation: 2, depth: 0, page_kind: 'homepage', metadata: {} };
}

function serviceFor(repository, extras = {}) {
  const service = Object.create(ExtractionService.prototype);
  Object.assign(service, {
    clock: () => Date.parse('2026-01-01T00:00:00Z'),
    stopping: false,
    leaseSeconds: 120,
    config: { workerId: 'worker-1', maxAttempts: 3, browserFallback: true },
    stats: { cooperativeYields: 0, socialPagesSkipped: 0, pagesFetchedBrowser: 0, cacheHits: 0 },
    logger: null,
    repository,
    jobControls: new Map(),
    ...extras
  });
  return service;
}

test('released website slots rotate to a newer job under continuous older-job contention', async () => {
  const slots = new FairWebsiteSlots(1);
  const signal = new AbortController().signal;
  const first = await slots.acquire('older', signal);
  const order = [];
  const olderAgain = slots.acquire('older', signal).then(release => {
    order.push('older');
    release();
  });
  const newer = slots.acquire('newer', signal).then(release => {
    order.push('newer');
    release();
  });
  first();
  await Promise.all([olderAgain, newer]);
  assert.deepEqual(order, ['newer', 'older']);
  assert.equal(slots.available, 1);
});

test('one job fills free website capacity without a fixed delay between fast claims', async () => {
  const slots = new FairWebsiteSlots(4);
  const controller = new AbortController();
  const tasks = [1, 2, 3, 4];
  let releaseWorkers;
  const workersHeld = new Promise(resolve => { releaseWorkers = resolve; });
  let started = 0;
  let allStarted;
  const ready = new Promise(resolve => { allStarted = resolve; });
  const work = replenishWebsites({ capacity: 4,
    acquireSlot: () => slots.acquire('fast-job', controller.signal),
    claim: async count => tasks.splice(0, count),
    shouldStop: () => false, idle: async () => false, onActive() {},
    process: async () => {
      started += 1;
      if (started === 4) allStarted();
      await workersHeld;
    }
  });
  try {
    await Promise.race([ready, new Promise((_, reject) => setTimeout(() => reject(new Error('capacity did not fill')), 1000))]);
    assert.equal(slots.available, 0);
  } finally {
    releaseWorkers();
    await work;
  }
  assert.equal(slots.available, 4);
});

test('recovered jobs release reservations when database claims return empty or throw', async () => {
  const slots = new FairWebsiteSlots(20);
  const controller = new AbortController();
  const jobs = Array.from({ length: 37 }, (_, index) => `recovered-${index}`);
  const firstReservations = await Promise.all(jobs.slice(0, 20).map(job => slots.acquire(job, controller.signal)));
  assert.equal(slots.available, 0);
  firstReservations.forEach(release => release());
  const remainingReservations = await Promise.all(jobs.slice(20).map(job => slots.acquire(job, controller.signal)));
  remainingReservations.forEach(release => release());
  assert.equal(slots.available, 20);

  for (const claim of [async () => [], async () => { throw new Error('claim failed'); }]) {
    let error;
    await replenishWebsites({ capacity: 20, acquireSlot: () => slots.acquire('claim-job', controller.signal),
      claim, shouldStop: () => false, process: async () => {}, onActive() {}, idle: async () => false
    }).catch(value => { error = value; });
    assert.equal(Boolean(error), claim.toString().includes('throw'));
    assert.equal(slots.available, 20);
  }
});

test('claim order visits unprocessed websites before a large site and does not starve it', () => {
  const large = {
    task_id: 'large', pages_completed: 800, updated_at: '2026-01-01T00:00:00Z', is_social: false
  };
  const freshSocial = {
    task_id: 'social-new', pages_completed: 0, updated_at: '2026-01-03T00:00:00Z', is_social: true
  };
  const freshSite = {
    task_id: 'site-new', pages_completed: 0, updated_at: '2026-01-03T00:00:00Z', is_social: false
  };
  const olderVisited = {
    task_id: 'older', pages_completed: 3, updated_at: '2026-01-01T00:00:00Z', is_social: false
  };
  const newerVisited = {
    task_id: 'newer', pages_completed: 3, updated_at: '2026-01-02T00:00:00Z', is_social: false
  };
  const ordered = [large, freshSocial, freshSite, newerVisited].sort(compareWebsiteClaim).map((task) => task.task_id);
  assert.deepEqual(ordered, ['site-new', 'social-new', 'large', 'newer']);
  const resumed = [large, olderVisited, newerVisited].sort(compareWebsiteClaim).map((task) => task.task_id);
  assert.deepEqual(resumed, ['large', 'older', 'newer']);
  const rotated = [
    { ...large, updated_at: '2026-01-04T00:00:00Z' },
    { ...newerVisited, updated_at: '2026-01-03T00:00:00Z' },
    olderVisited
  ].sort(compareWebsiteClaim).map((task) => task.task_id);
  assert.deepEqual(rotated, ['older', 'newer', 'large']);
});

test('a newer queued job is admitted while twenty older jobs wait on retry timing', async () => {
  const entered = [];
  const statuses = new Map();
  const service = serviceFor({
    markJobRunning: async (jobId) => { statuses.set(jobId, 'running'); return { job_id: jobId, status: 'running', filters: {} }; },
    getJob: async (jobId) => ({ status: statuses.get(jobId) || 'running' }),
    getJobTaskCounts: async () => ({ websites_pending: 1, websites_running: 0, websites_deferred: 1,
      next_website_attempt_at: '2026-01-01T00:01:00Z' }),
    updateJobStatus: async () => true
  }, { stopping: false, processJob: async (job, control) => {
    entered.push(control);
    await new Promise(resolve => setTimeout(resolve, 5));
    statuses.set(job.job_id, 'completed');
  } });
  await Promise.all(Array.from({ length: 21 }, (_, index) => service.runJob(`job-${index}`)));
  assert.equal(entered.length, 21);
});

test('claim SQL uses the fair order and restart recovery keeps queues and checkpoints', async () => {
  const sql = [];
  const pool = {
    query: async (text) => {
      sql.push(text);
      return { rows: [{ job_id: 'job-1' }], rowCount: 1 };
    }
  };
  const repository = new EmailExtractorRepository(pool);
  await repository.claimWebsiteTasks('job-1', 2, 'worker-1', 120);
  await repository.recoverJobs({ force: true });
  assert.match(sql[0], new RegExp(WEBSITE_CLAIM_ORDER.replace(/[()]/g, '\\$&')));
  assert.doesNotMatch(sql[0], /ORDER BY is_social ASC, normalized_url ASC/);
  const recovery = sql.slice(1).join('\n');
  assert.match(recovery, /page_tasks/);
  assert.match(recovery, /status = 'pending'/);
  assert.doesNotMatch(recovery, /DELETE/i);
  assert.doesNotMatch(recovery, /checkpoint\s*=/);
});

test('a large website yields one page while others wait and resumes without completing', async () => {
  const pages = [page('p1', 'https://large.example/'), page('p2', 'https://large.example/contact')];
  const calls = [];
  const repository = {
    listOpenPageTasks: async () => [],
    getJob: async () => ({ status: 'running' }),
    renewWebsiteTaskLease: async () => true,
    claimNextPageTask: async () => pages.shift() || null,
    getPageTaskCounts: async () => ({
      total: 2, pending: pages.length, running: 0, deferred: 0, completed: 1, failed: 0, skipped: 0
    }),
    getNextPageTaskDueAt: async () => null,
    getWebsiteTaskEmailsFound: async () => 0,
    updateWebsiteTaskProgress: async (_id, patch) => { calls.push(['progress', patch.checkpoint]); return true; },
    releaseWebsiteTask: async (_id, patch) => { calls.push(['release', patch]); return true; },
    countEligibleWebsiteTasks: async () => 1062,
    completeWebsiteTask: async () => { calls.push(['complete']); }
  };
  const service = serviceFor(repository, {
    processPageTask: async (_job, _task, pageTask) => { calls.push(['page', pageTask.page_task_id]); },
    finishWebsiteTask: async () => { calls.push(['finish']); }
  });
  const task = {
    task_id: 'large', website_id: 'web-large', normalized_url: 'https://large.example',
    lease_generation: 4, checkpoint: { resumed: true }, metrics: {}
  };
  await service.processWebsiteTask({ job_id: 'job-1' }, task, { paused: false, abort: new AbortController() });
  assert.deepEqual(calls.filter((call) => call[0] === 'page'), [['page', 'p1']]);
  assert.equal(calls.some((call) => call[0] === 'finish' || call[0] === 'complete'), false);
  const release = calls.find((call) => call[0] === 'release');
  assert.equal(release[1].decrementAttempt, true);
  assert.equal(release[1].leaseGeneration, 4);
  const checkpoint = calls.find((call) => call[0] === 'progress')[1];
  assert.equal(checkpoint.yieldReason, 'fair_share');
  assert.equal(checkpoint.resumed, true);
  assert.equal(checkpoint.lastPageTaskId, 'p1');
  assert.equal(pages[0].page_task_id, 'p2');
  assert.equal(service.stats.cooperativeYields, 1);
});

test('a large website keeps the slot when no other website is waiting', async () => {
  const pages = [page('p1', 'https://large.example/a'), page('p2', 'https://large.example/b')];
  const calls = [];
  const repository = {
    listOpenPageTasks: async () => [],
    getJob: async () => ({ status: 'running' }),
    renewWebsiteTaskLease: async () => true,
    claimNextPageTask: async () => pages.shift() || null,
    getPageTaskCounts: async () => ({
      total: 2, pending: 0, running: 0, deferred: 0, completed: 2, failed: 0, skipped: 0
    }),
    getWebsiteTaskEmailsFound: async () => 0,
    updateWebsiteTaskProgress: async () => true,
    releaseWebsiteTask: async () => { calls.push('release'); return true; },
    countEligibleWebsiteTasks: async () => 0
  };
  const service = serviceFor(repository, {
    processPageTask: async (_job, _task, pageTask) => { calls.push(pageTask.page_task_id); },
    finishWebsiteTask: async () => { calls.push('finish'); }
  });
  await service.processWebsiteTask(
    { job_id: 'job-1' },
    { task_id: 'large', website_id: 'web', normalized_url: 'https://large.example', lease_generation: 1, checkpoint: {}, metrics: {} },
    { paused: false, abort: new AbortController() }
  );
  assert.deepEqual(calls, ['p1', 'p2', 'finish']);
});

test('browser and domain waits release the website slot instead of occupying it', async () => {
  const calls = [];
  const repository = {
    listOpenPageTasks: async () => [],
    getJob: async () => ({ status: 'running' }),
    renewWebsiteTaskLease: async () => true,
    claimNextPageTask: async () => page('p1', 'https://slow.example/'),
    getPageTaskCounts: async () => ({ total: 1, pending: 1, running: 0, deferred: 0, completed: 0, failed: 0, skipped: 0 }),
    getNextPageTaskDueAt: async () => '2026-01-01T00:00:01.000Z',
    getWebsiteTaskEmailsFound: async () => 0,
    completeWebsiteTask: async (_id, patch) => { calls.push(patch); return patch; }
  };
  const service = serviceFor(repository, {
    processPageTask: async () => ({ deferred: true, retryAfterMs: 1000 }),
    finishWebsiteTask: async () => { calls.push('finish'); }
  });
  await service.processWebsiteTask(
    { job_id: 'job-1' },
    { task_id: 'slow', website_id: 'web', normalized_url: 'https://slow.example', lease_generation: 1, checkpoint: {}, metrics: {} },
    { paused: false, abort: new AbortController() }
  );
  assert.equal(calls[0].status, 'deferred');
  assert.equal(calls.includes('finish'), false);

  let domainReleased = false;
  let fetched = false;
  const busy = serviceFor({}, {
    reserveDomain: () => ({ release() { domainReleased = true; } }),
    browserPool: new Semaphore(1),
    browserManager: { fetchPage: async () => { fetched = true; } },
    domainScheduler: { recordSuccess() {}, recordRateLimit() {} }
  });
  busy.browserPool.tryAcquire();
  const deferred = await busy.fetchWithBrowser('https://instagram.com/acme', 'instagram.com', { abort: new AbortController() });
  assert.equal(deferred.reason, 'browser_busy');
  assert.equal(deferred.deferred, true);
  assert.equal(domainReleased, true);
  assert.equal(fetched, false);
});

test('free capacity is filled by unprocessed websites while a slow website remains active', async () => {
  const tasks = [
    { task_id: 'large', pages_completed: 40, updated_at: '2026-01-01T00:00:00Z', is_social: false, status: 'pending' },
    { task_id: 'new-a', pages_completed: 0, updated_at: '2026-01-02T00:00:00Z', is_social: false, status: 'pending' },
    { task_id: 'new-b', pages_completed: 0, updated_at: '2026-01-02T00:01:00Z', is_social: false, status: 'pending' },
    { task_id: 'new-c', pages_completed: 0, updated_at: '2026-01-02T00:02:00Z', is_social: true, status: 'pending' }
  ];
  const started = [];
  const slow = gate();
  const third = gate();
  const releaseWorkers = gate();
  const loop = replenishWebsites({
    capacity: 2,
    claim: async (slots) => tasks.filter((task) => task.status === 'pending').sort(compareWebsiteClaim).slice(0, slots).map((task) => {
      task.status = 'running';
      return task.task_id;
    }),
    shouldStop: () => false,
    idle: async () => false,
    onActive() {},
    process: async (id) => {
      started.push(id);
      const task = tasks.find((item) => item.task_id === id);
      if (id === 'large') {
        await slow.promise;
      } else if (id === 'new-a') {
        task.status = 'completed';
        task.pages_completed = 1;
        return;
      }
      if (started.filter((item) => item !== 'large').length === 3) third.resolve();
      await releaseWorkers.promise;
      task.status = 'completed';
      task.pages_completed = Math.max(1, task.pages_completed);
    }
  });
  try {
    await third.promise;
    assert.deepEqual(started.filter((id) => id !== 'large'), ['new-a', 'new-b', 'new-c']);
    assert.equal(started.includes('large'), false);
  } finally {
    releaseWorkers.resolve();
    slow.resolve();
  }
  await loop;
});

test('social crawling stays on the business profile and its contact pages', () => {
  const instagram = socialProfileScope('https://www.Instagram.com/Dr.Example');
  assert.equal(socialPageInScope(instagram, 'https://instagram.com/dr.example'), true);
  assert.equal(socialPageInScope(instagram, 'https://instagram.com/dr.example/about'), true);
  assert.equal(socialPageInScope(instagram, 'https://instagram.com/explore'), false);
  assert.equal(socialPageInScope(instagram, 'https://instagram.com/p/ABC123'), false);
  assert.equal(socialPageInScope(instagram, 'https://instagram.com/other'), false);
  assert.equal(socialPageInScope(instagram, 'https://instagram.com/dr.example/reels'), false);
  assert.equal(socialPageInScope(instagram, 'https://instagram.com/drexample'), false);

  const facebook = socialProfileScope('https://facebook.com/pages/Health/Clinique-Atlas');
  assert.equal(socialPageInScope(facebook, 'https://m.facebook.com/pages/Health/Clinique-Atlas/about'), true);
  assert.equal(socialPageInScope(facebook, 'https://facebook.com/pages/Health/Clinique-Atlas/about_contact_and_basic_info'), true);
  assert.equal(socialPageInScope(facebook, 'https://facebook.com/watch'), false);
  assert.equal(socialPageInScope(facebook, 'https://facebook.com/marketplace'), false);

  const profile = socialProfileScope('https://facebook.com/profile.php?id=99');
  assert.equal(socialPageInScope(profile, 'https://facebook.com/profile.php?id=99&sk=about'), true);
  assert.equal(socialPageInScope(profile, 'https://facebook.com/profile.php?id=100'), false);

  const whatsapp = socialProfileScope('https://wa.me/212600000000');
  assert.equal(socialPageInScope(whatsapp, 'https://wa.me/212600000000'), true);
  assert.equal(socialPageInScope(whatsapp, 'https://wa.me/212611111111'), false);
  assert.equal(socialPageInScope(whatsapp, 'https://wa.me/212600000000/about'), false);

  const root = socialProfileScope('https://facebook.com');
  assert.equal(socialPageInScope(root, 'https://facebook.com'), true);
  assert.equal(socialPageInScope(root, 'https://facebook.com/about'), false);
  assert.equal(socialProfileScope('https://clinique.ma/contact'), null);

  const service = serviceFor({});
  const website = { normalized_url: 'https://instagram.com/acme' };
  assert.equal(service.acceptDiscoveredLink(website, {
    url: 'https://instagram.com/explore', pageKind: 'contact', anchorText: 'Contact'
  }), false);
  assert.equal(service.acceptDiscoveredLink(website, { url: 'https://instagram.com/acme/about', pageKind: 'about' }), true);
  assert.equal(service.acceptDiscoveredLink(
    { normalized_url: 'https://clinique.ma' },
    { url: 'https://clinique.ma/contact', pageKind: 'contact' }
  ), true);
});

test('existing out-of-scope social pages are skipped and in-scope pages stay queued', async () => {
  const skipped = [];
  const repository = {
    listOpenPageTasks: async () => [
      { page_task_id: 'profile', normalized_url: 'https://instagram.com/acme' },
      { page_task_id: 'about', normalized_url: 'https://instagram.com/acme/about' },
      { page_task_id: 'explore', normalized_url: 'https://instagram.com/explore' },
      { page_task_id: 'post', normalized_url: 'https://instagram.com/p/ABC' }
    ],
    skipPageTasks: async (ids, reason) => { skipped.push({ ids, reason }); return ids.length; },
    updateWebsiteTaskProgress: async () => true,
    recordAnomaly: async (_jobId, code, details) => { skipped.push({ code, details }); }
  };
  const service = serviceFor(repository);
  const count = await service.skipOutsideSocialProfile(
    { job_id: 'job-1' },
    {
      task_id: 'social', website_id: 'web', normalized_url: 'https://instagram.com/acme',
      lease_generation: 1, checkpoint: {}
    }
  );
  assert.equal(count, 2);
  assert.deepEqual(skipped[0].ids, ['explore', 'post']);
  assert.equal(skipped[0].reason, 'outside_social_profile');
  assert.equal(skipped[1].code, 'social_scope_skipped');
  assert.equal(service.stats.socialPagesSkipped, 2);
});

test('discovered social links outside the profile are not enqueued', async () => {
  const inserted = [];
  const service = serviceFor({
    createPageTask: async (row) => { inserted.push(row.normalizedUrl); return { inserted: true }; }
  });
  const count = await service.enqueueDiscoveredLinks(
    { job_id: 'job-1' },
    { task_id: 'social', website_id: 'web', normalized_url: 'https://instagram.com/acme' },
    { normalized_url: 'https://instagram.com/acme', depth: 0 },
    [
      { url: 'https://instagram.com/acme/about', priority: 80, pageKind: 'about', reason: 'keyword:about' },
      { url: 'https://instagram.com/explore', priority: 25, pageKind: 'contact', reason: 'nav_or_footer_link', anchorText: 'Contact' },
      { url: 'https://facebook.com/acme', priority: 25, pageKind: 'other', reason: 'nav_or_footer_link' }
    ]
  );
  assert.equal(count, 1);
  assert.deepEqual(inserted, ['https://instagram.com/acme/about']);
});
