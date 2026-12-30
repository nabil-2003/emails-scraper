'use strict';

const { createHash } = require('node:crypto');
const { chromiumLaunchOptions, installChromiumSecureDnsPolicy } = require('../../email-extractor/src/doh-resolver');

class ProviderRestrictionError extends Error {
  constructor(message, restriction = 'provider_restriction') {
    super(message);
    this.name = 'ProviderRestrictionError';
    this.restriction = restriction;
  }
}

class SearchInterruptedError extends Error {
  constructor(message = 'The worker was paused') {
    super(message);
    this.name = 'SearchInterruptedError';
  }
}

class BrowserSearchError extends Error {
  constructor(message, reason = 'browser_failure', options = {}) {
    super(message, { cause: options.cause });
    this.name = 'BrowserSearchError';
    this.reason = reason;
  }
}

class BrowserManager {
  constructor(config, chromium) {
    this.config = config;
    this.chromium = chromium;
    this.browser = null;
    this.launching = null;
    this.contexts = new Set();
    this.detailContexts = new Set();
    this.idleDetailPages = [];
    this.maxIdleDetailPages = Math.max(0, Number(config.maxIdleDetailPages ?? Math.min(2, config.detailConcurrency || 1)));
    this.maxDetailPagesPerContext = Math.max(1, Number(config.maxDetailPagesPerContext ?? 25));
  }

  async getBrowser() {
    if (this.browser?.isConnected()) return this.browser;
    if (!this.launching) {
      if (this.config.installChromiumDohPolicy !== false) installChromiumSecureDnsPolicy(this.config);
      const { options } = chromiumLaunchOptions(this.config);
      this.launching = this.chromium.launch(options).then((browser) => {
        this.browser = browser;
        browser.once('disconnected', () => {
          if (this.browser === browser) this.browser = null;
        });
        return browser;
      }).finally(() => {
        this.launching = null;
      });
    }
    return this.launching;
  }

  async createPage() {
    const browser = await this.getBrowser();
    const context = await browser.newContext({
      locale: this.config.locale,
      acceptDownloads: false,
      serviceWorkers: 'block'
    });
    this.contexts.add(context);
    const page = await context.newPage();
    page.setDefaultNavigationTimeout(this.config.navigationTimeoutMs);
    page.setDefaultTimeout(this.config.loadingTimeoutMs);
    return {
      page,
      close: async () => {
        this.contexts.delete(context);
        await context.close().catch(() => {});
      }
    };
  }

  async borrowDetailPage() {
    while (this.idleDetailPages.length) {
      const idle = this.idleDetailPages.pop();
      if (idle && this.detailContexts.has(idle.context) && !idle.page?.isClosed?.()) {
        idle.uses = (idle.uses || 0) + 1;
        return idle;
      }
      await idle?.close?.().catch(() => {});
    }
    const browser = await this.getBrowser();
    const context = await browser.newContext({
      locale: this.config.locale,
      acceptDownloads: false,
      serviceWorkers: 'block'
    });
    this.detailContexts.add(context);
    const page = await context.newPage();
    page.setDefaultNavigationTimeout(this.config.detailNavigationTimeoutMs || this.config.navigationTimeoutMs);
    page.setDefaultTimeout(this.config.detailLoadingTimeoutMs || this.config.loadingTimeoutMs);
    return {
      page,
      context,
      uses: 1,
      close: async () => {
        this.detailContexts.delete(context);
        await context.close().catch(() => {});
      }
    };
  }

  releaseDetailPage(session) {
    if (!session || !this.detailContexts.has(session.context)) return;
    if (session.page?.isClosed?.() ||
        (session.uses || 0) >= this.maxDetailPagesPerContext ||
        this.idleDetailPages.length >= this.maxIdleDetailPages) {
      void session.close().catch(() => {});
      return;
    }
    this.idleDetailPages.push(session);
  }

  async interruptDetailPages() {
    const idle = this.idleDetailPages.splice(0);
    await Promise.all(idle.map((session) => session.close().catch(() => {})));
    await Promise.all([...this.detailContexts].map((context) => context.close().catch(() => {})));
    this.detailContexts.clear();
  }

  async interruptActivePages() {
    await Promise.all([...this.contexts].map((context) => context.close().catch(() => {})));
    this.contexts.clear();
  }

  async close() {
    await this.interruptActivePages();
    await this.interruptDetailPages();
    if (this.browser?.isConnected()) await this.browser.close();
    this.browser = null;
  }
}

function buildMapsSearchUrl(job) {
  const search = `https://www.google.com/maps/search/${encodeURIComponent(job.searchQuery)}`;
  if (job.requestedViewport) {
    const { center, zoom } = job.requestedViewport;
    if (validCoordinates(center) && Number.isInteger(zoom) && zoom >= 2 && zoom <= 20) {
      return `${search}/@${center.latitude},${center.longitude},${zoom}z?hl=en`;
    }
  }
  const box = normalizeBounds(job.boundingBox);
  const center = box
    ? boundsCenter(box)
    : validCoordinates(job.coordinates)
      ? job.coordinates
      : null;
  if (!center) return `${search}?hl=en`;
  const zoom = box ? zoomForBounds(box) : 14;
  return `${search}/@${center.latitude},${center.longitude},${zoom}z?hl=en`;
}

async function runGoogleMapsSearch({
  browserManager,
  config,
  job,
  onBusiness,
  onDuplicate,
  onScroll,
  shouldPause
}) {
  if (shouldPause()) throw new SearchInterruptedError();
  let session;
  try {
    session = await browserManager.createPage();
  } catch (error) {
    throw new BrowserSearchError(`Could not launch Chromium: ${error.message}`, 'browser_failure', {
      cause: error
    });
  }
  const { page } = session;
  const networkFailures = [];
  const observed = new Set();
  const duplicatesRecorded = new Set();
  let scrollIterations = 0;
  let lastProgressAt = Date.now();
  let previousScrollTop = null;
  const finish = (...args) => ({ ...result(...args), actualViewport: page.url() });

  page.on('requestfailed', (request) => {
    const url = request.url();
    const resourceType = request.resourceType();
    const error = request.failure()?.errorText || 'request_failed';
    if (isTransientRequestAbort(error)) return;
    if (['document', 'xhr', 'fetch'].includes(resourceType) &&
        /google\.(?:com|[a-z.]+)\/(?:maps|search)|maps\.googleapis\.com/i.test(url)) {
      networkFailures.push({
        url: url.slice(0, 500),
        error
      });
    }
  });
  page.on('response', (response) => {
    const request = response.request();
    const resourceType = request.resourceType();
    if ([403, 429].includes(response.status()) &&
        ['document', 'xhr', 'fetch'].includes(resourceType) &&
        /google\.(?:com|[a-z.]+)\/(?:maps|search)|maps\.googleapis\.com/i.test(response.url())) {
      networkFailures.push({
        url: response.url().slice(0, 500),
        error: `HTTP ${response.status()}`
      });
    }
  });

  try {
    if (shouldPause()) throw new SearchInterruptedError();
    await page.goto(buildMapsSearchUrl(job), { waitUntil: 'domcontentloaded' });
    await rejectOptionalConsent(page);
    await waitForInitialState(page, config.loadingTimeoutMs);
    const initial = await inspectPage(page);
    throwIfRestricted(initial);
    if (initial.emptyResults) {
      return finish('empty_results', false, scrollIterations, networkFailures);
    }

    while (true) {
      if (shouldPause()) throw new SearchInterruptedError();
      const state = await inspectPage(page);
      throwIfRestricted(state);
      if (state.emptyResults) {
        return finish(
          observed.size ? 'explicit_end_of_results' : 'empty_results',
          false,
          scrollIterations,
          networkFailures
        );
      }
      if (!state.feedAvailable) {
        if (networkFailures.length) {
          throw new BrowserSearchError(
            'Google Maps results could not load after a network request failed.',
            'network_failure'
          );
        }
        throw new BrowserSearchError(
          'Google Maps did not expose a results feed or an explicit empty-results state.',
          'loading_timeout'
        );
      }

      const businesses = await extractVisibleBusinesses(page, job);
      let newListings = 0;
      for (const business of businesses) {
        if (observed.has(business.listingId)) {
          if (!duplicatesRecorded.has(business.listingId)) {
            duplicatesRecorded.add(business.listingId);
            await onDuplicate();
          }
          continue;
        }
        observed.add(business.listingId);
        const inserted = await onBusiness(business);
        if (inserted) newListings += 1;
        lastProgressAt = Date.now();
      }
      if (state.endOfResults) {
        return finish('explicit_end_of_results', false, scrollIterations, networkFailures);
      }

      const before = await feedMetrics(page);
      if (previousScrollTop === null) previousScrollTop = before?.scrollTop ?? 0;
      await page.evaluate(() => {
        const feed = document.querySelector('[role="feed"]');
        if (!feed) return;
        const distance = Math.max(feed.clientHeight * 0.8, 400);
        feed.scrollBy(0, distance);
      });
      scrollIterations += 1;
      await onScroll();
      await waitForLoadingToSettle(page, config.loadingTimeoutMs);
      await page.waitForTimeout(config.scrollSettleMs);

      const afterState = await inspectPage(page);
      throwIfRestricted(afterState);
      if (afterState.emptyResults) {
        return finish(
          observed.size ? 'explicit_end_of_results' : 'empty_results',
          false,
          scrollIterations,
          networkFailures
        );
      }
      if (afterState.endOfResults) continue;

      const after = await feedMetrics(page);
      const moved = after && (
        after.scrollTop > previousScrollTop ||
        after.scrollHeight > (before?.scrollHeight || 0)
      );
      if (newListings > 0 || moved) lastProgressAt = Date.now();
      previousScrollTop = after?.scrollTop ?? previousScrollTop;
      if (Date.now() - lastProgressAt >= config.stagnationTimeoutMs) {
        return finish(
          'scroll_stagnation',
          true,
          scrollIterations,
          networkFailures,
          'The results feed stopped making observable progress without an explicit end marker.'
        );
      }
      if (shouldPause()) throw new SearchInterruptedError();
    }
  } catch (error) {
    if (error instanceof ProviderRestrictionError ||
        error instanceof SearchInterruptedError ||
        error instanceof BrowserSearchError) {
      throw error;
    }
    if (shouldPause()) throw new SearchInterruptedError();
    const pageState = await inspectPage(page).catch(() => null);
    if (pageState) throwIfRestricted(pageState);
    if (networkFailures.length) {
      throw new BrowserSearchError(
        `Google Maps search was interrupted by a network failure: ${error.message}`,
        'network_failure',
        { cause: error }
      );
    }
    throw new BrowserSearchError(`Google Maps page failed: ${error.message}`, 'browser_failure', {
      cause: error
    });
  } finally {
    await session.close();
  }
}

async function rejectOptionalConsent(page) {
  if (!/consent\.google\./i.test(page.url())) return;
  const reject = page.getByRole('button', { name: /reject all/i }).first();
  if (await reject.isVisible().catch(() => false)) {
    await reject.click();
    await page.waitForLoadState('domcontentloaded').catch(() => {});
    return;
  }
  throw new ProviderRestrictionError(
    'Google consent is required, but no reject-all choice was available.',
    'consent_required'
  );
}

async function waitForInitialState(page, timeoutMs) {
  try {
    await page.waitForFunction(() => {
      const body = document.body?.innerText?.toLowerCase() || '';
      return document.querySelector('[role="feed"]') ||
        /no results|no places|couldn.t find|reached the end of the list|unusual traffic|captcha|robot check|verify you are/.test(body) ||
        /\/sorry\//.test(location.pathname);
    }, null, { timeout: timeoutMs });
  } catch (error) {
    throw new BrowserSearchError(
      `Google Maps results did not become ready within ${timeoutMs} ms.`,
      'loading_timeout',
      { cause: error }
    );
  }
}

async function waitForLoadingToSettle(page, timeoutMs) {
  const spinner = page.locator(
    '[role="progressbar"], [aria-label*="Loading"], [aria-label*="loading"]'
  ).first();
  if (!await spinner.isVisible().catch(() => false)) return;
  try {
    await spinner.waitFor({ state: 'hidden', timeout: timeoutMs });
  } catch (error) {
    const state = await inspectPage(page).catch(() => null);
    if (state) throwIfRestricted(state);
    throw new BrowserSearchError(
      `Google Maps remained in a loading state for ${timeoutMs} ms.`,
      'loading_timeout',
      { cause: error }
    );
  }
}

async function inspectPage(page) {
  return page.evaluate(() => {
    const text = document.body?.innerText || '';
    const lower = text.toLowerCase();
    const url = location.href;
    return {
      url,
      text: text.slice(0, 25000),
      feedAvailable: Boolean(document.querySelector('[role="feed"]')),
      endOfResults: /you.ve reached the end of the list|end of the list/.test(lower),
      emptyResults: /no results found|no places found|couldn.t find.*results|try a different search/.test(lower),
      restricted: /unusual traffic|captcha|robot check|verify you are|automated queries|access denied/.test(lower) ||
        /\/sorry\//i.test(new URL(url).pathname)
    };
  });
}

function throwIfRestricted(state) {
  if (!state?.restricted) return;
  const text = (state.text || '').toLowerCase();
  const restriction = /captcha|robot check|verify you are/.test(text)
    ? 'captcha'
    : /unusual traffic|automated queries/.test(text)
      ? 'unusual_traffic'
      : /consent\.google\./i.test(state.url || '')
        ? 'consent_required'
        : 'provider_access_restricted';
  throw new ProviderRestrictionError(
    'Google Maps displayed an access restriction. The worker will pause without attempting to bypass it.',
    restriction
  );
}

async function feedMetrics(page) {
  return page.evaluate(() => {
    const feed = document.querySelector('[role="feed"]');
    if (!feed) return null;
    return {
      scrollTop: feed.scrollTop,
      scrollHeight: feed.scrollHeight,
      clientHeight: feed.clientHeight
    };
  });
}

async function extractVisibleBusinesses(page, job) {
  const rawItems = await page.locator(
    '[role="feed"] a.hfpxzc, [role="feed"] a[href*="/maps/place/"], [role="feed"] a[href*="query_place_id="]'
  ).evaluateAll((anchors) => anchors.map((anchor) => {
    const card = anchor.closest('[role="article"]') ||
      anchor.closest('[data-result-index]') ||
      anchor.closest('.Nv2PK') ||
      anchor.parentElement?.parentElement ||
      anchor;
    const heading = card.querySelector('[role="heading"], .qBF1Pd, .fontHeadlineSmall');
    const externalLinks = [...card.querySelectorAll('a[href]')]
      .map((link) => ({ href: link.href, label: link.getAttribute('aria-label') || link.innerText || '' }));
    const websiteLink = externalLinks.find(({ href }) => {
      try {
        const host = new URL(href).hostname;
        return /^https?:$/.test(new URL(href).protocol) &&
          !/(^|\.)google\./i.test(host) &&
          !/(^|\.)googleusercontent\.com$/i.test(host);
      } catch {
        return false;
      }
    });
    const labelled = [...card.querySelectorAll('[aria-label]')]
      .map((node) => node.getAttribute('aria-label') || '');
    const address = labelled.find((value) => /^address[:\s]/i.test(value)) ||
      card.querySelector('[data-item-id*="address"]')?.getAttribute('aria-label') ||
      null;
    const category = labelled.find((value) => /^category[:\s]/i.test(value)) ||
      card.querySelector('[data-item-id*="category"]')?.getAttribute('aria-label') ||
      null;
    const phoneLink = card.querySelector('a[href^="tel:"]');
    const phoneLabel = [...card.querySelectorAll('[aria-label]')]
      .map((node) => node.getAttribute('aria-label') || '')
      .find((value) => /^phone[:\s]/i.test(value));
    const text = card.innerText || '';
    const phone = phoneLink?.getAttribute('href')?.slice(4) ||
      phoneLabel ||
      null;
    return {
      name: heading?.innerText || anchor.getAttribute('aria-label') || anchor.innerText || '',
      url: anchor.href,
      website: websiteLink?.href || null,
      phone,
      address,
      category,
      cardText: text.slice(0, 4000)
    };
  }));
  return rawItems
    .map((item) => normalizeBusiness(item, job))
    .filter(Boolean);
}

function normalizeBusiness(raw, job) {
  const companyName = normalizeText(raw.name);
  if (!companyName) return null;
  let mapsUrl;
  try {
    mapsUrl = new URL(raw.url);
  } catch {
    return null;
  }
  if (!/(^|\.)google\.[a-z.]+$/i.test(mapsUrl.hostname) ||
      !mapsUrl.pathname.includes('/maps/')) return null;
  mapsUrl.hash = '';
  const googleMapsUrl = mapsUrl.toString();
  const placeId = extractPlaceId(googleMapsUrl);
  const listingId = placeId || createStableListingId(googleMapsUrl);
  const coordinates = extractPlaceCoordinates(googleMapsUrl);
  return {
    listingId,
    placeId,
    companyName,
    googleMapsUrl,
    website: normalizeWebsite(raw.website),
    phoneNumber: extractPhoneNumber(raw.phone) || extractPhoneNumber(raw.cardText),
    address: normalizeLabel(raw.address, 'address'),
    businessCategory: normalizeLabel(raw.category, 'category'),
    latitude: coordinates?.latitude ?? null,
    longitude: coordinates?.longitude ?? null,
    sourceQuery: job.searchQuery,
    searchJobId: job.jobId,
    extractedAt: new Date().toISOString(),
    rawDetails: { cardText: normalizeText(raw.cardText) }
  };
}

function extractPhoneNumber(value) {
  const candidates = String(value || '').match(/(?:\+\d[\d\s().-]{5,}\d|\d[\d\s().-]{5,}\d)/g) || [];
  return candidates.reverse().find((candidate) => {
    const digits = candidate.replace(/\D/g, '');
    return digits.length >= 7 && digits.length <= 15;
  })?.trim() || null;
}

function extractPlaceId(url) {
  try {
    const parsed = new URL(url);
    const queryId = parsed.searchParams.get('query_place_id') ||
      parsed.searchParams.get('place_id');
    if (queryId) return queryId;
  } catch {
    return null;
  }
  const match = url.match(/!1s(ChI[A-Za-z0-9_-]+|0x[0-9a-f]+:0x[0-9a-f]+)/i) ||
    url.match(/[?&]query_place_id=([^&]+)/i);
  return match ? decodeURIComponent(match[1]) : null;
}

function extractPlaceCoordinates(url) {
  const match = url.match(/!3d(-?\d+(?:\.\d+)?)!4d(-?\d+(?:\.\d+)?)/);
  if (!match) return null;
  const latitude = Number(match[1]);
  const longitude = Number(match[2]);
  return validCoordinates({ latitude, longitude }) ? { latitude, longitude } : null;
}

function createStableListingId(url) {
  const parsed = new URL(url);
  const stable = `${parsed.hostname}${parsed.pathname}${parsed.searchParams.get('query') || ''}`;
  return `url:${createHash('sha256').update(stable).digest('hex')}`;
}

function normalizeWebsite(value) {
  if (!value) return null;
  try {
    const url = new URL(value);
    return ['http:', 'https:'].includes(url.protocol) ? url.toString() : null;
  } catch {
    return null;
  }
}

function normalizeLabel(value, label) {
  if (!value) return null;
  const text = normalizeText(value);
  return text.replace(new RegExp(`^${label}[:\\s]*`, 'i'), '').trim() || null;
}

function normalizeText(value) {
  if (!value) return null;
  const text = String(value).replace(/\s+/g, ' ').trim();
  return text || null;
}

function normalizeBounds(bounds) {
  if (!bounds) return null;
  const normalized = {
    north: Number(bounds.north),
    south: Number(bounds.south),
    east: Number(bounds.east),
    west: Number(bounds.west)
  };
  if (Object.values(normalized).some((value) => !Number.isFinite(value)) ||
      normalized.north < normalized.south) return null;
  return normalized;
}

function boundsCenter(bounds) {
  const east = bounds.east < bounds.west ? bounds.east + 360 : bounds.east;
  let longitude = (bounds.west + east) / 2;
  if (longitude > 180) longitude -= 360;
  return {
    latitude: (bounds.north + bounds.south) / 2,
    longitude
  };
}

function zoomForBounds(bounds) {
  const longitudeSpan = Math.min(
    360,
    bounds.east < bounds.west
      ? bounds.east + 360 - bounds.west
      : bounds.east - bounds.west
  );
  const latitudeSpan = bounds.north - bounds.south;
  const span = Math.max(longitudeSpan, latitudeSpan, 0.001);
  return Math.max(2, Math.min(18, Math.floor(Math.log2(360 / span)) + 1));
}

function validCoordinates(value) {
  return value &&
    Number.isFinite(Number(value.latitude)) &&
    Number.isFinite(Number(value.longitude)) &&
    Number(value.latitude) >= -90 &&
    Number(value.latitude) <= 90 &&
    Number(value.longitude) >= -180 &&
    Number(value.longitude) <= 180;
}

function result(terminationReason, completenessUncertain, scrollIterations, networkFailures, message) {
  return {
    terminationReason,
    completenessUncertain,
    scrollIterations,
    networkFailures,
    ...(message ? { message } : {})
  };
}

function isTransientRequestAbort(error) {
  return /ERR_ABORTED|NS_BINDING_ABORTED/i.test(error);
}

module.exports = {
  BrowserManager,
  BrowserSearchError,
  ProviderRestrictionError,
  SearchInterruptedError,
  buildMapsSearchUrl,
  extractPhoneNumber,
  isTransientRequestAbort,
  runGoogleMapsSearch,
  extractPlaceId,
  extractPlaceCoordinates,
  normalizeBusiness,
  normalizeLabel,
  normalizeText,
  normalizeBounds,
  boundsCenter,
  zoomForBounds,
  validCoordinates,
  throwIfRestricted
};
