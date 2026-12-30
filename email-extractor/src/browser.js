'use strict';

const { chromium } = require('playwright');
const { detectRestriction } = require('./fetcher');
const { chromiumLaunchOptions, installChromiumSecureDnsPolicy } = require('./doh-resolver');

class BrowserManager {
  constructor({ config, guard, chromiumImpl = chromium, logger = null }) {
    this.config = config;
    this.guard = guard;
    this.chromium = chromiumImpl;
    this.logger = logger;
    this.browser = null;
    this.launching = null;
    this.contexts = new Set();
  }

  async getBrowser() {
    if (this.browser?.isConnected()) return this.browser;
    if (!this.launching) {
      if (this.config.installChromiumDohPolicy !== false) installChromiumSecureDnsPolicy(this.config);
      const { options } = chromiumLaunchOptions(this.config, ['--disable-dev-shm-usage']);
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

  async fetchPage(rawUrl, { signal = null } = {}) {
    const started = Date.now();
    const browser = await this.getBrowser();
    const context = await browser.newContext({
      locale: this.config.browserLocale,
      acceptDownloads: false,
      serviceWorkers: 'block',
      javaScriptEnabled: true
    });
    this.contexts.add(context);
    const blockedRequests = [];
    let page = null;
    let onAbort = null;
    try {
      await context.route('**/*', async (route) => {
        const request = route.request();
        const url = request.url();
        if (!/^https?:/i.test(url)) {
          blockedRequests.push({ url: url.slice(0, 500), reason: 'unsupported_protocol' });
          return route.abort().catch(() => {});
        }
        const resourceType = request.resourceType();
        if (['image', 'media', 'font', 'stylesheet'].includes(resourceType)) {
          return route.abort().catch(() => {});
        }
        const validation = await this.guard.validateUrl(url);
        if (!validation.ok) {
          blockedRequests.push({ url: url.slice(0, 500), reason: validation.reason });
          return route.abort().catch(() => {});
        }
        return route.continue().catch(() => {});
      });
      page = await context.newPage();
      page.setDefaultNavigationTimeout(this.config.browserNavigationTimeoutMs);
      page.setDefaultTimeout(this.config.browserNavigationTimeoutMs);
      onAbort = () => {
        context.close().catch(() => {});
      };
      if (signal) {
        if (signal.aborted) onAbort();
        else signal.addEventListener('abort', onAbort, { once: true });
      }
      let response = null;
      try {
        response = await page.goto(rawUrl, { waitUntil: 'domcontentloaded', timeout: this.config.browserNavigationTimeoutMs });
        if (signal?.aborted) {
          return { ok: false, aborted: true, errorReason: 'aborted', temporary: true, finalUrl: rawUrl };
        }
        await page.waitForLoadState('networkidle', { timeout: Math.min(5000, this.config.browserNavigationTimeoutMs) }).catch(() => {});
        if (this.config.browserSettleMs > 0) await page.waitForTimeout(this.config.browserSettleMs);
      } catch (error) {
        if (signal?.aborted) {
          return { ok: false, aborted: true, errorReason: 'aborted', temporary: true, finalUrl: rawUrl };
        }
        return {
          ok: false,
          status: response ? response.status() : null,
          finalUrl: page.url() || rawUrl,
          errorReason: /timeout/i.test(error.message) ? 'timeout' : 'browser_error',
          errorMessage: error.message,
          temporary: true,
          elapsedMs: Date.now() - started,
          blockedRequests
        };
      }
      const status = response ? response.status() : null;
      const finalUrl = page.url();
      const html = await page.content().catch(() => '');
      const headers = response ? response.headers() : {};
      const restriction = detectRestriction(status, headers, html);
      const mainBlocked = blockedRequests.some((entry) => entry.url === rawUrl || entry.url === finalUrl);
      if (mainBlocked) {
        return {
          ok: false,
          status,
          finalUrl,
          errorReason: 'ssrf_blocked',
          errorMessage: 'Browser navigation was blocked by the SSRF guard',
          temporary: false,
          elapsedMs: Date.now() - started,
          blockedRequests
        };
      }
      if (restriction.restricted) {
        return {
          ok: false,
          status,
          finalUrl,
          html,
          restricted: true,
          restrictionReason: restriction.reason,
          errorReason: restriction.reason,
          errorMessage: `Restricted page (${restriction.reason})`,
          temporary: restriction.temporary,
          elapsedMs: Date.now() - started,
          blockedRequests
        };
      }
      if (status !== null && status >= 400) {
        return {
          ok: false,
          status,
          finalUrl,
          html,
          errorReason: status >= 500 ? 'server_error' : (status === 404 || status === 410 ? 'not_found' : 'http_error'),
          errorMessage: `HTTP ${status}`,
          temporary: status >= 500,
          elapsedMs: Date.now() - started,
          blockedRequests
        };
      }
      return {
        ok: true,
        status: status ?? 200,
        finalUrl,
        html,
        headers,
        fetchMethod: 'browser',
        elapsedMs: Date.now() - started,
        blockedRequests
      };
    } catch (error) {
      return {
        ok: false,
        status: null,
        finalUrl: rawUrl,
        errorReason: 'browser_error',
        errorMessage: error.message,
        temporary: true,
        elapsedMs: Date.now() - started,
        blockedRequests
      };
    } finally {
      if (onAbort) signal?.removeEventListener('abort', onAbort);
      this.contexts.delete(context);
      await context.close().catch(() => {});
    }
  }

  async close() {
    await Promise.all([...this.contexts].map((context) => context.close().catch(() => {})));
    this.contexts.clear();
    if (this.browser?.isConnected()) await this.browser.close().catch(() => {});
    this.browser = null;
  }
}

module.exports = { BrowserManager };
