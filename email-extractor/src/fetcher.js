'use strict';

const { fetch } = require('undici');
const { createSafeDispatcher, SsrfError } = require('./security');

function parseRetryAfter(value) {
  if (!value) return null;
  const numeric = Number(value);
  if (Number.isFinite(numeric) && numeric >= 0) return Math.round(numeric * 1000);
  const date = Date.parse(value);
  if (Number.isFinite(date)) return Math.max(0, date - Date.now());
  return null;
}

function decodeBody(buffer, contentType) {
  let charset = 'utf-8';
  const match = /charset\s*=\s*["']?([^;"'\s]+)/i.exec(contentType || '');
  if (match) charset = match[1].trim().toLowerCase();
  if (charset === 'iso-8859-1' || charset === 'latin1') charset = 'windows-1252';
  try {
    const decoder = new TextDecoder(charset, { fatal: false });
    return decoder.decode(buffer).replace(/^\uFEFF/, '');
  } catch {
    return new TextDecoder('utf-8', { fatal: false }).decode(buffer).replace(/^\uFEFF/, '');
  }
}

function detectRestriction(status, headers, html) {
  if (status === 429) {
    return { restricted: true, reason: 'rate_limited', temporary: true };
  }
  const cfMitigated = String(headers['cf-mitigated'] || '').toLowerCase();
  if (cfMitigated.includes('challenge')) {
    return { restricted: true, reason: 'captcha', temporary: false };
  }
  if (status === 401 || status === 403) {
    return { restricted: true, reason: 'access_restricted', temporary: false };
  }
  const sample = String(html || '').slice(0, 12000);
  const titleMatch = /<title[^>]*>([\s\S]*?)<\/title>/i.exec(sample);
  const title = (titleMatch ? titleMatch[1] : '').replace(/\s+/g, ' ').trim();
  const captchaTitle = /captcha|verify you are human|are you a robot|just a moment|attention required|checking your browser|robot check/i.test(title);
  if (/(captcha|just a moment|attention required|access denied|access restricted|verify you are human|are you a robot|robot check|too many requests|request blocked)/i.test(title)) {
    return { restricted: true, reason: captchaTitle ? 'captcha' : 'access_restricted', temporary: false };
  }
  if (/(cf-challenge|challenge-platform|cf_chl_opt|__cf_chl|cf-browser-verification|checking your browser before accessing)/i.test(sample)) {
    return { restricted: true, reason: 'captcha', temporary: false };
  }
  if (status === 503 && /(rate limit|too many requests|service unavailable)/i.test(sample.slice(0, 1000))) {
    return { restricted: true, reason: 'rate_limited', temporary: true };
  }
  return { restricted: false, reason: null, temporary: false };
}

function isTlsError(error) {
  const code = String(error?.code || error?.cause?.code || '');
  return /CERT|TLS|SSL|SELF_SIGNED|UNABLE_TO_VERIFY|ERR_TLS|DEPTH_ZERO/i.test(code);
}

function categorizeFetchError(error) {
  if (error instanceof SsrfError) {
    return {
      reason: error.reason === 'dns_resolution_failed' ? 'dns_error' : 'ssrf_blocked',
      temporary: Boolean(error.temporary),
      detail: error.detail
    };
  }
  const cause = error?.cause;
  if (cause instanceof SsrfError) {
    return {
      reason: cause.reason === 'dns_resolution_failed' ? 'dns_error' : 'ssrf_blocked',
      temporary: Boolean(cause.temporary),
      detail: cause.detail
    };
  }
  const code = String(error?.code || cause?.code || '');
  if (error?.name === 'TimeoutError' || error?.name === 'AbortError' ||
      ['UND_ERR_CONNECT_TIMEOUT', 'UND_ERR_HEADERS_TIMEOUT', 'UND_ERR_BODY_TIMEOUT', 'ETIMEDOUT', 'ECONNABORTED'].includes(code)) {
    return { reason: error?.name === 'AbortError' ? 'aborted' : 'timeout', temporary: true, detail: code || error.message };
  }
  if (isTlsError(error)) {
    return { reason: 'tls_error', temporary: true, detail: code || error.message };
  }
  if (['ENOTFOUND', 'EAI_AGAIN'].includes(code)) {
    return { reason: 'dns_error', temporary: true, detail: code };
  }
  if (['ECONNREFUSED', 'ECONNRESET', 'EPIPE', 'UND_ERR_SOCKET', 'EHOSTUNREACH', 'ENETUNREACH'].includes(code)) {
    return { reason: 'network_error', temporary: true, detail: code };
  }
  return { reason: 'network_error', temporary: true, detail: code || error?.message || 'fetch_failed' };
}

function isHtmlContentType(contentType) {
  const lower = String(contentType || '').toLowerCase();
  if (!lower) return true;
  return lower.includes('text/html') || lower.includes('application/xhtml+xml') || lower.includes('text/plain');
}

class HttpFetcher {
  constructor({ config, guard, dispatcher = null, fetchImpl = fetch }) {
    this.config = config;
    this.guard = guard;
    this.fetchImpl = fetchImpl;
    this.dispatcher = dispatcher || createSafeDispatcher(guard, { connectTimeoutMs: config.connectTimeoutMs });
    this.ownsDispatcher = !dispatcher;
  }

  async close() {
    if (this.ownsDispatcher && this.dispatcher?.close) {
      await this.dispatcher.close().catch(() => {});
    }
  }

  async fetchPage(rawUrl, { signal = null, onRateLimit = null } = {}) {
    const started = Date.now();
    let attemptUrl = rawUrl;
    let fallback = false;
    let result = await this._fetchAttempt(attemptUrl, { signal, onRateLimit });
    if (!result.ok && !result.aborted && !result.restricted &&
        result.temporary && result.errorReason !== 'ssrf_blocked' &&
        this.config.httpFallbackToHttp && /^https:\/\//i.test(rawUrl) &&
        ['tls_error', 'network_error', 'timeout'].includes(result.errorReason)) {
      fallback = true;
      attemptUrl = rawUrl.replace(/^https:\/\//i, 'http://');
      const second = await this._fetchAttempt(attemptUrl, { signal, onRateLimit });
      if (second.ok || second.status) {
        second.schemeFallbackFrom = rawUrl;
        result = second;
      }
    }
    result.elapsedMs = Date.now() - started;
    result.fallbackTried = fallback;
    return result;
  }

  async _fetchAttempt(rawUrl, { signal = null, onRateLimit = null } = {}) {
    const redirectChain = [];
    let currentUrl = rawUrl;
    for (let redirectCount = 0; redirectCount <= this.config.maxRedirects; redirectCount += 1) {
      const validation = await this.guard.validateUrl(currentUrl);
      if (!validation.ok) {
        return {
          ok: false,
          status: null,
          finalUrl: currentUrl,
          redirectChain,
          errorReason: validation.reason === 'dns_resolution_failed' ? 'dns_error' : 'ssrf_blocked',
          errorDetail: validation.detail || validation.reason,
          errorMessage: `Blocked URL ${currentUrl}: ${validation.reason}`,
          temporary: Boolean(validation.temporary),
          restricted: false,
          cacheable: false
        };
      }
      const timeoutSignal = AbortSignal.timeout(this.config.requestTimeoutMs);
      const combinedSignal = signal ? AbortSignal.any([signal, timeoutSignal]) : timeoutSignal;
      let response;
      try {
        response = await this.fetchImpl(currentUrl, {
          method: 'GET',
          redirect: 'manual',
          dispatcher: this.dispatcher,
          signal: combinedSignal,
          headers: {
            'user-agent': this.config.userAgent,
            accept: 'text/html,application/xhtml+xml,text/plain;q=0.9,*/*;q=0.1',
            'accept-language': 'en;q=0.9,fr;q=0.8,ar;q=0.7,*;q=0.5'
          }
        });
      } catch (error) {
        if (signal?.aborted) {
          return {
            ok: false, status: null, finalUrl: currentUrl, redirectChain,
            aborted: true, errorReason: 'aborted', temporary: true, cacheable: false
          };
        }
        const categorized = categorizeFetchError(error);
        return {
          ok: false,
          status: null,
          finalUrl: currentUrl,
          redirectChain,
          errorReason: categorized.reason,
          errorDetail: categorized.detail || null,
          errorMessage: error.message,
          temporary: categorized.temporary,
          restricted: false,
          cacheable: false
        };
      }

      const status = response.status;
      const headers = {};
      for (const [key, value] of response.headers.entries()) headers[key.toLowerCase()] = value;
      if (status >= 300 && status < 400 && headers.location) {
        let nextUrl;
        try {
          nextUrl = new URL(headers.location, currentUrl).toString();
        } catch {
          await response.body?.cancel?.().catch(() => {});
          return {
            ok: false, status, finalUrl: currentUrl, redirectChain,
            errorReason: 'invalid_redirect', errorMessage: `Invalid redirect location: ${headers.location}`,
            temporary: false, cacheable: false
          };
        }
        redirectChain.push({ from: currentUrl, to: nextUrl, status });
        if (redirectCount >= this.config.maxRedirects) {
          await response.body?.cancel?.().catch(() => {});
          return {
            ok: false, status, finalUrl: nextUrl, redirectChain,
            errorReason: 'too_many_redirects', errorMessage: `Exceeded ${this.config.maxRedirects} redirects`,
            temporary: false, cacheable: false
          };
        }
        await response.body?.cancel?.().catch(() => {});
        currentUrl = nextUrl;
        continue;
      }

      const contentType = headers['content-type'] || '';
      const contentLength = Number(headers['content-length'] || 0);
      const retryAfterMs = parseRetryAfter(headers['retry-after']);

      if (status === 429) {
        onRateLimit?.(retryAfterMs);
        await response.body?.cancel?.().catch(() => {});
        return {
          ok: false, status, finalUrl: currentUrl, redirectChain, headers, contentType,
          restricted: true, restrictionReason: 'rate_limited', errorReason: 'rate_limited',
          errorMessage: 'HTTP 429 rate limited', temporary: true, retryAfterMs,
          retryable: true, cacheable: false
        };
      }

      if (contentLength && contentLength > this.config.maxResponseBytes) {
        await response.body?.cancel?.().catch(() => {});
        return {
          ok: false, status, finalUrl: currentUrl, redirectChain, headers, contentType,
          errorReason: 'response_too_large',
          errorMessage: `Response exceeds ${this.config.maxResponseBytes} bytes`,
          temporary: false, cacheable: false
        };
      }

      if (!isHtmlContentType(contentType) && status < 400) {
        await response.body?.cancel?.().catch(() => {});
        return {
          ok: false, status, finalUrl: currentUrl, redirectChain, headers, contentType,
          errorReason: 'unsupported_content_type',
          errorMessage: `Unsupported content type: ${contentType || 'unknown'}`,
          temporary: false, skipped: true, cacheable: false
        };
      }

      let html = null;
      let bytes = 0;
      try {
        if (response.body) {
          const reader = response.body.getReader();
          const chunks = [];
          let total = 0;
          while (true) {
            const { done, value } = await reader.read();
            if (done) break;
            total += value.byteLength;
            if (total > this.config.maxResponseBytes) {
              await reader.cancel().catch(() => {});
              return {
                ok: false, status, finalUrl: currentUrl, redirectChain, headers, contentType,
                errorReason: 'response_too_large',
                errorMessage: `Response exceeds ${this.config.maxResponseBytes} bytes`,
                temporary: false, cacheable: false
              };
            }
            chunks.push(Buffer.from(value));
          }
          const buffer = Buffer.concat(chunks, total);
          bytes = buffer.length;
          if (isHtmlContentType(contentType) || status >= 400) {
            html = decodeBody(buffer, contentType);
          }
        }
      } catch (error) {
        if (signal?.aborted) {
          return {
            ok: false, status, finalUrl: currentUrl, redirectChain,
            aborted: true, errorReason: 'aborted', temporary: true, cacheable: false
          };
        }
        return {
          ok: false, status, finalUrl: currentUrl, redirectChain, headers, contentType,
          errorReason: 'response_read_error', errorMessage: error.message,
          temporary: true, cacheable: false
        };
      }

      const restriction = detectRestriction(status, headers, html);
      if (restriction.restricted) {
        if (restriction.reason === 'rate_limited') onRateLimit?.(retryAfterMs);
        return {
          ok: false,
          status,
          finalUrl: currentUrl,
          redirectChain,
          headers,
          contentType,
          html,
          bytes,
          restricted: true,
          restrictionReason: restriction.reason,
          errorReason: restriction.reason,
          errorMessage: `Restricted response (${restriction.reason})`,
          temporary: restriction.temporary,
          retryAfterMs,
          retryable: restriction.temporary,
          cacheable: false
        };
      }

      if (status >= 500) {
        return {
          ok: false, status, finalUrl: currentUrl, redirectChain, headers, contentType, html, bytes,
          errorReason: 'server_error', errorMessage: `HTTP ${status}`,
          temporary: true, retryable: true, cacheable: false
        };
      }
      if (status >= 400) {
        return {
          ok: false, status, finalUrl: currentUrl, redirectChain, headers, contentType, html, bytes,
          errorReason: status === 404 || status === 410 ? 'not_found' : 'http_error',
          errorMessage: `HTTP ${status}`,
          temporary: false, retryable: false, cacheable: false
        };
      }
      return {
        ok: true,
        status,
        finalUrl: currentUrl,
        redirectChain,
        headers,
        contentType,
        html: html || '',
        bytes,
        restricted: false,
        temporary: false,
        cacheable: true
      };
    }
    return {
      ok: false, status: null, finalUrl: currentUrl, redirectChain,
      errorReason: 'too_many_redirects', errorMessage: 'Redirect limit exceeded',
      temporary: false, cacheable: false
    };
  }
}

module.exports = {
  HttpFetcher,
  detectRestriction,
  categorizeFetchError,
  parseRetryAfter,
  isHtmlContentType
};
