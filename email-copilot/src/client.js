'use strict';

const { DependencyError } = require('./errors');

function redact(text, secret) {
  const value = String(text || '');
  if (!secret) return value;
  return value.split(secret).join('[redacted]');
}

function createHttp({ fetchImpl = globalThis.fetch, timeoutMs = 30000, secret = '' } = {}) {
  if (typeof fetchImpl !== 'function') throw new Error('A fetch implementation is required');

  async function request(method, url, { body, headers = {}, accepted = [200, 201] } = {}) {
    let response;
    try {
      response = await fetchImpl(url, {
        method,
        headers: {
          accept: 'application/json',
          ...(body === undefined ? {} : { 'content-type': 'application/json' }),
          ...headers
        },
        body: body === undefined ? undefined : JSON.stringify(body),
        signal: AbortSignal.timeout(timeoutMs)
      });
    } catch (error) {
      const errorCode = error?.code || error?.cause?.code || null;
      const timeout = error?.name === 'TimeoutError' || error?.name === 'AbortError' ||
        errorCode === 'ETIMEDOUT' || errorCode === 'UND_ERR_HEADERS_TIMEOUT' ||
        errorCode === 'UND_ERR_BODY_TIMEOUT';
      throw new DependencyError(redact(`${method} ${url} failed: ${error.message}`, secret), {
        code: timeout ? 'DEPENDENCY_TIMEOUT' : 'DEPENDENCY_UNAVAILABLE',
        statusCode: timeout ? 504 : 503,
        retryable: true,
        details: { errorCode }
      });
    }
    const text = await response.text();
    let parsed = null;
    if (text) {
      try { parsed = JSON.parse(text); } catch { parsed = { raw: text.slice(0, 500) }; }
    }
    if (!accepted.includes(response.status)) {
      const message = parsed?.message || parsed?.error || `HTTP ${response.status}`;
      const isTimeoutStatus = response.status === 408 || response.status === 504;
      throw new DependencyError(redact(`${method} ${url} returned ${response.status}: ${message}`, secret), {
        code: isTimeoutStatus
          ? 'DEPENDENCY_TIMEOUT'
          : (response.status === 401 || response.status === 403 ? 'REMOTE_UNAUTHORIZED' : 'DEPENDENCY_HTTP'),
        statusCode: response.status,
        retryable: response.status >= 500 || response.status === 429 || response.status === 408,
        details: { status: response.status }
      });
    }
    return parsed;
  }

  return { request };
}

function createRemoteClient({ config, fetchImpl }) {
  const http = createHttp({ fetchImpl, timeoutMs: config.requestTimeoutMs, secret: config.apiKey });
  const headers = { authorization: `Bearer ${config.apiKey}` };
  const root = config.baseUrl;

  return {
    listCopilots() {
      return http.request('GET', `${root}/copilots`, { headers });
    },
    markRunning(externalId) {
      return http.request('POST', `${root}/copilots/${encodeURIComponent(externalId)}/running`, { headers });
    },
    submitLeads(externalId, leads) {
      return http.request('POST', `${root}/copilots/${encodeURIComponent(externalId)}/leads`, {
        headers,
        body: { leads }
      });
    },
    getStatus(externalId) {
      return http.request('GET', `${root}/copilots/${encodeURIComponent(externalId)}/status`, { headers });
    },
    markComplete(externalId) {
      return http.request('POST', `${root}/copilots/${encodeURIComponent(externalId)}/complete`, { headers });
    }
  };
}

function createSchedulerClient({ config, fetchImpl }) {
  const http = createHttp({ fetchImpl, timeoutMs: config.requestTimeoutMs });
  const root = config.schedulerUrl;

  return {
    async registerCopilot(body) {
      return http.request('POST', `${root}/copilots`, { body, accepted: [200, 201] });
    },
    async getCopilot(copilotId) {
      try {
        return await http.request('GET', `${root}/copilots/${encodeURIComponent(copilotId)}`);
      } catch (error) {
        if (error.statusCode === 404) return null;
        throw error;
      }
    },
    listLeads(copilotId, { limit = 200, afterEmailId = null } = {}) {
      const query = new URLSearchParams({ order: 'email_id', limit: String(limit) });
      if (afterEmailId) query.set('afterEmailId', afterEmailId);
      return http.request('GET', `${root}/copilots/${encodeURIComponent(copilotId)}/leads?${query}`);
    },
    async getLeadRevision(copilotId) {
      try {
        return await http.request('GET', `${root}/copilots/${encodeURIComponent(copilotId)}/leads/revision`);
      } catch (error) {
        if (error.statusCode === 404) return null;
        throw error;
      }
    },
    async pauseCopilot(copilotId) {
      try {
        return await http.request('POST', `${root}/copilots/${encodeURIComponent(copilotId)}/pause`, { accepted: [200, 202] });
      } catch (error) {
        if (error.statusCode === 409) return { accepted: true, already: true };
        throw error;
      }
    },
    async resumeCopilot(copilotId) {
      try {
        return await http.request('POST', `${root}/copilots/${encodeURIComponent(copilotId)}/resume`, { accepted: [200, 202] });
      } catch (error) {
        if (error.statusCode === 409) return { accepted: true, already: true };
        throw error;
      }
    },
    async completeCopilot(copilotId, { reason = 'quota_reached' } = {}) {
      return http.request('POST', `${root}/copilots/${encodeURIComponent(copilotId)}/complete`, {
        body: reason ? { reason } : {},
        accepted: [200, 202]
      });
    }
  };
}

function createExtractorClient({ config, fetchImpl }) {
  const http = createHttp({ fetchImpl, timeoutMs: config.requestTimeoutMs });
  return {
    async getBusiness(businessId) {
      if (!businessId) return null;
      try {
        return await http.request('GET', `${config.extractorUrl}/businesses/${encodeURIComponent(businessId)}/emails?limit=1`);
      } catch (error) {
        if (error.statusCode === 404) return null;
        throw error;
      }
    }
  };
}

module.exports = { createRemoteClient, createSchedulerClient, createExtractorClient, redact };
