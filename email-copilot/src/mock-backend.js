'use strict';

const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');

const START_STATUSES = new Set(['active', 'running']);

function createMockEmailCopilot({
  apiKey = 'test-key',
  copilots = [],
  now = () => new Date(),
  defaultQuota = null,
  quotas = {},
  stateFile = null
} = {}) {
  const normalizedQuotas = new Map();
  if (quotas instanceof Map) {
    for (const [id, limit] of quotas.entries()) {
      if (Number.isInteger(limit) && limit >= 0) normalizedQuotas.set(String(id), limit);
    }
  } else if (quotas && typeof quotas === 'object') {
    for (const [id, limit] of Object.entries(quotas)) {
      if (Number.isInteger(limit) && limit >= 0) normalizedQuotas.set(String(id), limit);
    }
  }
  const state = {
    copilots: copilots.map((item) => ({ ...item })),
    running: [],
    leads: [],
    complete: [],
    seen: new Map(),
    importedCount: new Map(),
    quotaRejectedCount: new Map(),
    quotas: normalizedQuotas,
    defaultQuota: Number.isInteger(defaultQuota) && defaultQuota >= 0 ? defaultQuota : null,
    statuses: new Map(),
    failure: null,
    failRoutes: new Map(),
    unauthorized: 0
  };

  function loadState() {
    if (!stateFile || !fs.existsSync(stateFile)) return;
    const raw = JSON.parse(fs.readFileSync(stateFile, 'utf8'));
    if (raw.seen && typeof raw.seen === 'object') {
      for (const [id, keys] of Object.entries(raw.seen)) {
        state.seen.set(id, new Set(Array.isArray(keys) ? keys : []));
      }
    }
    if (raw.importedCount && typeof raw.importedCount === 'object') {
      for (const [id, count] of Object.entries(raw.importedCount)) {
        if (Number.isInteger(count) && count >= 0) state.importedCount.set(id, count);
      }
    }
    if (raw.quotaRejectedCount && typeof raw.quotaRejectedCount === 'object') {
      for (const [id, count] of Object.entries(raw.quotaRejectedCount)) {
        if (Number.isInteger(count) && count >= 0) state.quotaRejectedCount.set(id, count);
      }
    }
    if (raw.quotas && typeof raw.quotas === 'object') {
      for (const [id, limit] of Object.entries(raw.quotas)) {
        if (Number.isInteger(limit) && limit >= 0) state.quotas.set(id, limit);
      }
    }
  }

  function persistState() {
    if (!stateFile) return;
    const dir = path.dirname(stateFile);
    if (!fs.existsSync(dir)) fs.mkdirSync(dir, { recursive: true });
    const snapshot = {
      seen: Object.fromEntries([...state.seen.entries()].map(([id, set]) => [id, [...set]])),
      importedCount: Object.fromEntries(state.importedCount.entries()),
      quotaRejectedCount: Object.fromEntries(state.quotaRejectedCount.entries()),
      quotas: Object.fromEntries(state.quotas.entries())
    };
    const tmp = `${stateFile}.tmp`;
    fs.writeFileSync(tmp, JSON.stringify(snapshot));
    fs.renameSync(tmp, stateFile);
  }

  loadState();

  function quotaFor(id) {
    const key = String(id);
    if (state.quotas.has(key)) return state.quotas.get(key);
    return state.defaultQuota;
  }

  function setQuota(id, limit) {
    const key = String(id);
    if (limit === null || limit === undefined) state.quotas.delete(key);
    else if (Number.isInteger(limit) && limit >= 0) state.quotas.set(key, limit);
    else throw new Error('Quota limit must be a non-negative integer or null');
  }

  function getQuotaState(id) {
    const key = String(id);
    const limit = quotaFor(key);
    const imported = state.importedCount.get(key) || 0;
    const quotaRejected = state.quotaRejectedCount.get(key) || 0;
    if (limit === null) {
      return { configured: false, limit: null, imported, quotaRejected, remaining: null, exhausted: false };
    }
    const remaining = Math.max(0, limit - imported);
    return { configured: true, limit, imported, quotaRejected, remaining, exhausted: remaining === 0 };
  }

  function setStatus(id, status) {
    state.statuses.set(String(id), status);
  }

  function setFailure(failure) {
    state.failure = failure;
  }

  function failRoute(pathIncludes, failure) {
    state.failRoutes.set(pathIncludes, failure);
  }

  function setCopilots(items) {
    state.copilots = items.map((item) => ({ ...item }));
  }

  function authorize(request) {
    const header = request.headers?.authorization || request.headers?.Authorization || '';
    if (header !== `Bearer ${apiKey}`) {
      state.unauthorized += 1;
      return false;
    }
    return true;
  }

  async function handler(request) {
    const url = new URL(request.url, 'http://mock.local');
    const parts = url.pathname.split('/').filter(Boolean);
    if (!authorize(request)) {
      return { status: 401, body: { error: 'UNAUTHORIZED', message: 'Invalid scraper API key' } };
    }
    if (state.failRoutes.get(url.pathname)) {
      const failure = state.failRoutes.get(url.pathname);
      const error = new Error(failure === 'timeout' ? 'The operation was aborted due to timeout' : 'socket hang up');
      error.name = failure === 'timeout' ? 'TimeoutError' : 'FetchError';
      throw error;
    }
    if (state.failure === 'network') {
      const error = new Error('socket hang up');
      error.name = 'FetchError';
      throw error;
    }
    if (state.failure === 'timeout') {
      const error = new Error('The operation was aborted due to timeout');
      error.name = 'TimeoutError';
      throw error;
    }
    if (parts.length === 1 && parts[0] === 'copilots' && request.method === 'GET') {
      return { status: 200, body: { data: state.copilots } };
    }
    if (parts.length === 3 && parts[0] === 'copilots' && parts[2] === 'running' && request.method === 'POST') {
      state.running.push({ id: parts[1], at: now().toISOString() });
      return { status: 200, body: { message: 'Copilot marked as running' } };
    }
    if (parts.length === 3 && parts[0] === 'copilots' && parts[2] === 'status' && request.method === 'GET') {
      const id = parts[1];
      const listed = state.copilots.find((item) => String(item.id) === id);
      const status = state.statuses.get(id) || listed?.status || 'running';
      const payload = { id: Number.isFinite(Number(id)) ? Number(id) : id, status };
      const q = getQuotaState(id);
      if (q.configured) {
        payload.quota = { limit: q.limit, imported: q.imported, remaining: q.remaining, exhausted: q.exhausted };
      }
      return { status: 200, body: payload };
    }
    if (parts.length === 3 && parts[0] === 'copilots' && parts[2] === 'complete' && request.method === 'POST') {
      state.complete.push({ id: parts[1], at: now().toISOString() });
      return { status: 200, body: { message: 'Copilot marked as completed' } };
    }
    if (parts.length === 3 && parts[0] === 'copilots' && parts[2] === 'leads' && request.method === 'POST') {
      const body = request.body || {};
      const leads = Array.isArray(body.leads) ? body.leads : [];
      if (state.failure === 'partial') {
        state.leads.push({ id: parts[1], leads, partial: true });
        return { status: 200, body: { imported: leads.length ? 1 : 0, duplicates: 0 } };
      }
      if (state.failure === 'ambiguous') {
        return { status: 200, body: { message: 'accepted some' } };
      }
      const id = parts[1];
      const seen = state.seen.get(id) || new Set();
      const limit = quotaFor(id);
      const alreadyImported = state.importedCount.get(id) || 0;
      let remaining = limit === null ? Infinity : Math.max(0, limit - alreadyImported);
      let imported = 0;
      let duplicates = 0;
      let quotaRejected = 0;
      for (const lead of leads) {
        const key = `${String(lead.email || '').toLowerCase()}|${String(lead.companyName || '').toLowerCase()}`;
        if (seen.has(key)) {
          duplicates += 1;
        } else if (remaining <= 0) {
          quotaRejected += 1;
        } else {
          seen.add(key);
          imported += 1;
          remaining -= 1;
        }
      }
      state.seen.set(id, seen);
      state.importedCount.set(id, alreadyImported + imported);
      if (quotaRejected > 0) {
        state.quotaRejectedCount.set(id, (state.quotaRejectedCount.get(id) || 0) + quotaRejected);
      }
      persistState();
      if (limit === null) {
        state.leads.push({ id, leads, imported, duplicates });
        return { status: 200, body: { imported, duplicates } };
      }
      const quotaRemaining = Math.max(0, limit - (alreadyImported + imported));
      const quotaExhausted = quotaRemaining === 0;
      state.leads.push({ id, leads, imported, duplicates, quotaRejected, quotaExhausted });
      return {
        status: 200,
        body: {
          imported,
          duplicates,
          quotaRejected,
          quotaExhausted,
          quotaLimit: limit,
          quotaRemaining
        }
      };
    }
    return { status: 404, body: { error: 'NOT_FOUND', message: 'Unknown mock route' } };
  }

  async function fetchImpl(url, options = {}) {
    const parsed = new URL(url);
    const request = {
      url: `${parsed.pathname}${parsed.search}`,
      method: options.method || 'GET',
      headers: options.headers || {},
      body: options.body ? JSON.parse(options.body) : undefined
    };
    const result = await handler(request);
    return {
      status: result.status,
      async text() {
        return JSON.stringify(result.body);
      }
    };
  }

  function listen(port = 3019) {
    const server = http.createServer(async (req, res) => {
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      const raw = Buffer.concat(chunks).toString('utf8');
      let body;
      if (raw) {
        try { body = JSON.parse(raw); } catch { body = {}; }
      }
      try {
        const result = await handler({
          url: req.url,
          method: req.method,
          headers: req.headers,
          body
        });
        res.writeHead(result.status, { 'content-type': 'application/json' });
        res.end(JSON.stringify(result.body));
      } catch (error) {
        res.writeHead(502, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ error: 'MOCK_FAILURE', message: error.message }));
      }
    });
    return new Promise((resolve) => server.listen(port, '127.0.0.1', () => resolve(server)));
  }

  return {
    fetchImpl, state, setStatus, setFailure, setCopilots, setQuota, getQuotaState,
    failRoute, listen, START_STATUSES
  };
}

async function main() {
  const port = Number(process.env.EMAIL_COPILOT_MOCK_PORT || 3019);
  const apiKey = process.env.SCRAPER_API_KEY || 'test-key';
  const rawDefaultQuota = process.env.MOCK_BACKEND_LEAD_QUOTA;
  const defaultQuota = rawDefaultQuota !== undefined && rawDefaultQuota !== '' ? Number(rawDefaultQuota) : null;
  let quotas = {};
  if (process.env.MOCK_BACKEND_LEAD_QUOTAS) {
    try { quotas = JSON.parse(process.env.MOCK_BACKEND_LEAD_QUOTAS); } catch { quotas = {}; }
  }
  const stateFile = process.env.MOCK_BACKEND_STATE_FILE || null;
  const mock = createMockEmailCopilot({
    apiKey,
    defaultQuota: Number.isInteger(defaultQuota) && defaultQuota >= 0 ? defaultQuota : null,
    quotas,
    stateFile,
    copilots: [{
      id: 42,
      status: 'active',
      targetAudience: { searchQuery: 'Gardening', country: 'Netherlands', city: '', locations: [] },
      subscription: { id: 7, planId: 'starter', limits: { emailsPerMonth: 1000 }, usage: { emailsRemaining: 875 } }
    }]
  });
  const server = await mock.listen(port);
  console.log(JSON.stringify({
    mock: true,
    url: `http://127.0.0.1:${port}`,
    apiKeyConfigured: Boolean(apiKey),
    defaultQuota,
    stateFileConfigured: Boolean(stateFile)
  }));
  await new Promise(() => {});
}

if (require.main === module) {
  main().catch((error) => {
    console.error(error);
    process.exitCode = 1;
  });
}

module.exports = { createMockEmailCopilot };
