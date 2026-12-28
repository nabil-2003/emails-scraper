'use strict';

const http = require('node:http');

const START_STATUSES = new Set(['active', 'running']);

function createMockEmailCopilot({ apiKey = 'test-key', copilots = [], now = () => new Date() } = {}) {
  const state = {
    copilots: copilots.map((item) => ({ ...item })),
    running: [],
    leads: [],
    complete: [],
    seen: new Map(),
    statuses: new Map(),
    failure: null,
    failRoutes: new Map(),
    unauthorized: 0
  };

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
      return { status: 200, body: { id: Number.isFinite(Number(id)) ? Number(id) : id, status } };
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
      const seen = state.seen.get(parts[1]) || new Set();
      let imported = 0;
      let duplicates = 0;
      for (const lead of leads) {
        const key = `${String(lead.email || '').toLowerCase()}|${String(lead.companyName || '').toLowerCase()}`;
        if (seen.has(key)) duplicates += 1;
        else {
          seen.add(key);
          imported += 1;
        }
      }
      state.seen.set(parts[1], seen);
      state.leads.push({ id: parts[1], leads, imported, duplicates });
      return { status: 200, body: { imported, duplicates } };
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

  return { fetchImpl, state, setStatus, setFailure, setCopilots, failRoute, listen, START_STATUSES };
}

async function main() {
  const port = Number(process.env.EMAIL_COPILOT_MOCK_PORT || 3019);
  const apiKey = process.env.SCRAPER_API_KEY || 'test-key';
  const mock = createMockEmailCopilot({
    apiKey,
    copilots: [{
      id: 42,
      status: 'active',
      targetAudience: { searchQuery: 'Gardening', country: 'Netherlands', city: '', locations: [] },
      subscription: { id: 7, planId: 'starter', limits: { emailsPerMonth: 1000 }, usage: { emailsRemaining: 875 } }
    }]
  });
  const server = await mock.listen(port);
  console.log(JSON.stringify({ mock: true, url: `http://127.0.0.1:${port}`, apiKeyConfigured: Boolean(apiKey) }));
  await new Promise(() => {});
}

if (require.main === module) {
  main().catch((error) => {
    console.error(error);
    process.exitCode = 1;
  });
}

module.exports = { createMockEmailCopilot };
