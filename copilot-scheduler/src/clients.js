'use strict';

const { DependencyError, dependencyErrorFromResponse } = require('./errors');

function redactSecrets(value) {
  return String(value || '')
    .replace(/Bearer\s+[A-Za-z0-9._\-~+/=]+/gi, 'Bearer [redacted]')
    .replace(/([?&](?:api[_-]?key|token|password|secret)=)[^&\s]+/gi, '$1[redacted]');
}

function queryString(params = {}) {
  const search = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value === undefined || value === null || value === '') continue;
    search.set(key, String(value));
  }
  const text = search.toString();
  return text ? `?${text}` : '';
}

function createClients({ config, fetchImpl = globalThis.fetch, logger = null }) {
  if (typeof fetchImpl !== 'function') {
    throw new Error('A fetch implementation is required for downstream service clients');
  }

  async function request(service, baseUrl, method, route, { body, timeoutMs = config.requestTimeoutMs } = {}) {
    const url = `${baseUrl}${route}`;
    let response;
    try {
      response = await fetchImpl(url, {
        method,
        headers: {
          accept: 'application/json',
          ...(body === undefined ? {} : { 'content-type': 'application/json' })
        },
        body: body === undefined ? undefined : JSON.stringify(body),
        signal: AbortSignal.timeout(timeoutMs)
      });
    } catch (error) {
      const errorCode = error?.code || error?.cause?.code || null;
      const timeout = error?.name === 'TimeoutError' || error?.name === 'AbortError' ||
        errorCode === 'ETIMEDOUT' || errorCode === 'UND_ERR_HEADERS_TIMEOUT' ||
        errorCode === 'UND_ERR_BODY_TIMEOUT';
      const code = timeout ? 'DEPENDENCY_TIMEOUT' : 'DEPENDENCY_UNAVAILABLE';
      logger?.warn?.({
        service, method, route: redactSecrets(route), timeoutMs, errorCode, classifiedCode: code,
        retryable: true, err: redactSecrets(error?.message || String(error))
      }, 'Downstream service request failed');
      throw new DependencyError(`${service} ${route} request failed: ${error.message}`, {
        code,
        statusCode: timeout ? 504 : 503,
        service,
        retryable: true,
        cause: error
      });
    }
    let value;
    const text = await response.text();
    if (text) {
      try {
        value = JSON.parse(text);
      } catch {
        value = { raw: text.slice(0, 500) };
      }
    } else {
      value = {};
    }
    if (!response.ok) {
      const error = dependencyErrorFromResponse(service, route, response, value);
      logger?.warn?.({ service, route, status: response.status, code: error.dependsOnCode }, 'Downstream service returned an error');
      throw error;
    }
    return value;
  }

  function createClient(service, baseUrl) {
    return {
      health: () => request(service, baseUrl, 'GET', '/health')
    };
  }

  const geographicBase = config.geographicUrl;
  const geographic = {
    ...createClient('geographic-discovery', geographicBase),
    discover: ({ country, refresh = false }) =>
      request('geographic-discovery', geographicBase, 'POST', '/discover', {
        body: { country, refresh }
      }),
    discoverCity: ({ city, country }) =>
      request('geographic-discovery', geographicBase, 'POST', '/discover/city', {
        body: country ? { city, country } : { city }
      }),
    getJobStatus: (jobId) =>
      request('geographic-discovery', geographicBase, 'GET', `/discover/${jobId}/status`),
    getCityStatus: (jobId) =>
      request('geographic-discovery', geographicBase, 'GET',
        `/discover/city/${encodeURIComponent(jobId)}/status`),
    getAnomalies: (jobId, { limit = 100, offset = 0 } = {}) =>
      request('geographic-discovery', geographicBase, 'GET',
        `/discover/${jobId}/anomalies${queryString({ limit, offset })}`)
  };

  const plannerBase = config.plannerUrl;
  const planner = {
    ...createClient('search-planner', plannerBase),
    createPlan: ({ country, city, keywords }) =>
      request('search-planner', plannerBase, 'POST', '/plans', {
        body: city ? { country, city, keywords } : { country, keywords }
      }),
    getPlan: (planId) =>
      request('search-planner', plannerBase, 'GET', `/plans/${planId}`),
    pausePlan: (planId) =>
      request('search-planner', plannerBase, 'POST', `/plans/${planId}/pause`),
    resumePlan: (planId) =>
      request('search-planner', plannerBase, 'POST', `/plans/${planId}/resume`),
    getJobs: (planId, { limit = 100, offset = 0 } = {}) =>
      request('search-planner', plannerBase, 'GET',
        `/plans/${planId}/jobs${queryString({ limit, offset })}`),
    getAnomalies: (planId, { limit = 100, offset = 0 } = {}) =>
      request('search-planner', plannerBase, 'GET',
        `/plans/${planId}/anomalies${queryString({ limit, offset })}`)
  };

  const workerBase = config.mapsWorkerUrl;
  const mapsWorker = {
    ...createClient('maps-worker', workerBase),
    status: () => request('maps-worker', workerBase, 'GET', '/worker/status'),
    detailMetrics: (planId) => request('maps-worker', workerBase, 'GET',
      `/worker/detail/metrics${queryString({ planId })}`),
    start: (planId) =>
      request('maps-worker', workerBase, 'POST', '/worker/start', { body: { planId } }),
    pauseDetails: (planIds) => request('maps-worker', workerBase, 'POST', '/worker/detail/pause', { body: { planIds } }),
    pause: () => request('maps-worker', workerBase, 'POST', '/worker/pause'),
    resume: () => request('maps-worker', workerBase, 'POST', '/worker/resume'),
    release: (planId = undefined) =>
      request('maps-worker', workerBase, 'POST', '/worker/release',
        planId ? { body: { planId } } : {}),
    getExecution: (executionId) =>
      request('maps-worker', workerBase, 'GET', `/executions/${executionId}`),
    getBusinesses: (executionId, { limit = 100, offset = 0 } = {}) =>
      request('maps-worker', workerBase, 'GET',
        `/executions/${executionId}/businesses${queryString({ limit, offset })}`)
  };

  const coverageBase = config.coverageUrl;
  const coverage = {
    ...createClient('coverage-engine', coverageBase),
    create: ({ country, city, keywords }) =>
      request('coverage-engine', coverageBase, 'POST', '/coverage', {
        body: { country, city, keywords }
      }),
    get: async (coverageId) => {
      const body = await request('coverage-engine', coverageBase, 'GET', `/coverage/${coverageId}`);
      return {
        ...body,
        coverageId: body.coverageId || body.coverage_id || coverageId,
        status: body.status,
        error: body.error || null,
        convergenceReason: body.convergence_reason || body.convergenceReason || null
      };
    },
    metrics: (coverageId) =>
      request('coverage-engine', coverageBase, 'GET', `/coverage/${coverageId}/metrics`),
    pause: (coverageId) =>
      request('coverage-engine', coverageBase, 'POST', `/coverage/${coverageId}/pause`),
    resume: (coverageId) =>
      request('coverage-engine', coverageBase, 'POST', `/coverage/${coverageId}/resume`),
    anomalies: (coverageId, { limit = 100, offset = 0 } = {}) =>
      request('coverage-engine', coverageBase, 'GET',
        `/coverage/${coverageId}/anomalies${queryString({ limit, offset })}`)
  };

  const dedupBase = config.deduplicationUrl;
  const deduplication = {
    ...createClient('deduplication', dedupBase),
    createJob: (body) =>
      request('deduplication', dedupBase, 'POST', '/deduplication/jobs', { body }),
    getJob: (jobId) =>
      request('deduplication', dedupBase, 'GET', `/deduplication/jobs/${jobId}`),
    pauseJob: (jobId) =>
      request('deduplication', dedupBase, 'POST', `/deduplication/jobs/${jobId}/pause`),
    resumeJob: (jobId) =>
      request('deduplication', dedupBase, 'POST', `/deduplication/jobs/${jobId}/resume`),
    getMetrics: (jobId) =>
      request('deduplication', dedupBase, 'GET', `/deduplication/jobs/${jobId}/metrics`),
    listBusinesses: (params = {}) =>
      request('deduplication', dedupBase, 'GET', `/businesses${queryString(params)}`)
  };

  const extractorBase = config.extractorUrl;
  const extractor = {
    ...createClient('email-extractor', extractorBase),
    createJob: (body) =>
      request('email-extractor', extractorBase, 'POST', '/extraction/jobs', { body }),
    getJob: (jobId) =>
      request('email-extractor', extractorBase, 'GET', `/extraction/jobs/${jobId}`),
    pauseJob: (jobId) =>
      request('email-extractor', extractorBase, 'POST', `/extraction/jobs/${jobId}/pause`),
    resumeJob: (jobId) =>
      request('email-extractor', extractorBase, 'POST', `/extraction/jobs/${jobId}/resume`),
    getMetrics: (jobId) =>
      request('email-extractor', extractorBase, 'GET', `/extraction/jobs/${jobId}/metrics`),
    listLeads: (params = {}) =>
      request('email-extractor', extractorBase, 'GET', `/leads${queryString(params)}`),
    listAnomalies: (params = {}) =>
      request('email-extractor', extractorBase, 'GET', `/anomalies${queryString(params)}`)
  };

  return { geographic, planner, mapsWorker, coverage, deduplication, extractor };
}

module.exports = { createClients, queryString, redactSecrets };
