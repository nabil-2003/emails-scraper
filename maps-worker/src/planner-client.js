'use strict';

class PlannerApiError extends Error {
  constructor(message, options = {}) {
    super(message, { cause: options.cause });
    this.name = 'PlannerApiError';
    this.statusCode = options.statusCode || null;
    this.code = options.code || 'PLANNER_API_ERROR';
    this.body = options.body || null;
  }
}

function createPlannerClient(config, fetchImpl = globalThis.fetch) {
  async function request(path, options = {}) {
    let response;
    try {
      response = await fetchImpl(`${config.searchPlannerUrl}${path}`, {
        method: options.method || 'GET',
        headers: options.body === undefined
          ? { accept: 'application/json' }
          : { accept: 'application/json', 'content-type': 'application/json' },
        body: options.body === undefined ? undefined : JSON.stringify(options.body),
        signal: AbortSignal.timeout(config.plannerTimeoutMs)
      });
    } catch (error) {
      throw new PlannerApiError(`Search Planner request failed: ${error.message}`, {
        cause: error,
        code: 'SEARCH_PLANNER_UNAVAILABLE'
      });
    }

    let body;
    try {
      body = await response.json();
    } catch (error) {
      throw new PlannerApiError('Search Planner returned invalid JSON', {
        cause: error,
        statusCode: response.status
      });
    }
    if (!response.ok) {
      throw new PlannerApiError(
        body.message || `Search Planner returned HTTP ${response.status}`,
        {
          statusCode: response.status,
          code: body.error || 'SEARCH_PLANNER_ERROR',
          body
        }
      );
    }
    return body;
  }

  return {
    health: () => request('/health'),
    getPlan: (planId) => request(`/plans/${encodeURIComponent(planId)}`),
    claimJobs: (planId, workerId, retryFailed) => request(
      `/plans/${encodeURIComponent(planId)}/jobs/claim`,
      {
        method: 'POST',
        body: { workerId, limit: 1, retryFailed }
      }
    ),
    renewLease: (jobId, workerId) => request(
      `/jobs/${encodeURIComponent(jobId)}/lease/renew`,
      { method: 'POST', body: { workerId } }
    ),
    reportResult: (jobId, workerId, status, result) => request(
      `/jobs/${encodeURIComponent(jobId)}/result`,
      { method: 'POST', body: { workerId, status, result } }
    )
  };
}

module.exports = { createPlannerClient, PlannerApiError };
