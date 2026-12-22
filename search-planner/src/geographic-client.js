'use strict';

class GeographicServiceError extends Error {
  constructor(message, options = {}) {
    super(message, { cause: options.cause });
    this.name = 'GeographicServiceError';
    this.statusCode = options.statusCode || null;
    this.code = options.code || 'GEOGRAPHIC_SERVICE_ERROR';
    this.details = options.details || null;
  }
}

function createGeographicClient(config, fetchImpl = globalThis.fetch) {
  async function request(path, options = {}) {
    let response;
    try {
      response = await fetchImpl(`${config.geographicDiscoveryUrl}${path}`, {
        method: options.method || 'GET',
        headers: options.body === undefined
          ? { accept: 'application/json' }
          : { accept: 'application/json', 'content-type': 'application/json' },
        body: options.body === undefined ? undefined : JSON.stringify(options.body),
        signal: AbortSignal.timeout(config.geographicDiscoveryTimeoutMs)
      });
    } catch (error) {
      throw new GeographicServiceError(
        `Geographic Discovery request failed: ${error.message}`,
        { cause: error, code: 'GEOGRAPHIC_SERVICE_UNAVAILABLE' }
      );
    }

    let body;
    try {
      body = await response.json();
    } catch (error) {
      throw new GeographicServiceError('Geographic Discovery returned invalid JSON', {
        cause: error,
        statusCode: response.status
      });
    }
    if (!response.ok && !(options.allowNotFound && response.status === 404 &&
      body.status === 'not_found')) {
      throw new GeographicServiceError(
        body.message || `Geographic Discovery returned HTTP ${response.status}`,
        {
          statusCode: response.status,
          code: body.error || 'GEOGRAPHIC_SERVICE_ERROR',
          details: body
        }
      );
    }
    return body;
  }

  return {
    health: () => request('/health'),

    async countryPlaces(countryCode, offset) {
      const body = await request(
        `/countries/${encodeURIComponent(countryCode)}/places` +
        `?limit=${config.geographicPageSize}&offset=${offset}`
      );
      if (!Number.isSafeInteger(body.total) || body.total < 0 ||
          !Array.isArray(body.places) ||
          !Number.isSafeInteger(body.offset) ||
          !body.countryCode ||
          !body.jobId) {
        throw new GeographicServiceError('Geographic Discovery returned invalid country place data');
      }
      return body;
    },

    async anomalies(jobId, offset) {
      const body = await request(
        `/discover/${encodeURIComponent(jobId)}/anomalies` +
        `?limit=${config.geographicPageSize}&offset=${offset}`
      );
      if (!Array.isArray(body.anomalies)) {
        throw new GeographicServiceError('Geographic Discovery returned invalid anomaly data');
      }
      return body.anomalies;
    },

    discoverCity: (city, country) => request('/discover/city', {
      method: 'POST',
      body: { city, country },
      allowNotFound: true
    })
  };
}

module.exports = { createGeographicClient, GeographicServiceError };
