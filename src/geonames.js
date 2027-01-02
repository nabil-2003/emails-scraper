'use strict';

const { createDohBackedFetch } = require('../email-extractor/src/doh-resolver');

class GeoNamesError extends Error {
  constructor(message, options = {}) {
    super(message, { cause: options.cause });
    this.name = 'GeoNamesError';
    this.providerCode = options.providerCode || null;
    this.httpStatus = options.httpStatus || null;
    this.permanent = Boolean(options.permanent);
    this.quotaPeriod = options.quotaPeriod || null;
    this.retryAt = options.retryAt || null;
    this.code = options.quota
      ? 'PROVIDER_QUOTA_EXCEEDED'
      : 'GEONAMES_PROVIDER_ERROR';
  }
}

class GeoNamesQuotaWaitError extends Error {
  constructor(admission) {
    super(
      `GeoNames ${admission.limitingWindow} credit budget is exhausted until ${admission.retryAt}`
    );
    this.name = 'GeoNamesQuotaWaitError';
    this.code = 'PROVIDER_QUOTA_WAIT';
    this.limitingWindow = admission.limitingWindow;
    this.retryAt = admission.retryAt;
    this.serverTime = admission.serverTime;
    this.reason = admission.reason || 'PROVIDER_QUOTA_WAIT';
    this.quotaPeriod = admission.quotaPeriod || admission.limitingWindow;
    this.providerCode = admission.providerCode || null;
    this.hourly = admission.hourly;
    this.daily = admission.daily;
  }
}

function isQuotaFailure(message, providerCode, httpStatus) {
  return httpStatus === 429 ||
    [11, 12, 13, 14, 18, 19, 20].includes(Number(providerCode)) ||
    /quota|daily limit|hourly limit|monthly limit|credits exceeded|rate limit/i.test(message);
}

function quotaPeriodFromProviderCode(providerCode) {
  return ({
    18: 'daily',
    19: 'hourly',
    20: 'weekly'
  })[Number(providerCode)] || null;
}

function createGeoNamesClient(
  config,
  fetchImpl = null,
  sleep = setTimeout,
  quotaManager = config.geonamesQuotaManager
) {
  if (!config.geonamesUsername) throw new Error('GEONAMES_USERNAME is required');
  if (!quotaManager || typeof quotaManager.admit !== 'function' ||
      typeof quotaManager.release !== 'function' ||
      typeof quotaManager.getStatus !== 'function' ||
      typeof quotaManager.recordProviderCooldown !== 'function') {
    throw new Error('A persistent GeoNames quota manager is required');
  }
  const transport = fetchImpl || createDohBackedFetch(config);
  let nextRequestAt = 0;

  async function waitForRateLimit() {
    const now = Date.now();
    const delay = Math.max(0, nextRequestAt - now);
    nextRequestAt = Math.max(now, nextRequestAt) + config.geonamesRateIntervalMs;
    if (delay > 0) await new Promise((resolve) => sleep(resolve, delay));
  }

  async function requestJson(endpoint, params, { onRequest } = {}) {
    const url = new URL(`${config.geonamesBaseUrl}/${endpoint}`);
    for (const [key, value] of Object.entries(params)) {
      if (value !== undefined && value !== null && value !== '') {
        url.searchParams.set(key, String(value));
      }
    }
    url.searchParams.set('username', config.geonamesUsername);
    url.searchParams.set('style', 'FULL');

    let attempt = 0;
    while (true) {
      await waitForRateLimit();
      const admission = await quotaManager.admit(config.geonamesUsername);
      if (!admission.allowed) throw new GeoNamesQuotaWaitError(admission);
      if (onRequest) {
        try {
          await onRequest();
        } catch (error) {
          try {
            await quotaManager.release(admission.reservationId);
          } catch (releaseError) {
            throw new AggregateError(
              [error, releaseError],
              'GeoNames request accounting failed and its unused reservation could not be released'
            );
          }
          throw error;
        }
      }
      let response;
      try {
        response = await transport(url, {
          signal: AbortSignal.timeout(config.geonamesTimeoutMs),
          headers: { accept: 'application/json' }
        });
      } catch (error) {
        if (attempt >= config.geonamesRetryAttempts) {
          throw new GeoNamesError(`GeoNames request failed: ${error.message}`, { cause: error });
        }
        await backoff(attempt++);
        continue;
      }

      let payload;
      try {
        payload = await response.json();
      } catch (error) {
        if (response.status >= 500 && attempt < config.geonamesRetryAttempts) {
          await backoff(attempt++);
          continue;
        }
        const quota = response.status === 429;
        const providerError = new GeoNamesError('GeoNames returned a non-JSON response', {
          httpStatus: response.status,
          cause: error,
          quota,
          quotaPeriod: quota ? 'hourly' : null,
          permanent: response.status < 500 && !quota
        });
        if (quota) await registerProviderQuota(providerError, response);
        throw providerError;
      }

      if (!response.ok || payload.status) {
        const providerCode = payload.status?.value;
        const message = payload.status?.message || `GeoNames returned HTTP ${response.status}`;
        const quota = isQuotaFailure(message, providerCode, response.status);
        const transient = response.status >= 500 || response.status === 408;
        if (!quota && transient && attempt < config.geonamesRetryAttempts) {
          await backoff(attempt++);
          continue;
        }
        const providerError = new GeoNamesError(message, {
          providerCode,
          httpStatus: response.status,
          quota,
          quotaPeriod: quotaPeriodFromProviderCode(providerCode),
          permanent: !quota && !transient
        });
        if (quota) await registerProviderQuota(providerError, response);
        throw providerError;
      }
      return payload;
    }
  }

  async function registerProviderQuota(error, response) {
    try {
      error.retryAt = await quotaManager.recordProviderCooldown(config.geonamesUsername, {
        reason: error.message,
        period: error.quotaPeriod || 'hourly',
        providerCode: error.providerCode,
        retryAfter: response.headers.get('retry-after')
      });
    } catch (cooldownError) {
      error.cooldownPersistenceError = cooldownError;
      throw error;
    }
  }

  async function backoff(attempt) {
    const ceiling = config.geonamesRetryBaseMs * (2 ** attempt);
    const delay = Math.floor(ceiling / 2 + Math.random() * ceiling / 2);
    await new Promise((resolve) => sleep(resolve, delay));
  }

  return {
    async search(filters, startRow = 0, maxRows = config.geonamesPageSize, options = {}) {
      if (!Number.isInteger(startRow) || startRow < 0 ||
          startRow > config.geonamesMaxStartRow) {
        throw new RangeError(
          `GeoNames startRow must be between 0 and ${config.geonamesMaxStartRow}`
        );
      }
      if (!Number.isInteger(maxRows) || maxRows < 1 || maxRows > 1000) {
        throw new RangeError('GeoNames maxRows must be between 1 and 1000');
      }
      const payload = await requestJson('searchJSON', {
        ...filters,
        startRow,
        maxRows
      }, options);
      if (!Number.isSafeInteger(payload.totalResultsCount) ||
          payload.totalResultsCount < 0 ||
          !Array.isArray(payload.geonames)) {
        throw new GeoNamesError('GeoNames returned an invalid paginated search response');
      }
      return {
        totalResultsCount: payload.totalResultsCount,
        places: payload.geonames
      };
    },

    async countryInfo(countryCode, options = {}) {
      const payload = await requestJson('countryInfoJSON', {
        country: countryCode
      }, options);
      const country = payload.geonames?.find((item) => item.countryCode === countryCode);
      if (!country) {
        throw new GeoNamesError(`GeoNames returned no country metadata for ${countryCode}`, {
          permanent: true
        });
      }
      return country;
    },

    async getGeoname(geonameId, options = {}) {
      if (!Number.isSafeInteger(Number(geonameId)) || Number(geonameId) <= 0) {
        throw new TypeError('geonameId must be a positive integer');
      }
      const payload = await requestJson('getJSON', {
        geonameId: Number(geonameId)
      }, options);
      if (!Number.isSafeInteger(Number(payload.geonameId))) {
        throw new GeoNamesError('GeoNames returned an invalid geoname detail response');
      }
      return payload;
    },

    async children(geonameId, startRow = 0, maxRows = config.geonamesPageSize, options = {}) {
      if (!Number.isSafeInteger(Number(geonameId)) || Number(geonameId) <= 0) {
        throw new TypeError('geonameId must be a positive integer');
      }
      if (!Number.isInteger(startRow) || startRow < 0 ||
          startRow > config.geonamesMaxStartRow) {
        throw new RangeError(
          `GeoNames startRow must be between 0 and ${config.geonamesMaxStartRow}`
        );
      }
      if (!Number.isInteger(maxRows) || maxRows < 1 || maxRows > 1000) {
        throw new RangeError('GeoNames maxRows must be between 1 and 1000');
      }
      const payload = await requestJson('childrenJSON', {
        geonameId: Number(geonameId),
        startRow,
        maxRows
      }, options);
      if (!Number.isSafeInteger(payload.totalResultsCount) ||
          payload.totalResultsCount < 0 ||
          !Array.isArray(payload.geonames)) {
        throw new GeoNamesError('GeoNames returned an invalid children response');
      }
      return {
        totalResultsCount: payload.totalResultsCount,
        places: payload.geonames
      };
    },

    getQuotaStatus() {
      return quotaManager.getStatus(config.geonamesUsername);
    },

    async close() {
      if (transport.close) await transport.close();
    }
  };
}

module.exports = {
  createGeoNamesClient,
  GeoNamesError,
  GeoNamesQuotaWaitError,
  isQuotaFailure
};
