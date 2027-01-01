'use strict';

const { createDohBackedFetch } = require('../email-extractor/src/doh-resolver');

class GeoNamesError extends Error {
  constructor(message, options = {}) {
    super(message, { cause: options.cause });
    this.name = 'GeoNamesError';
    this.providerCode = options.providerCode || null;
    this.httpStatus = options.httpStatus || null;
    this.permanent = Boolean(options.permanent);
    this.code = options.quota
      ? 'PROVIDER_QUOTA_EXCEEDED'
      : 'GEONAMES_PROVIDER_ERROR';
    this.retryAt = options.retryAt || null;
  }
}

function isQuotaFailure(message, providerCode, httpStatus) {
  return httpStatus === 429 ||
    [11, 12, 13, 14, 18, 19].includes(Number(providerCode)) ||
    /quota|daily limit|hourly limit|monthly limit|credits exceeded|rate limit/i.test(message);
}

function createGeoNamesClient(config, fetchImpl = null, sleep = setTimeout,
  { repository = null, clock = { now: () => new Date() } } = {}) {
  if (!config.geonamesUsername) throw new Error('GEONAMES_USERNAME is required');
  const transport = fetchImpl || createDohBackedFetch(config);
  let nextRequestAt = 0;

  async function checkCooldown() {
    if (!repository) return;
    const cooldown = await repository.getProviderCooldown(config.geonamesUsername, clock.now());
    if (cooldown) {
      throw new GeoNamesError('GeoNames quota cooldown is active', {
        providerCode: cooldown.provider_code, quota: true, retryAt: cooldown.retry_at
      });
    }
  }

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
      await checkCooldown();
      await waitForRateLimit();
      await checkCooldown();
      if (onRequest) await onRequest();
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
        throw new GeoNamesError('GeoNames returned a non-JSON response', {
          httpStatus: response.status,
          cause: error,
          permanent: response.status < 500 && response.status !== 429
        });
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
        const retryAt = quota && repository
          ? await repository.setProviderCooldown(
            config.geonamesUsername, providerCode, message, clock.now())
          : null;
        throw new GeoNamesError(message, {
          providerCode,
          httpStatus: response.status,
          quota,
          retryAt,
          permanent: !quota && !transient
        });
      }
      return payload;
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

    async close() {
      if (transport.close) await transport.close();
    }
  };
}

module.exports = { createGeoNamesClient, GeoNamesError, isQuotaFailure };
