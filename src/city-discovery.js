'use strict';

const { randomUUID } = require('node:crypto');
const { normalizeCountry } = require('./country');
const {
  GeoNamesError,
  GeoNamesQuotaWaitError
} = require('./geonames');
const { accountKeyFor } = require('./geonames-quota');

function cityKey(value) {
  return value
    .normalize('NFKD')
    .replace(/\p{Diacritic}/gu, '')
    .toLowerCase()
    .replace(/\s+/g, ' ')
    .trim();
}

function normalizeCityRecord(raw, expectedCountryCode = null) {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
    return { errors: ['invalid record'] };
  }
  if (expectedCountryCode && raw.countryCode !== expectedCountryCode) {
    return { foreign: true };
  }
  const geonameId = Number(raw.geonameId);
  const latitude = Number(raw.lat);
  const longitude = Number(raw.lng);
  const population = raw.population === undefined || raw.population === null ||
    raw.population === '' ? null : Number(raw.population);
  const errors = [];
  if (!Number.isSafeInteger(geonameId) || geonameId <= 0) errors.push('invalid geonameId');
  if (typeof raw.name !== 'string' || !raw.name.trim()) errors.push('missing name');
  if (!/^[A-Z]{2}$/.test(String(raw.countryCode))) errors.push('invalid countryCode');
  if (!Number.isFinite(latitude) || latitude < -90 || latitude > 90) {
    errors.push('invalid latitude');
  }
  if (!Number.isFinite(longitude) || longitude < -180 || longitude > 180) {
    errors.push('invalid longitude');
  }
  if (raw.fcl !== 'P' || typeof raw.fcode !== 'string' || !raw.fcode) {
    errors.push('invalid populated-place feature');
  }
  if (population !== null && (!Number.isSafeInteger(population) || population < 0)) {
    errors.push('invalid population');
  }
  if (errors.length) return { errors };
  return {
    record: {
      geonameId,
      name: raw.name.trim(),
      toponymName: nullableString(raw.toponymName),
      countryCode: raw.countryCode,
      countryName: nullableString(raw.countryName),
      latitude,
      longitude,
      population,
      featureClass: raw.fcl,
      featureCode: raw.fcode,
      adminCode1: nullableString(raw.adminCode1),
      adminCode2: nullableString(raw.adminCode2),
      adminCode3: nullableString(raw.adminCode3),
      adminCode4: nullableString(raw.adminCode4),
      adminName1: nullableString(raw.adminName1),
      region: nullableString(raw.adminName1),
      providerRecord: raw
    }
  };
}

function normalizeBoundary(raw) {
  if (!raw || typeof raw !== 'object') return null;
  const bounds = {
    north: Number(raw.north),
    south: Number(raw.south),
    east: Number(raw.east),
    west: Number(raw.west)
  };
  if (Object.values(bounds).some((value) => !Number.isFinite(value)) ||
      bounds.north < bounds.south ||
      bounds.north > 90 || bounds.south < -90 ||
      bounds.east < -180 || bounds.east > 180 ||
      bounds.west < -180 || bounds.west > 180) {
    return null;
  }
  return {
    type: 'bounding_box',
    source: 'GeoNames getJSON',
    ...bounds,
    accuracyLevel: Number.isInteger(Number(raw.accuracyLevel))
      ? Number(raw.accuracyLevel)
      : null
  };
}

function principalCityCandidate(candidates) {
  if (candidates.length < 2) return null;
  const principal = candidates.filter((item) =>
    /^(PPL|PPLC|PPLCD|PPLA[2-5]?|PPLG)$/.test(item.featureCode));
  if (principal.length !== 1 || principal[0].population === null || principal[0].population <= 0) {
    return null;
  }
  const city = principal[0];
  const sections = candidates.filter((item) => item.geonameId !== city.geonameId);
  if (!sections.length || sections.some((item) => item.featureCode !== 'PPLX' ||
      item.countryCode !== city.countryCode || !city.adminCode1 ||
      item.adminCode1 !== city.adminCode1 ||
      (city.adminCode2 && item.adminCode2 && item.adminCode2 !== city.adminCode2) ||
      (item.population !== null && item.population > city.population))) return null;
  return city;
}

function sectionsInsideBoundary(city, candidates, boundary) {
  if (!boundary) return false;
  return candidates.filter((item) => item.geonameId !== city.geonameId).every((item) =>
    item.latitude >= boundary.south && item.latitude <= boundary.north &&
    (boundary.west <= boundary.east
      ? item.longitude >= boundary.west && item.longitude <= boundary.east
      : item.longitude >= boundary.west || item.longitude <= boundary.east));
}

function providerCapacity(config) {
  const lastStart = Math.floor(config.geonamesMaxStartRow / config.geonamesPageSize) *
    config.geonamesPageSize;
  return lastStart + config.geonamesPageSize;
}

function createCityDiscovery({ repository, geonames, config }) {
  const inFlight = new Map();

  async function discover({ city, country }) {
    if (typeof city !== 'string' || city.trim() === '') {
      throw new TypeError('city must be a non-empty city name');
    }
    const cityQuery = city.trim();
    const normalizedCity = cityKey(cityQuery);
    if (!normalizedCity) throw new TypeError('city must contain a searchable name');
    const countryCode = country === undefined ? null : normalizeCountry(country);
    const countryKey = countryCode || '*';
    const lockKey = `${countryKey}:${normalizedCity}`;

    const cached = await repository.getCitySearch(countryKey, normalizedCity);
    if (cached) return cacheResponse(cached);
    const created = await repository.createOrGetCityJob({
      id: randomUUID(),
      countryKey,
      cityKey: normalizedCity,
      countryCode,
      cityQuery
    });
    if (created.cached) return cacheResponse(created.cached);
    const active = inFlight.get(lockKey);
    if (active) {
      await active;
      const cachedAfterWait = await repository.getCitySearch(countryKey, normalizedCity);
      if (cachedAfterWait) return cacheResponse(cachedAfterWait);
      return cityJobResponse(await repository.getCityJob(created.job.id));
    }

    const task = runJob(created.job, lockKey);
    inFlight.set(lockKey, task);
    try {
      return await task;
    } finally {
      if (inFlight.get(lockKey) === task) inFlight.delete(lockKey);
    }
  }

  async function runJob(job, lockKey = `${job.country_key}:${job.city_key}`) {
    const claim = await repository.claimCityJob(job.id, lockKey);
    if (!claim) return cityJobResponse(await repository.getCityJob(job.id));
    try {
      return await processClaimedJob(claim.job, claim.client);
    } catch (error) {
      if (isQuotaError(error)) {
        await repository.waitCityJobForQuota(
          job.id,
          quotaWaitFor(error, config.geonamesUsername)
        );
        return cityJobResponse(await repository.getCityJob(job.id));
      }
      await repository.failCityJob(job.id, error);
      throw error;
    } finally {
      await claim.release();
    }
  }

  async function processClaimedJob(job, client) {
    let current = await repository.getCityJob(job.id);
    const onRequest = () => repository.incrementCityApiRequest(job.id);
    const searchResult = await collectSearchPages(
      job.id,
      'candidates',
      {
        name_equals: job.city_query,
        featureClass: 'P',
        country: job.country_code
      },
      onRequest,
      (filters, startRow, maxRows, options) =>
        geonames.search(filters, startRow, maxRows, options)
    );
    const countryCode = job.country_code;
    const cityQuery = job.city_query;
    const candidateResult = normalizeCandidates(searchResult.places, countryCode);
    const candidates = [...candidateResult.records.values()];
    let status;
    let resolvedCity = null;
    let neighborhoods = [];
    let boundaryStatus = { available: false, type: 'unavailable' };
    let neighborhoodStatus = {
      available: false,
      complete: true,
      reportedChildren: 0,
      count: 0
    };
    let neighborhoodDuplicates = 0;
    let invalidNeighborhoods = 0;
    let foreignNeighborhoods = 0;
    const candidateCompleteness = searchResult.complete;
    const warnings = [];
    let selectedCandidate = candidates.length === 1 ? candidates[0] : null;
    let selectedDetails = null;
    if (candidateCompleteness && candidates.length > 1) {
      const savedId = Number(current.resolved_city?.geonameId);
      const saved = current.phase === 'children'
        ? candidates.find((item) => item.geonameId === savedId)
        : null;
      if (saved) {
        selectedCandidate = saved;
      } else {
        const principal = principalCityCandidate(candidates);
        if (principal) {
          const details = await geonames.getGeoname(principal.geonameId, { onRequest });
          const normalized = normalizeCityRecord(details, countryCode);
          const boundary = normalizeBoundary(details.bbox);
          if (!normalized.foreign && !normalized.errors &&
              normalized.record.geonameId === principal.geonameId &&
              sectionsInsideBoundary(principal, candidates, boundary)) {
            selectedCandidate = principal;
            selectedDetails = details;
          }
        }
      }
    }

    if (searchResult.total === 0) {
      status = 'not_found';
    } else if (!candidateCompleteness) {
      status = 'incomplete';
      warnings.push('GeoNames candidate pagination limit reached; refine the search with a country.');
    } else if (candidates.length > 1 && !selectedCandidate) {
      status = 'ambiguous';
      warnings.push('Multiple geographic identities remain plausible; a city was not selected automatically.');
    } else if (candidates.length === 0) {
      status = 'incomplete';
      warnings.push('GeoNames reported candidates, but none passed record validation.');
    } else {
      status = 'resolved';
      const candidate = selectedCandidate;
      if (current.phase === 'children' && current.resolved_city) {
        resolvedCity = current.resolved_city;
      } else {
        const details = selectedDetails || await geonames.getGeoname(candidate.geonameId, { onRequest });
        const normalizedDetails = normalizeCityRecord(details, countryCode);
        if (normalizedDetails.foreign || normalizedDetails.errors ||
            normalizedDetails.record.geonameId !== candidate.geonameId) {
          throw new GeoNamesError(
            `GeoNames detail record for ${candidate.geonameId} failed validation`,
            { permanent: true }
          );
        }
        resolvedCity = {
          ...normalizedDetails.record,
          boundary: normalizeBoundary(details.bbox)
        };
        await repository.setCityPhase(job.id, 'children', resolvedCity);
      }
      boundaryStatus = resolvedCity.boundary
        ? {
          available: true,
          type: 'bounding_box',
          source: 'GeoNames getJSON',
          accuracyLevel: resolvedCity.boundary.accuracyLevel
        }
        : { available: false, type: 'unavailable' };

      const childResult = await searchAllChildren(
        job.id,
        resolvedCity.geonameId,
        resolvedCity.countryCode,
        onRequest
      );
      neighborhoods = childResult.records;
      neighborhoodDuplicates = childResult.duplicates;
      invalidNeighborhoods = childResult.invalid;
      foreignNeighborhoods = childResult.foreign;
      neighborhoodStatus = {
        available: neighborhoods.length > 0,
        complete: childResult.complete,
        reportedChildren: childResult.total,
        count: neighborhoods.length
      };
      if (!childResult.complete) {
        warnings.push('GeoNames child pagination limit reached; neighborhood results are incomplete.');
      }
      if (childResult.invalid || childResult.foreign) {
        warnings.push('Some GeoNames child records were invalid or from another country.');
      }
    }

    const result = {
      city: cityQuery,
      countryCode,
      status,
      candidateCount: searchResult.total,
      candidates: candidates.map(stripRecord),
      candidatesComplete: candidateCompleteness,
      uniqueCandidateCount: candidates.length,
      duplicateCandidateCount: candidateResult.duplicates,
      invalidCandidateCount: candidateResult.invalid,
      foreignCandidateCount: candidateResult.foreign,
      resolvedCity: resolvedCity ? stripRecord(resolvedCity) : null,
      boundaryStatus,
      neighborhoods: neighborhoods.map(stripRecord),
      neighborhoodStatus,
      duplicateNeighborhoodCount: neighborhoodDuplicates,
      invalidNeighborhoodCount: invalidNeighborhoods,
      foreignNeighborhoodCount: foreignNeighborhoods,
      warnings
    };
    current = await repository.getCityJob(job.id);
    await repository.saveCitySearch({
      countryKey: job.country_key,
      cityKey: job.city_key,
      countryCode,
      cityQuery,
      result,
      cityRecord: resolvedCity,
      neighborhoodRecords: neighborhoods,
      providerRequestCount: Number(current.provider_request_count),
      cityJobId: job.id
    }, client);
    return {
      ...result,
      cache: {
        hit: false,
        providerRequestCount: Number(current.provider_request_count)
      }
    };
  }

  async function collectSearchPages(jobId, phase, filters, onRequest, fetchPage) {
    const capacity = providerCapacity(config);
    const fresh = await repository.getCityJob(jobId);
    const totalField = phase === 'candidates' ? 'candidate_total' : 'child_total';
    const nextField = phase === 'candidates' ? 'candidate_next_start' : 'child_next_start';
    const completeField = phase === 'candidates' ? 'candidate_complete' : 'child_complete';
    let total = fresh[totalField] === null ? null : Number(fresh[totalField]);
    let startRow = Number(fresh[nextField]);
    let complete = fresh[completeField];
    while (!complete) {
      const page = await fetchPage(
        filters,
        startRow,
        config.geonamesPageSize,
        { onRequest }
      );
      if (total === null) total = page.totalResultsCount;
      if (page.totalResultsCount !== total) {
        throw new GeoNamesError(`GeoNames ${phase} count changed during pagination`);
      }
      const limit = Math.min(total, capacity);
      const expected = Math.min(config.geonamesPageSize, Math.max(0, limit - startRow));
      if (page.places.length !== expected) {
        throw new GeoNamesError(`GeoNames ${phase} pagination made incomplete progress`);
      }
      const nextStartRow = startRow + page.places.length;
      complete = nextStartRow >= limit;
      await repository.saveCityPage(
        jobId,
        phase,
        startRow,
        total,
        page.places,
        nextStartRow,
        complete
      );
      startRow = nextStartRow;
    }
    const pages = await repository.getCityPages(jobId, phase);
    return {
      total: total ?? 0,
      places: pages.flatMap((page) => page.records),
      complete: (total ?? 0) <= capacity
    };
  }

  async function searchAllChildren(jobId, geonameId, countryCode, onRequest) {
    const childResult = await collectSearchPages(
      jobId,
      'children',
      { geonameId },
      onRequest,
      (filters, startRow, maxRows, options) =>
        geonames.children(filters.geonameId, startRow, maxRows, options)
    );
    const records = new Map();
    let duplicates = 0;
    let invalid = 0;
    let foreign = 0;
    for (const item of childResult.places) {
      if (item.fcode !== 'PPLX') continue;
      const normalized = normalizeCityRecord(item, countryCode);
      if (normalized.foreign) {
        foreign += 1;
      } else if (normalized.errors) {
        invalid += 1;
      } else if (records.has(normalized.record.geonameId)) {
        duplicates += 1;
      } else {
        records.set(normalized.record.geonameId, normalized.record);
      }
    }
    return {
      total: childResult.total,
      records: [...records.values()],
      duplicates,
      invalid,
      foreign,
      complete: childResult.complete
    };
  }

  async function resumePendingJobs() {
    const jobs = await repository.listResumableCityJobs();
    for (const job of jobs) await runJob(job);
    return jobs.length;
  }

  async function listResumableJobs() {
    return repository.listResumableCityJobs();
  }

  async function resumeJob(jobId) {
    const job = await repository.getCityJob(jobId);
    return job ? runJob(job) : null;
  }

  async function getStatus(jobId) {
    const job = await repository.getCityJob(jobId);
    return job ? cityJobResponse(job) : null;
  }

  function normalizeCandidates(rawPlaces, expectedCountryCode) {
    const records = new Map();
    let duplicates = 0;
    let invalid = 0;
    let foreign = 0;
    for (const raw of rawPlaces) {
      const normalized = normalizeCityRecord(raw, expectedCountryCode);
      if (normalized.foreign) {
        foreign += 1;
      } else if (normalized.errors) {
        invalid += 1;
      } else if (records.has(normalized.record.geonameId)) {
        duplicates += 1;
      } else {
        records.set(normalized.record.geonameId, normalized.record);
      }
    }
    return { records, duplicates, invalid, foreign };
  }

  return { discover, resumePendingJobs, listResumableJobs, resumeJob, getStatus };
}

function isQuotaError(error) {
  return error instanceof GeoNamesQuotaWaitError ||
    error?.code === 'PROVIDER_QUOTA_EXCEEDED';
}

function quotaWaitFor(error, username) {
  return {
    accountKey: accountKeyFor(username),
    reason: error.code,
    period: error.quotaPeriod || error.limitingWindow || 'hourly',
    providerCode: error.providerCode || null,
    retryAt: error.retryAt
  };
}

function cityJobResponse(job) {
  if (!job) return null;
  if (job.status === 'complete') return job.result;
  return {
    jobId: job.id,
    status: job.status,
    phase: job.phase,
    ...(job.status === 'waiting_quota' ? {
      quotaWait: {
        reason: job.quota_reason,
        period: job.quota_period,
        providerCode: job.quota_provider_code,
        retryAt: job.quota_retry_at
      }
    } : {})
  };
}

function stripRecord(record) {
  const { providerRecord, ...result } = record;
  return result;
}

function cacheResponse(cached) {
  return {
    ...cached.result,
    cache: {
      hit: true,
      providerRequestCount: 0,
      originalProviderRequestCount: Number(cached.provider_request_count),
      fetchedAt: cached.fetched_at
    }
  };
}

function nullableString(value) {
  return typeof value === 'string' && value.trim() ? value.trim() : null;
}

module.exports = {
  createCityDiscovery,
  normalizeCityRecord,
  normalizeBoundary,
  providerCapacity,
  cityKey
};
