'use strict';

const { normalizeCountry } = require('./country');
const { GeoNamesError } = require('./geonames');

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

function providerCapacity(config) {
  const lastStart = Math.floor(config.geonamesMaxStartRow / config.geonamesPageSize) *
    config.geonamesPageSize;
  return lastStart + config.geonamesPageSize;
}

function createCityDiscovery({ repository, geonames, config }) {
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

    const claim = await repository.claimCitySearch(lockKey);
    try {
      const afterLock = await repository.getCitySearch(
        countryKey,
        normalizedCity,
        claim.client
      );
      if (afterLock) return cacheResponse(afterLock);

      let providerRequestCount = 0;
      const onRequest = () => { providerRequestCount += 1; };
      const searchResult = await searchAll(cityQuery, countryCode, onRequest);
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
      let candidateCompleteness = searchResult.complete;
      const warnings = [];

      if (searchResult.total === 0) {
        status = 'not_found';
      } else if (!candidateCompleteness) {
        status = 'incomplete';
        warnings.push('GeoNames candidate pagination limit reached; refine the search with a country.');
      } else if (candidates.length > 1) {
        status = 'ambiguous';
      } else if (candidates.length === 0) {
        status = 'incomplete';
        warnings.push('GeoNames reported candidates, but none passed record validation.');
      } else {
        status = 'resolved';
        const candidate = candidates[0];
        const details = await geonames.getGeoname(candidate.geonameId, { onRequest });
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
        boundaryStatus = resolvedCity.boundary
          ? {
            available: true,
            type: 'bounding_box',
            source: 'GeoNames getJSON',
            accuracyLevel: resolvedCity.boundary.accuracyLevel
          }
          : { available: false, type: 'unavailable' };

        const childResult = await searchAllChildren(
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
      await repository.saveCitySearch({
        countryKey,
        cityKey: normalizedCity,
        countryCode,
        cityQuery,
        result,
        cityRecord: resolvedCity,
        neighborhoodRecords: neighborhoods,
        providerRequestCount
      }, claim.client);
      return {
        ...result,
        cache: {
          hit: false,
          providerRequestCount
        }
      };
    } finally {
      await claim.release();
    }
  }

  async function searchAll(cityQuery, countryCode, onRequest) {
    const filters = {
      name_equals: cityQuery,
      featureClass: 'P',
      country: countryCode
    };
    const capacity = providerCapacity(config);
    const first = await geonames.search(
      filters,
      0,
      config.geonamesPageSize,
      { onRequest }
    );
    const total = first.totalResultsCount;
    const limit = Math.min(total, capacity);
    const places = [...first.places];
    if (places.length > limit) {
      throw new GeoNamesError('GeoNames returned more candidates than its reported total');
    }
    for (let startRow = config.geonamesPageSize; startRow < limit;
      startRow += config.geonamesPageSize) {
      const page = await geonames.search(
        filters,
        startRow,
        Math.min(config.geonamesPageSize, limit - startRow),
        { onRequest }
      );
      if (page.totalResultsCount !== total) {
        throw new GeoNamesError('GeoNames candidate count changed during pagination');
      }
      if (!page.places.length || page.places.length !== Math.min(
        config.geonamesPageSize,
        limit - startRow
      )) {
        throw new GeoNamesError('GeoNames candidate pagination made incomplete progress');
      }
      places.push(...page.places);
    }
    if (places.length < limit) {
      throw new GeoNamesError('GeoNames returned fewer candidates than its reported total');
    }
    return { total, places, complete: total <= capacity };
  }

  async function searchAllChildren(geonameId, countryCode, onRequest) {
    const capacity = providerCapacity(config);
    const first = await geonames.children(
      geonameId,
      0,
      config.geonamesPageSize,
      { onRequest }
    );
    const total = first.totalResultsCount;
    const limit = Math.min(total, capacity);
    const raw = [...first.places];
    if (raw.length > limit) {
      throw new GeoNamesError('GeoNames returned more children than its reported total');
    }
    if (raw.length !== Math.min(config.geonamesPageSize, limit)) {
      throw new GeoNamesError('GeoNames returned fewer children than its reported count');
    }
    for (let startRow = config.geonamesPageSize; startRow < limit;
      startRow += config.geonamesPageSize) {
      const page = await geonames.children(
        geonameId,
        startRow,
        Math.min(config.geonamesPageSize, limit - startRow),
        { onRequest }
      );
      if (page.totalResultsCount !== total) {
        throw new GeoNamesError('GeoNames child count changed during pagination');
      }
      if (!page.places.length || page.places.length !== Math.min(
        config.geonamesPageSize,
        limit - startRow
      )) {
        throw new GeoNamesError('GeoNames child pagination made incomplete progress');
      }
      raw.push(...page.places);
    }
    if (raw.length !== limit) {
      throw new GeoNamesError('GeoNames child pagination returned an incomplete result set');
    }
    const records = new Map();
    let duplicates = 0;
    let invalid = 0;
    let foreign = 0;
    for (const item of raw) {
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
      total,
      records: [...records.values()],
      duplicates,
      invalid,
      foreign,
      complete: total <= capacity
    };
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

  return { discover };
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
