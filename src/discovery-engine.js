'use strict';

const { GeoNamesError } = require('./geonames');

function providerCapacity(config) {
  return config.geonamesPageSize *
    (Math.floor(config.geonamesMaxStartRow / config.geonamesPageSize) + 1);
}

function normalizePlace(raw, countryCode) {
  const geonameId = Number(raw.geonameId);
  const latitude = Number(raw.lat);
  const longitude = Number(raw.lng);
  const population = raw.population === undefined || raw.population === null ||
    raw.population === '' ? null : Number(raw.population);
  const featureClass = raw.fcl;
  const featureCode = raw.fcode;
  const record = {
    geonameId,
    name: typeof raw.name === 'string' ? raw.name.trim() : '',
    toponymName: raw.toponymName || null,
    countryCode: raw.countryCode || null,
    countryName: raw.countryName || null,
    latitude,
    longitude,
    population: Number.isSafeInteger(population) && population >= 0 ? population : null,
    featureClass: featureClass || null,
    featureCode: featureCode || null,
    adminCode1: raw.adminCode1 || raw.adminCodes1?.ISO3166_2 || null,
    adminCode2: raw.adminCode2 || raw.adminCodes2?.ISO3166_2 || null,
    adminCode3: raw.adminCode3 || null,
    adminCode4: raw.adminCode4 || null,
    adminName1: raw.adminName1 || null,
    providerRecord: raw
  };
  const errors = [];
  if (!Number.isSafeInteger(geonameId) || geonameId <= 0) errors.push('invalid geonameId');
  if (!record.name) errors.push('missing name');
  if (typeof raw.countryCode !== 'string' || !/^[A-Z]{2}$/.test(raw.countryCode)) {
    errors.push('missing or invalid countryCode');
  }
  if (!Number.isFinite(latitude) || latitude < -90 || latitude > 90) {
    errors.push('invalid latitude');
  }
  if (!Number.isFinite(longitude) || longitude < -180 || longitude > 180) {
    errors.push('invalid longitude');
  }
  if (population !== null && (!Number.isSafeInteger(population) || population < 0)) {
    errors.push('invalid population');
  }
  if (featureClass !== 'P') errors.push('featureClass is not P');
  if (typeof featureCode !== 'string' || !featureCode) errors.push('missing featureCode');
  if (errors.length) return { record, errors };
  if (raw.countryCode !== countryCode) return { record, foreign: true };
  return { record };
}

function countryBounds(info) {
  const north = Number(info.north);
  const south = Number(info.south);
  const east = Number(info.east);
  const west = Number(info.west);
  if (![north, south, east, west].every(Number.isFinite) ||
      north <= south || north > 90 || south < -90 ||
      east < -180 || east > 180 || west < -180 || west > 180) {
    return [];
  }
  if (west <= east) return [{ north, south, east, west }];
  return [
    { north, south, east: 180, west },
    { north, south, east, west: -180 }
  ];
}

function splitBounds(bounds) {
  const longitudeSpan = bounds.east - bounds.west;
  const latitudeSpan = bounds.north - bounds.south;
  if (longitudeSpan >= latitudeSpan) {
    const midpoint = bounds.west + longitudeSpan / 2;
    if (midpoint === bounds.west || midpoint === bounds.east) return null;
    return [
      { ...bounds, east: midpoint },
      { ...bounds, west: midpoint }
    ];
  }
  const midpoint = bounds.south + latitudeSpan / 2;
  if (midpoint === bounds.south || midpoint === bounds.north) return null;
  return [
    { ...bounds, north: midpoint },
    { ...bounds, south: midpoint }
  ];
}

function partitionKey(type, query) {
  return `${type}:${JSON.stringify(query, Object.keys(query).sort())}`;
}

function createDiscoveryEngine({ repository, geonames, config, logger }) {
  const capacity = providerCapacity(config);

  async function providerSearch(jobId, query, startRow, maxRows) {
    return geonames.search(query, startRow, maxRows, {
      onRequest: () => repository.incrementApiRequest(jobId)
    });
  }

  async function storePage(job, key, startRow, rawPlaces) {
    const counters = { valid: 0, foreign: 0, invalid: 0, duplicate: 0, anomalies: [] };
    const validRecords = [];
    for (const raw of rawPlaces) {
      const { record, errors, foreign } = normalizePlace(raw, job.country_code);
      if (errors) {
        counters.invalid += 1;
        counters.anomalies.push({
          type: 'invalid_record',
          geonameId: Number.isSafeInteger(record.geonameId) ? record.geonameId : null,
          details: { errors, record: raw }
        });
      } else if (foreign) {
        counters.foreign += 1;
        counters.anomalies.push({
          type: 'foreign_country',
          geonameId: record.geonameId,
          details: { requestedCountry: job.country_code, record: raw }
        });
      } else {
        counters.valid += 1;
        validRecords.push(record);
      }
    }
    return repository.savePartitionPage({
      jobId: job.id,
      countryCode: job.country_code,
      key,
      startRow,
      rawPlaces,
      records: validRecords,
      counters
    });
  }

  async function readPartition(job, { key, parentKey = null, type, query, onOversized }) {
    const partition = await repository.ensurePartition({
      jobId: job.id,
      key,
      parentKey,
      type,
      query
    });
    if (partition.status === 'complete') {
      return { status: partition.status, count: Number(partition.reported_count || 0) };
    }
    if (partition.status === 'expanded') {
      return onOversized(Number(partition.reported_count || 0));
    }
    let firstPage;
    try {
      if (partition.reported_count === null) {
        firstPage = await providerSearch(job.id, query, 0, config.geonamesPageSize);
        await repository.setPartitionCount(job.id, key, firstPage.totalResultsCount);
      }
      const count = firstPage ? firstPage.totalResultsCount : Number(partition.reported_count);
      if (count > capacity) {
        await repository.setPartitionStatus(job.id, key, 'expanded');
        return onOversized(count);
      }
      if (firstPage && firstPage.places.length > count) {
        throw new GeoNamesError(`GeoNames returned more records than its count for ${key}`);
      }

      const current = await repository.getPartition(job.id, key);
      let startRow = Number(current.next_start_row);
      if (firstPage && startRow === 0 && firstPage.places.length) {
        await storePage(job, key, 0, firstPage.places);
        startRow = firstPage.places.length;
      }
      if (firstPage && firstPage.places.length > config.geonamesPageSize) {
        throw new GeoNamesError(`GeoNames exceeded maxRows for partition ${key}`);
      }
      if (firstPage && count > 0 && firstPage.places.length === 0 && startRow === 0) {
        throw new GeoNamesError(`GeoNames returned an empty first page for ${key}`);
      }

      while (startRow < count) {
        if (startRow > config.geonamesMaxStartRow) {
          throw new GeoNamesError(
            `Partition ${key} exceeds GeoNames startRow ceiling and must be subdivided`
          );
        }
        const page = startRow === 0 && firstPage
          ? firstPage
          : await providerSearch(
            job.id,
            query,
            startRow,
            Math.min(config.geonamesPageSize, count - startRow)
          );
        if (page.totalResultsCount !== count) {
          throw new GeoNamesError(
            `GeoNames result count changed for ${key} (${count} to ${page.totalResultsCount})`
          );
        }
        if (page.places.length === 0 || startRow + page.places.length > count) {
          throw new GeoNamesError(
            `GeoNames pagination stalled or exceeded the reported count for ${key} at ${startRow}`
          );
        }
        await storePage(job, key, startRow, page.places);
        const next = startRow + page.places.length;
        if (next <= startRow) throw new GeoNamesError(`Pagination made no progress for ${key}`);
        startRow = next;
      }
      await repository.setPartitionStatus(job.id, key, 'complete');
      return { status: 'complete', count };
    } catch (error) {
      if (error.code !== 'PROVIDER_QUOTA_EXCEEDED') {
        await repository.setPartitionStatus(job.id, key, 'failed', error.message);
      }
      throw error;
    }
  }

  async function fetchAdministrativeRegions(job, level, parentFilters = {}, parentKey = null) {
    if (level > 4) return [];
    const query = {
      country: job.country_code,
      featureCode: `ADM${level}`,
      ...parentFilters
    };
    const key = partitionKey('admin_regions', query);
    const checkpoint = await repository.getAdministrativePage(job.id, key);
    if (checkpoint?.status === 'complete') {
      return repository.getAdministrativeRegions(job.id, level, parentFilters);
    }
    let startRow = Number(checkpoint?.next_start_row || 0);
    let total = checkpoint ? Number(checkpoint.reported_count) : null;
    while (total === null || startRow < total) {
      if (startRow > config.geonamesMaxStartRow) {
        await repository.recordAnomaly(job.id, 'admin_region_pagination_limit', {
          level,
          parentFilters,
          reportedCount: total,
          maxStartRow: config.geonamesMaxStartRow
        });
        return [];
      }
      const page = await providerSearch(job.id, query, startRow, config.geonamesPageSize);
      if (total === null) total = page.totalResultsCount;
      if (total !== page.totalResultsCount) {
        throw new GeoNamesError(`Administrative result count changed at ADM${level}`);
      }
      const valid = [];
      for (const region of page.places) {
        if (region.countryCode !== job.country_code) {
          await repository.recordAnomaly(job.id, 'foreign_admin_region', {
            requestedCountry: job.country_code,
            record: region
          });
          continue;
        }
        if (region.fcl !== 'A' || region.fcode !== `ADM${level}`) {
          await repository.recordAnomaly(job.id, 'invalid_admin_region', {
            expectedFeatureCode: `ADM${level}`,
            record: region
          });
          continue;
        }
        valid.push(region);
      }
      if (!page.places.length && startRow < total) {
        throw new GeoNamesError(`Empty administrative page at ADM${level}, row ${startRow}`);
      }
      const nextStartRow = startRow + page.places.length;
      await repository.saveAdministrativeRegions(job.id, job.country_code, valid, {
        key, total, nextStartRow, complete: nextStartRow >= total
      });
      startRow = nextStartRow;
    }
    return repository.getAdministrativeRegions(job.id, level, parentFilters);
  }

  async function processAdministrativeRegions(job, regions, level, parentKey = null) {
    let unresolved = false;
    for (const region of regions) {
      const codeFilters = Object.fromEntries(
        [1, 2, 3, 4]
          .filter((codeLevel) => region[`adminCode${codeLevel}`])
          .map((codeLevel) => [`adminCode${codeLevel}`, region[`adminCode${codeLevel}`]])
      );
      const query = { country: job.country_code, featureClass: 'P', ...codeFilters };
      const key = partitionKey('administrative', query);
      const result = await readPartition(job, {
        key,
        parentKey,
        type: 'administrative',
        query,
        onOversized: async (count) => {
          if (level >= 4) {
            unresolved = true;
            await repository.setPartitionStatus(job.id, key, 'unresolved',
              'No lower administrative level is available');
            await repository.recordAnomaly(job.id, 'unresolved_admin_partition', {
              query,
              reportedCount: count,
              reason: 'maximum administrative level reached'
            }, key);
            return { status: 'unresolved', count };
          }
          const children = await fetchAdministrativeRegions(job, level + 1, codeFilters, key);
          if (!children.length) {
            unresolved = true;
            await repository.setPartitionStatus(job.id, key, 'unresolved',
              'No administrative subdivisions; spatial fallback required');
            await repository.recordAnomaly(job.id, 'admin_without_children', {
              query,
              reportedCount: count,
              level
            }, key);
            return { status: 'unresolved', count };
          }
          const childResult = await processAdministrativeRegions(job, children, level + 1, key);
          unresolved ||= childResult.unresolved;
          return { status: childResult.unresolved ? 'unresolved' : 'expanded', count };
        }
      });
      if (result.status === 'unresolved') unresolved = true;
    }
    return { unresolved };
  }

  async function processSpatialPartitions(job, boundsList) {
    const queue = boundsList.map((bounds, index) => ({
      bounds,
      key: partitionKey('spatial', bounds),
      parentKey: null,
      index
    }));
    let unresolved = false;
    while (queue.length) {
      const item = queue.shift();
      const query = {
        country: job.country_code,
        featureClass: 'P',
        north: item.bounds.north,
        south: item.bounds.south,
        east: item.bounds.east,
        west: item.bounds.west
      };
      const result = await readPartition(job, {
        key: item.key,
        parentKey: item.parentKey,
        type: 'spatial',
        query,
        onOversized: async (count) => {
          const children = splitBounds(item.bounds);
          if (!children) {
            unresolved = true;
            await repository.setPartitionStatus(job.id, item.key, 'unresolved',
              'Coordinate precision exhausted before the partition could be split');
            await repository.recordAnomaly(job.id, 'unsplittable_spatial_partition', {
              bounds: item.bounds,
              reportedCount: count
            }, item.key);
            return { status: 'unresolved', count };
          }
          const childKeys = children.map((bounds) => partitionKey('spatial', bounds));
          if (childKeys[0] === childKeys[1] ||
              childKeys.some((childKey) => childKey === item.key)) {
            unresolved = true;
            await repository.setPartitionStatus(job.id, item.key, 'unresolved',
              'Spatial subdivision did not make progress');
            await repository.recordAnomaly(job.id, 'repeated_spatial_partition', {
              bounds: item.bounds,
              children: childKeys
            }, item.key);
            return { status: 'unresolved', count };
          }
          children.forEach((bounds, index) => queue.push({
            bounds,
            key: childKeys[index],
            parentKey: item.key
          }));
          return { status: 'expanded', count };
        }
      });
      if (result.status === 'unresolved') unresolved = true;
    }
    return { unresolved };
  }

  async function run(job) {
    await repository.setPhase(job.id, 'country_metadata');
    let info = await repository.getCountryInfo(job.country_code);
    if (!info) {
      info = await geonames.countryInfo(job.country_code, {
        onRequest: () => repository.incrementApiRequest(job.id)
      });
      await repository.saveCountryInfo(job.country_code, info);
    }
    await repository.setPhase(job.id, 'country_count');
    const countryQuery = { country: job.country_code, featureClass: 'P' };
    let reportedTotal = job.provider_reported_total == null ? null : Number(job.provider_reported_total);
    if (reportedTotal === null) {
      const countryPage = await providerSearch(job.id, countryQuery, 0, config.geonamesPageSize);
      reportedTotal = countryPage.totalResultsCount;
      await repository.setProviderTotal(job.id, reportedTotal);
    }

    await repository.setPhase(job.id, 'administrative_discovery');
    const regions = await fetchAdministrativeRegions(job, 1);
    let unresolved = false;
    if (regions.length) {
      const result = await processAdministrativeRegions(job, regions, 1);
      unresolved = result.unresolved;
    }

    const rootCodeZeroQuery = {
      country: job.country_code,
      featureClass: 'P',
      adminCode1: '00'
    };
    const rootCodeZeroKey = partitionKey('administrative', rootCodeZeroQuery);
    const codeZero = await readPartition(job, {
      key: rootCodeZeroKey,
      type: 'administrative',
      query: rootCodeZeroQuery,
      onOversized: async (count) => {
        unresolved = true;
        await repository.setPartitionStatus(job.id, rootCodeZeroKey, 'unresolved',
          'Unassigned administrative locations exceed provider pagination capacity');
        await repository.recordAnomaly(job.id, 'unassigned_admin_partition_oversized', {
          reportedCount: count
        }, rootCodeZeroKey);
        return { status: 'unresolved', count };
      }
    });
    unresolved ||= codeZero.status === 'unresolved';

    let summary = await repository.partitionSummary(job.id);
    const valid = Number((await repository.getJob(job.id)).valid_locations);
    const needsSpatial = unresolved || valid !== Number(reportedTotal);
    let spatialUnresolved = false;
    if (needsSpatial) {
      await repository.setPhase(job.id, 'spatial_reconciliation');
      const bounds = countryBounds(info);
      if (!bounds.length) {
        spatialUnresolved = true;
        await repository.recordAnomaly(job.id, 'country_bounds_unavailable', {
          north: info.north,
          south: info.south,
          east: info.east,
          west: info.west
        });
      } else {
        const spatialResult = await processSpatialPartitions(job, bounds);
        spatialUnresolved = spatialResult.unresolved;
        if (!spatialUnresolved) await repository.resolveAdministrativeFallbacks(job.id);
      }
    }

    summary = await repository.partitionSummary(job.id);
    const validLocations = Number((await repository.getJob(job.id)).valid_locations);
    const foreign = Number(summary.foreign_records);
    const invalid = Number(summary.invalid_records);
    const duplicate = Number(summary.duplicate_records);
    const difference = Number(reportedTotal) - validLocations;
    if (difference !== 0) {
      await repository.recordAnomaly(job.id, 'unexplained_count_difference', {
        providerReportedTotal: reportedTotal,
        uniqueValidLocations: validLocations,
        difference
      });
    }
    const unresolvedPartitions = Number(summary.failed) + Number(summary.unresolved) +
      (spatialUnresolved && Number(summary.unresolved) === 0 ? 1 : 0);
    const anomaliesExist = Number((await repository.getJob(job.id)).anomaly_count) > 0;
    const anomalies = foreign + invalid > 0 || difference !== 0 ||
      unresolvedPartitions > 0 || anomaliesExist;
    const status = unresolvedPartitions > 0
      ? (validLocations ? 'partial' : 'failed')
      : anomalies ? 'complete_with_anomalies' : 'complete';
    const reconciliation = {
      providerReportedTotal: Number(reportedTotal),
      retrievedRawRecords: Number(summary.retrieved_raw_records),
      uniqueValidRecords: validLocations,
      uniqueForeignCountryRecords: foreign,
      invalidRecords: invalid,
      duplicateRecords: duplicate,
      completedPartitions: Number(summary.completed),
      pendingPartitions: Number(summary.pending),
      failedPartitions: Number(summary.failed),
      unresolvedPartitions,
      unexplainedCountDifference: difference,
      coveragePercent: reportedTotal === 0
        ? 100
        : Number((validLocations / Number(reportedTotal) * 100).toFixed(4)),
      countsAloneEstablishCompleteness: false
    };
    await repository.finishJob({
      jobId: job.id,
      countryCode: job.country_code,
      status,
      reconciliation
    });
    logger.info({ jobId: job.id, countryCode: job.country_code, status, reconciliation },
      'Geographic discovery finished');
  }

  return { run, capacity };
}

module.exports = {
  createDiscoveryEngine,
  providerCapacity,
  normalizePlace,
  countryBounds,
  splitBounds
};
