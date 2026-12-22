'use strict';

const { createHash, randomUUID } = require('node:crypto');
const { normalizeCountry } = require('./country');
const { GeographicServiceError } = require('./geographic-client');

class PlannerError extends Error {
  constructor(message, statusCode = 400, code = 'INVALID_REQUEST') {
    super(message);
    this.name = 'PlannerError';
    this.statusCode = statusCode;
    this.code = code;
  }
}

function normalizedCity(value) {
  return value
    .normalize('NFKC')
    .trim()
    .replace(/\s+/g, ' ')
    .toLowerCase();
}

function deterministicUuid(value) {
  const bytes = createHash('sha256').update(value).digest().subarray(0, 16);
  bytes[6] = (bytes[6] & 0x0f) | 0x50;
  bytes[8] = (bytes[8] & 0x3f) | 0x80;
  const hex = bytes.toString('hex');
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

function stableKey(value) {
  return createHash('sha256').update(value).digest('hex');
}

function createPlannerService({ repository, geographic, config, logger }) {
  const running = new Map();
  const scheduled = new Set();
  let stopping = false;

  function schedule(planId) {
    if (stopping || scheduled.has(planId) || running.has(planId)) return;
    scheduled.add(planId);
    setImmediate(() => {
      scheduled.delete(planId);
      if (stopping) return;
      const task = processPlan(planId).finally(() => running.delete(planId));
      running.set(planId, task);
    });
  }

  async function createPlan({ keywords, country, city }) {
    if (!Array.isArray(keywords) || keywords.length === 0 ||
        keywords.some((keyword) => typeof keyword !== 'string' || !keyword.trim())) {
      throw new PlannerError('keywords must contain one or more non-empty strings');
    }
    if (typeof country !== 'string' || !country.trim()) {
      throw new PlannerError('country must be a non-empty country name or ISO code');
    }
    if (city !== undefined && (typeof city !== 'string' || !city.trim())) {
      throw new PlannerError('city must be a non-empty city name when provided');
    }
    let countryCode;
    try {
      countryCode = normalizeCountry(country);
    } catch (error) {
      throw new PlannerError(error.message, 400, 'INVALID_COUNTRY');
    }
    const normalizedKeywords = keywords.map((keyword) => keyword.trim());
    const cityInput = city === undefined ? null : city.trim();
    const cityKey = cityInput === null ? null : normalizedCity(cityInput);
    const canonical = JSON.stringify({
      countryCode,
      cityKey,
      keywords: normalizedKeywords
    });
    const requestHash = stableKey(canonical);
    const planId = deterministicUuid(`search-plan-v1:${canonical}`);
    const result = await repository.createPlan({
      planId,
      requestHash,
      countryCode,
      countryInput: country.trim(),
      keywords: normalizedKeywords,
      cityInput,
      cityKey
    });
    if (['queued', 'processing'].includes(result.plan.status)) schedule(planId);
    return {
      planId,
      countryCode,
      city: cityInput,
      status: result.plan.status,
      phase: result.plan.phase,
      idempotent: !result.created,
      createdAt: result.plan.created_at
    };
  }

  async function processPlan(planId) {
    let claim;
    try {
      claim = await repository.claimPlan(planId);
      if (!claim) return;
      let plan = await repository.getPlan(planId, claim.client);
      if (!plan) return;
      if (plan.city_input) {
        const resolved = await processCity(plan, claim.client);
        if (!resolved) return;
      } else {
        const imported = await processCountry(plan, claim.client);
        if (!imported) return;
      }

      plan = await repository.getPlan(planId, claim.client);
      const locationKind = plan.city_input ? 'city' : 'country_place';
      let checkpoint = await repository.getCheckpoint(
        planId,
        'job_generation',
        claim.client
      );
      let cursor = checkpoint ? Number(checkpoint.cursor_value) : 0;
      const locationCount = await repository.countGenerationLocations(
        planId,
        locationKind,
        claim.client
      );
      while (cursor < locationCount) {
        if (await pauseIfRequested(planId, claim.client)) return;
        const locations = await repository.getGenerationPage(
          planId,
          locationKind,
          cursor,
          config.planningBatchSize,
          claim.client
        );
        if (!locations.length) {
          throw new Error('Search Planner generation cursor stopped before all locations were processed');
        }
        const jobs = buildInitialJobs(plan, locations);
        cursor += locations.length;
        await repository.persistGeneratedJobs({
          planId,
          jobs,
          nextCursor: cursor,
          complete: cursor >= locationCount
        }, claim.client);
      }
      if (!checkpoint || checkpoint.status !== 'complete') {
        await repository.persistGeneratedJobs({
          planId,
          jobs: [],
          nextCursor: cursor,
          complete: true
        }, claim.client);
      }
      if (await pauseIfRequested(planId, claim.client)) return;
      await repository.finishPlan(planId, claim.client);
    } catch (error) {
      try {
        await repository.failPlan(planId, error, claim?.client);
      } catch (persistenceError) {
        logger.error({ planId, err: persistenceError },
          'Could not persist Search Planner failure state');
      }
      logger.error({
        planId,
        code: error.code || 'PLANNING_ERROR',
        statusCode: error.statusCode,
        err: error
      }, 'Search plan processing failed');
    } finally {
      if (claim) await claim.release();
    }
  }

  async function processCountry(plan, client) {
    let checkpoint = await repository.getCheckpoint(plan.plan_id, 'country_places', client);
    if (!checkpoint || checkpoint.status !== 'complete') {
      let offset = checkpoint ? Number(checkpoint.cursor_value) : 0;
      let state = checkpoint?.state || {};
      let complete = false;
      while (!complete) {
        if (await pauseIfRequested(plan.plan_id, client)) return false;
        const page = await geographic.countryPlaces(plan.country_code.trim(), offset);
        if (page.countryCode.trim() !== plan.country_code.trim() ||
            page.offset !== offset ||
            !['complete', 'complete_with_anomalies'].includes(page.status)) {
          throw new GeographicServiceError(
            'Geographic Discovery returned a country dataset with inconsistent metadata'
          );
        }
        if (state.total !== undefined && page.total !== Number(state.total)) {
          throw new GeographicServiceError(
            'Geographic Discovery country total changed while the plan was paginating'
          );
        }
        const expected = Math.min(config.geographicPageSize, page.total - offset);
        if (page.places.length !== expected) {
          throw new GeographicServiceError(
            'Geographic Discovery pagination did not return the full requested page'
          );
        }
        const places = page.places.map((place) =>
          normalizeGeographicPlace(place, plan.country_code.trim())
        );
        const nextOffset = offset + places.length;
        complete = nextOffset >= page.total;
        const metadata = {
          total: page.total,
          geographicJobId: page.jobId,
          reconciliation: page.reconciliation || {}
        };
        await repository.persistCountryPlacesPage({
          planId: plan.plan_id,
          places,
          nextOffset,
          complete,
          total: page.total,
          geographicJobId: page.jobId,
          reconciliation: page.reconciliation,
          countryName: page.countryName
        }, client);
        state = metadata;
        offset = nextOffset;
        checkpoint = await repository.getCheckpoint(
          plan.plan_id,
          'country_places',
          client
        );
        if (complete) break;
      }
    }

    const countryCheckpoint = await repository.getCheckpoint(
      plan.plan_id,
      'country_places',
      client
    );
    if (!countryCheckpoint || countryCheckpoint.status !== 'complete') return false;
    const geographicJobId = countryCheckpoint.state.geographicJobId;
    let anomalyCheckpoint = await repository.getCheckpoint(
      plan.plan_id,
      'geographic_anomalies',
      client
    );
    let offset = anomalyCheckpoint ? Number(anomalyCheckpoint.cursor_value) : 0;
    while (!anomalyCheckpoint || anomalyCheckpoint.status !== 'complete') {
      if (await pauseIfRequested(plan.plan_id, client)) return false;
      const anomalies = await geographic.anomalies(geographicJobId, offset);
      if (anomalies.length > config.geographicPageSize) {
        throw new GeographicServiceError(
          'Geographic Discovery returned more anomalies than the requested page size'
        );
      }
      const nextOffset = offset + anomalies.length;
      const complete = anomalies.length < config.geographicPageSize;
      await repository.persistAnomalyPage({
        planId: plan.plan_id,
        anomalies,
        nextOffset,
        complete
      }, client);
      offset = nextOffset;
      anomalyCheckpoint = await repository.getCheckpoint(
        plan.plan_id,
        'geographic_anomalies',
        client
      );
    }
    return true;
  }

  async function processCity(plan, client) {
    const checkpoint = await repository.getCheckpoint(
      plan.plan_id,
      'city_resolution',
      client
    );
    if (checkpoint?.status === 'complete') return true;
    if (await pauseIfRequested(plan.plan_id, client)) return false;
    const result = await geographic.discoverCity(
      plan.city_input,
      plan.country_code.trim()
    );
    await repository.saveCityResolution({ planId: plan.plan_id, result }, client);
    if (result.status !== 'resolved') return false;
    return true;
  }

  async function pauseIfRequested(planId, client) {
    const control = await repository.controlState(planId, client);
    if (!control || !control.pause_requested) return false;
    await repository.acknowledgePause(planId, client);
    return true;
  }

  function buildInitialJobs(plan, locations) {
    const keywords = plan.keywords;
    const isCityPlan = Boolean(plan.city_input);
    return locations.flatMap((location) => keywords.map((keyword, keywordOrder) => {
      const cityName = isCityPlan ? location.name : location.name;
      const regionName = location.region_name || location.region_code || null;
      const countryName = location.country_name || plan.country_name || plan.country_code.trim();
      const queryParts = isCityPlan
        ? [cityName, regionName, countryName]
        : [cityName, regionName, countryName];
      return {
        job_id: randomUUID(),
        dedupe_key: stableKey(
          `${isCityPlan ? 'whole_city' : 'populated_place'}:` +
          `${location.geoname_id}:${keywordOrder}:${keyword}`
        ),
        keyword_order: keywordOrder,
        keyword,
        search_query: `${keyword} in ${queryParts.filter(Boolean).join(', ')}`,
        country_code: location.country_code,
        city_name: cityName,
        region_name: location.region_name,
        region_code: location.region_code,
        geoname_id: location.geoname_id,
        latitude: Number(location.latitude),
        longitude: Number(location.longitude),
        bounding_box: location.bounding_box,
        population: location.population === null ? null : Number(location.population),
        priority: location.population === null ? null : Number(location.population),
        parent_job_id: null,
        search_scope: isCityPlan ? 'whole_city' : 'populated_place'
      };
    }));
  }

  async function getPlan(planId) {
    const plan = await repository.getPlan(planId);
    if (!plan) return null;
    const cityPlan = Boolean(plan.city_input);
    const locationCount = Number(plan.location_rows);
    const total = plan.geographic_location_total === null
      ? null
      : Number(plan.geographic_location_total);
    const remainingToImport = cityPlan
      ? 0
      : Math.max(0, (total || 0) - Number(plan.imported_location_count));
    const generationKindCount = cityPlan ? 1 :
      Math.max(0, Number(plan.imported_location_count));
    const pendingGeneration = Math.max(
      0,
      Math.min(locationCount, generationKindCount) - Number(plan.generation_cursor)
    );
    return {
      planId: plan.plan_id,
      countryCode: plan.country_code.trim(),
      country: plan.country_input,
      countryName: plan.country_name,
      keywords: plan.keywords,
      city: plan.city_input,
      status: plan.status,
      phase: plan.phase,
      geographicServiceJobId: plan.geographic_job_id,
      geographicLocationsAvailable: total,
      geographicLocationsImported: Number(plan.imported_location_count),
      pendingGeographicLocations: remainingToImport,
      pendingLocationsForJobGeneration: pendingGeneration,
      duplicateGeographicLocations: Number(plan.duplicate_location_count),
      searchJobsGenerated: Number(plan.generated_job_count),
      duplicateJobs: Number(plan.duplicate_job_count),
      pendingJobs: Number(plan.pending_jobs),
      runningJobs: Number(plan.running_jobs),
      succeededJobs: Number(plan.succeeded_jobs),
      failedJobs: Number(plan.failed_jobs),
      geographicAnomalyCount: Number(plan.anomaly_count),
      geographicReconciliation: plan.geographic_reconciliation,
      cityResolution: plan.geographic_city_result,
      pauseRequested: plan.pause_requested,
      lastError: plan.last_error,
      createdAt: plan.created_at,
      updatedAt: plan.updated_at,
      finishedAt: plan.finished_at
    };
  }

  async function getJobs(planId, limit, offset) {
    const plan = await repository.getPlan(planId);
    if (!plan) return null;
    const jobs = await repository.getPlanJobs(planId, limit, offset);
    const total = Number(plan.job_rows);
    return {
      planId,
      limit,
      offset,
      total,
      nextOffset: offset + jobs.length < total ? offset + jobs.length : null,
      jobs
    };
  }

  async function pausePlan(planId) {
    const existing = await repository.getPlan(planId);
    if (!existing) return null;
    const requested = await repository.pausePlan(planId);
    if (!requested) {
      throw new PlannerError('Only queued or processing plans can be paused.', 409, 'PLAN_NOT_PAUSABLE');
    }
    const active = running.get(planId);
    if (active) await active;
    return getPlan(planId);
  }

  async function resumePlan(planId) {
    const plan = await repository.getPlan(planId);
    if (!plan) return null;
    if (plan.status === 'needs_resolution') {
      throw new PlannerError(
        'The city is ambiguous or unresolved; create a plan with a more specific city input.',
        409,
        'CITY_NEEDS_RESOLUTION'
      );
    }
    if (!await repository.resumePlan(planId)) {
      throw new PlannerError('Only paused or failed plans can be resumed.', 409, 'PLAN_NOT_RESUMABLE');
    }
    schedule(planId);
    return getPlan(planId);
  }

  async function expandPlan(planId, input) {
    const plan = await repository.getPlan(planId);
    if (!plan) return null;
    if (!plan.city_input || plan.status === 'needs_resolution') {
      throw new PlannerError('Expansion is only available for uniquely resolved city plans.', 409);
    }
    const city = await repository.getCityLocation(planId);
    const parents = await repository.getCityParentJobs(planId);
    if (!city || parents.length !== plan.keywords.length) {
      throw new PlannerError('The initial whole-city jobs are not ready for expansion.', 409);
    }
    const parentByKeyword = new Map(parents.map((parent) => [
      Number(parent.keyword_order),
      parent.job_id
    ]));
    let jobs;
    if (input.scope === 'neighborhoods') {
      const ids = input.geonameIds === undefined ? null :
        [...new Set(input.geonameIds.map(Number))];
      const locations = await repository.getExpansionLocations(planId, ids);
      if (ids && locations.length !== ids.length) {
        throw new PlannerError('One or more GeoNames IDs are not neighborhoods in this plan.', 404);
      }
      jobs = locations.flatMap((location) => plan.keywords.map((keyword, keywordOrder) =>
        expansionJob({
          plan,
          city,
          location,
          keyword,
          keywordOrder,
          parentJobId: parentByKeyword.get(keywordOrder),
          scope: 'neighborhood',
          key: `neighborhood:${location.geoname_id}:${keywordOrder}:${keyword}`,
          searchQuery: `${keyword} in ${location.name}, ${city.name}, ${plan.country_name || plan.country_code.trim()}`
        })
      ));
    } else {
      const path = input.partitionPath;
      const boundingBox = city.bounding_box;
      if (!boundingBox || boundingBox.type !== 'bounding_box') {
        throw new PlannerError('Geographic subdivision is unavailable because GeoNames supplied no bounding box.', 409);
      }
      const bounds = subdivideBoundingBox(boundingBox, path);
      const center = boundsCenter(bounds);
      jobs = plan.keywords.map((keyword, keywordOrder) =>
        expansionJob({
          plan,
          city,
          location: {
            ...city,
            latitude: center.latitude,
            longitude: center.longitude,
            bounding_box: { ...bounds, type: 'bounding_box', source: 'subdivision_of_geonames_bbox' }
          },
          keyword,
          keywordOrder,
          parentJobId: parentByKeyword.get(keywordOrder),
          scope: 'geographic_subdivision',
          key: `geographic_subdivision:${path}:${keywordOrder}:${keyword}`,
          searchQuery: `${keyword} in ${city.name} subdivision ${path}, ${plan.country_name || plan.country_code.trim()}`
        })
      );
    }
    const result = await repository.insertExpansionJobs(planId, jobs);
    return {
      planId,
      scope: input.scope,
      requestedJobs: jobs.length,
      createdJobs: result.inserted,
      duplicateJobs: result.duplicates
    };
  }

  async function claimJobs(input) {
    const jobs = await repository.claimJobs({
      ...input,
      leaseSeconds: config.jobLeaseSeconds
    });
    if (jobs === null) return null;
    return { planId: input.planId, workerId: input.workerId, leaseSeconds: config.jobLeaseSeconds, jobs };
  }

  async function saveJobResult(input) {
    const updated = await repository.saveJobResult(input);
    if (!updated) {
      throw new PlannerError(
        'The job lease is missing, expired, or owned by another worker.',
        409,
        'JOB_LEASE_NOT_OWNED'
      );
    }
    return {
      jobId: updated.job_id,
      status: updated.status,
      attemptCount: updated.attempt_count,
      updatedAt: updated.updated_at
    };
  }

  async function renewJobLease({ jobId, workerId }) {
    const updated = await repository.renewJobLease({
      jobId,
      workerId,
      leaseSeconds: config.jobLeaseSeconds
    });
    if (!updated) {
      throw new PlannerError(
        'The job lease is missing, expired, or owned by another worker.',
        409,
        'JOB_LEASE_NOT_OWNED'
      );
    }
    return {
      jobId: updated.job_id,
      workerId,
      leaseSeconds: config.jobLeaseSeconds,
      leaseExpiresAt: updated.lease_expires_at
    };
  }

  async function getAnomalies(planId, limit, offset) {
    const plan = await repository.getPlan(planId);
    if (!plan) return null;
    const anomalies = await repository.getPlanAnomalies(planId, limit, offset);
    const total = Number(plan.anomaly_count);
    return {
      planId,
      limit,
      offset,
      total,
      nextOffset: offset + anomalies.length < total ? offset + anomalies.length : null,
      anomalies
    };
  }

  async function resumePendingPlans() {
    const recovery = await repository.listResumablePlans();
    for (const planId of recovery.planIds) schedule(planId);
    return recovery;
  }

  async function shutdown() {
    stopping = true;
    await Promise.all([...running.values()]);
  }

  return {
    createPlan,
    getPlan,
    getJobs,
    getAnomalies,
    pausePlan,
    resumePlan,
    expandPlan,
    claimJobs,
    saveJobResult,
    renewJobLease,
    resumePendingPlans,
    shutdown
  };
}

function normalizeGeographicPlace(place, expectedCountryCode) {
  const geonameId = Number(place.geonameId);
  const latitude = Number(place.latitude);
  const longitude = Number(place.longitude);
  const population = place.population === null || place.population === undefined
    ? null
    : Number(place.population);
  if (!Number.isSafeInteger(geonameId) || geonameId <= 0 ||
      typeof place.name !== 'string' || !place.name.trim() ||
      place.countryCode !== expectedCountryCode ||
      !Number.isFinite(latitude) || latitude < -90 || latitude > 90 ||
      !Number.isFinite(longitude) || longitude < -180 || longitude > 180 ||
      place.featureClass !== 'P' ||
      typeof place.featureCode !== 'string' || !place.featureCode ||
      (population !== null && (!Number.isSafeInteger(population) || population < 0))) {
    throw new GeographicServiceError(
      `Geographic Discovery returned an invalid populated-place record (${place.geonameId})`
    );
  }
  return {
    ...place,
    geonameId,
    latitude,
    longitude,
    population
  };
}

function expansionJob({
  plan,
  city,
  location,
  keyword,
  keywordOrder,
  parentJobId,
  scope,
  key,
  searchQuery
}) {
  return {
    job_id: randomUUID(),
    dedupe_key: stableKey(key),
    keyword_order: keywordOrder,
    keyword,
    search_query: searchQuery,
    country_code: plan.country_code,
    city_name: location.name,
    region_name: location.region_name,
    region_code: location.region_code,
    geoname_id: location.geoname_id,
    latitude: location.latitude,
    longitude: location.longitude,
    bounding_box: location.bounding_box,
    population: location.population,
    priority: location.population,
    parent_job_id: parentJobId,
    search_scope: scope
  };
}

function subdivideBoundingBox(source, path) {
  let box = {
    north: Number(source.north),
    south: Number(source.south),
    east: Number(source.east),
    west: Number(source.west)
  };
  for (const direction of path) {
    const longitudeSpan = box.east >= box.west
      ? box.east - box.west
      : box.east + 360 - box.west;
    const latitudeSpan = box.north - box.south;
    if (longitudeSpan >= latitudeSpan) {
      const eastUnwrapped = box.east < box.west ? box.east + 360 : box.east;
      const midpoint = (box.west + eastUnwrapped) / 2;
      if (midpoint === box.west || midpoint === eastUnwrapped) {
        throw new PlannerError('Bounding-box precision is exhausted for this partition path.', 422);
      }
      box = direction === '0'
        ? { ...box, east: normalizeLongitude(midpoint) }
        : { ...box, west: normalizeLongitude(midpoint) };
    } else {
      const midpoint = (box.north + box.south) / 2;
      if (midpoint === box.south || midpoint === box.north) {
        throw new PlannerError('Bounding-box precision is exhausted for this partition path.', 422);
      }
      box = direction === '0'
        ? { ...box, north: midpoint }
        : { ...box, south: midpoint };
    }
  }
  return box;
}

function normalizeLongitude(value) {
  let longitude = value;
  while (longitude > 180) longitude -= 360;
  while (longitude < -180) longitude += 360;
  return longitude;
}

function boundsCenter(box) {
  const east = box.east < box.west ? box.east + 360 : box.east;
  return {
    latitude: (box.north + box.south) / 2,
    longitude: normalizeLongitude((box.west + east) / 2)
  };
}

module.exports = {
  createPlannerService,
  PlannerError,
  normalizeGeographicPlace,
  deterministicUuid,
  subdivideBoundingBox,
  boundsCenter
};
