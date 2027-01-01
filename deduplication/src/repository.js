'use strict';

const fs = require('node:fs/promises');
const path = require('node:path');
const { randomUUID } = require('node:crypto');
const { evaluatePair, clusterConflict, haversineMeters, DEFAULT_THRESHOLDS } = require('./matching');

const SCHEMA = 'deduplication';

function uniqueAppend(list, values) {
  const result = Array.isArray(list) ? [...list] : [];
  for (const value of values) {
    if (value === null || value === undefined || value === '') continue;
    if (!result.includes(value)) result.push(value);
  }
  return result;
}

function appendAlternateName(list, name, normalized, observationId) {
  const result = Array.isArray(list) ? [...list] : [];
  if (!name) return result;
  if (result.some((item) => item && item.normalized === normalized && item.name === name)) return result;
  result.push({ name, normalized, observationId: observationId || null });
  return result;
}

function appendConflict(list, entry) {
  const result = Array.isArray(list) ? [...list] : [];
  const key = `${entry.type}|${entry.existing}|${entry.incoming}`;
  if (result.some((item) => item && `${item.type}|${item.existing}|${item.incoming}` === key)) return result;
  result.push(entry);
  return result;
}

function observationTime(normalized, sourceRow) {
  const value = normalized.extractedAt || sourceRow.extracted_at || sourceRow.created_at || new Date().toISOString();
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? new Date().toISOString() : date.toISOString();
}

function applyObservationToBusiness(row, normalized, sourceRow, observationId, options = {}) {
  const countObservation = options.countObservation !== false;
  const dedupeConflicts = options.dedupeConflicts === true;
  const observedAt = observationTime(normalized, sourceRow);
  const incoming = {
    executionId: sourceRow.execution_id,
    planId: sourceRow.plan_id,
    coverageId: sourceRow.coverage_id,
    keyword: normalized.sourceKeyword,
    keywords: Array.isArray(normalized.sourceKeywords) ? normalized.sourceKeywords : []
  };
  const conflicts = Array.isArray(row.conflicts) ? [...row.conflicts] : [];
  const addConflict = (entry) => {
    if (!dedupeConflicts) {
      conflicts.push(entry);
      return;
    }
    const next = appendConflict(conflicts, entry);
    conflicts.length = 0;
    conflicts.push(...next);
  };
  if (row.phone_primary && normalized.phoneNormalized && row.phone_primary !== normalized.phoneNormalized) {
    addConflict({
      type: 'phone', existing: row.phone_primary, incoming: normalized.phoneNormalized,
      observationId, sourceBusinessId: sourceRow.business_id
    });
  }
  if (row.website_url_primary && normalized.websiteUrlNormalized && row.website_url_primary !== normalized.websiteUrlNormalized &&
      row.website_host_primary !== normalized.websiteHost) {
    addConflict({
      type: 'website', existing: row.website_url_primary, incoming: normalized.websiteUrlNormalized,
      observationId, sourceBusinessId: sourceRow.business_id
    });
  }
  if (row.normalized_address && normalized.addressNormalized && row.normalized_address !== normalized.addressNormalized) {
    addConflict({
      type: 'address', existing: row.normalized_address, incoming: normalized.addressNormalized,
      observationId, sourceBusinessId: sourceRow.business_id
    });
  }
  if (row.category && normalized.category && row.category !== normalized.category) {
    addConflict({
      type: 'category', existing: row.category, incoming: normalized.category,
      observationId, sourceBusinessId: sourceRow.business_id
    });
  }
  const currentReliable = row.coordinate_reliability === 'reliable';
  const incomingReliable = normalized.coordinateReliability === 'reliable';
  let latitude = row.latitude;
  let longitude = row.longitude;
  let coordinateReliability = row.coordinate_reliability;
  if (!currentReliable && incomingReliable) {
    latitude = normalized.latitudeNormalized;
    longitude = normalized.longitudeNormalized;
    coordinateReliability = 'reliable';
  } else if (coordinateReliability === 'missing' && normalized.coordinateReliability === 'unreliable') {
    latitude = normalized.latitudeNormalized;
    longitude = normalized.longitudeNormalized;
    coordinateReliability = 'unreliable';
  } else if (currentReliable && incomingReliable) {
    const distance = haversineMeters(
      { latitude: row.latitude, longitude: row.longitude },
      { latitude: normalized.latitudeNormalized, longitude: normalized.longitudeNormalized }
    );
    if (distance !== null && distance > DEFAULT_THRESHOLDS.coordinateConflictMeters) {
      addConflict({
        type: 'location', existing: `${row.latitude},${row.longitude}`,
        incoming: `${normalized.latitudeNormalized},${normalized.longitudeNormalized}`,
        distanceMeters: Number(distance.toFixed(2)), observationId, sourceBusinessId: sourceRow.business_id
      });
    }
  }
  const usePlaceId = normalized.placeIdReliable && (!row.place_id_reliable || !row.place_id_primary);
  const incomingIsCanonical = Boolean(
    normalized.companyNameNormalized &&
    normalized.companyNameNormalized === row.normalized_name &&
    (normalized.companyNameRaw || null) === (row.canonical_name || null)
  );
  // The canonical name is not an alternate. Recording it again made every unchanged
  // backfill replay look enriched and rewrote updated_at.
  const alternateNames = incomingIsCanonical
    ? (Array.isArray(row.alternate_names) ? [...row.alternate_names] : [])
    : appendAlternateName(row.alternate_names, normalized.companyNameRaw, normalized.companyNameNormalized, observationId);
  if (!incomingIsCanonical && normalized.companyNameNormalized && normalized.companyNameNormalized !== row.normalized_name) {
    if (!alternateNames.some((item) => item && item.normalized === row.normalized_name)) {
      alternateNames.push({ name: row.canonical_name, normalized: row.normalized_name, observationId: null });
    }
  }
  return {
    ...row,
    canonical_name: row.canonical_name || normalized.companyNameRaw || '(unnamed)',
    normalized_name: row.normalized_name || normalized.companyNameNormalized || '',
    place_id_primary: usePlaceId ? normalized.placeIdNormalized : (row.place_id_primary || normalized.placeIdNormalized),
    place_id_reliable: Boolean(row.place_id_reliable || normalized.placeIdReliable),
    country_code: row.country_code || normalized.countryCode,
    city: row.city || normalized.city,
    normalized_city: row.normalized_city || normalized.cityNormalized,
    address: row.address || normalized.addressRaw,
    normalized_address: row.normalized_address || normalized.addressNormalized,
    latitude,
    longitude,
    coordinate_reliability: coordinateReliability,
    phone_primary: row.phone_primary || normalized.phoneNormalized,
    website_url_primary: row.website_url_primary || normalized.websiteUrlNormalized,
    website_host_primary: row.website_host_primary || normalized.websiteHost,
    website_domain_primary: row.website_domain_primary || normalized.websiteRegisteredDomain,
    category: row.category || normalized.category,
    first_observed_at: row.first_observed_at ? (new Date(row.first_observed_at) <= new Date(observedAt) ? row.first_observed_at : observedAt) : observedAt,
    last_observed_at: row.last_observed_at ? (new Date(row.last_observed_at) >= new Date(observedAt) ? row.last_observed_at : observedAt) : observedAt,
    observation_count: Number(row.observation_count || 0) + (countObservation ? 1 : 0),
    source_execution_ids: uniqueAppend(row.source_execution_ids, [incoming.executionId]),
    source_plan_ids: uniqueAppend(row.source_plan_ids, [incoming.planId]),
    source_coverage_ids: uniqueAppend(row.source_coverage_ids, [incoming.coverageId]),
    search_keywords: uniqueAppend(row.search_keywords, [incoming.keyword, ...incoming.keywords]),
    alternate_names: alternateNames,
    conflicts
  };
}

function sameInstant(left, right) {
  if (!left && !right) return true;
  if (!left || !right) return false;
  const leftDate = new Date(left);
  const rightDate = new Date(right);
  if (Number.isNaN(leftDate.getTime()) || Number.isNaN(rightDate.getTime())) return left === right;
  return leftDate.getTime() === rightDate.getTime();
}

function businessFieldsChanged(before, after) {
  const scalar = [
    'canonical_name', 'normalized_name', 'place_id_primary', 'place_id_reliable',
    'country_code', 'city', 'normalized_city', 'address', 'normalized_address',
    'latitude', 'longitude', 'coordinate_reliability', 'phone_primary',
    'website_url_primary', 'website_host_primary', 'website_domain_primary', 'category'
  ];
  for (const field of scalar) {
    if ((before[field] ?? null) !== (after[field] ?? null)) return true;
  }
  const lists = [
    'source_execution_ids', 'source_plan_ids', 'source_coverage_ids', 'search_keywords',
    'alternate_names', 'conflicts'
  ];
  for (const field of lists) {
    if (JSON.stringify(before[field] || []) !== JSON.stringify(after[field] || [])) return true;
  }
  return !sameInstant(before.first_observed_at, after.first_observed_at) ||
    !sameInstant(before.last_observed_at, after.last_observed_at);
}

function enrichBusinessFromObservation(row, normalized, sourceRow, observationId) {
  const updated = applyObservationToBusiness(row, normalized, sourceRow, observationId, {
    countObservation: false,
    dedupeConflicts: true
  });
  return { row: updated, changed: businessFieldsChanged(row, updated) };
}

function jsonSame(left, right) {
  return JSON.stringify(left ?? null) === JSON.stringify(right ?? null);
}

function fieldsDiffer(before, after, fields) {
  return fields.some((field) => !jsonSame(before?.[field] ?? null, after?.[field] ?? null));
}

const ENRICHMENT_FIELDS = [
  'canonical_name', 'normalized_name', 'place_id_primary', 'place_id_reliable',
  'country_code', 'city', 'normalized_city', 'address', 'normalized_address',
  'latitude', 'longitude', 'coordinate_reliability', 'phone_primary',
  'website_url_primary', 'website_host_primary', 'website_domain_primary', 'category',
  'alternate_names', 'conflicts'
];
const PROVENANCE_FIELDS = [
  'source_execution_ids', 'source_plan_ids', 'source_coverage_ids', 'search_keywords'
];

function enrichmentFieldsChanged(before, after) {
  return fieldsDiffer(before, after, ENRICHMENT_FIELDS);
}

function provenanceFieldsChanged(before, after) {
  return fieldsDiffer(before, after, PROVENANCE_FIELDS);
}

function sameText(left, right) {
  const normalize = (value) => {
    if (value === null || value === undefined) return null;
    const text = String(value).trim();
    return text || null;
  };
  return normalize(left) === normalize(right);
}

function sameJson(left, right) {
  const stable = (value) => {
    if (Array.isArray(value)) return value.map(stable);
    if (value && typeof value === 'object') {
      return Object.keys(value).sort().reduce((acc, key) => {
        acc[key] = stable(value[key]);
        return acc;
      }, {});
    }
    return value ?? null;
  };
  return JSON.stringify(stable(left || {})) === JSON.stringify(stable(right || {}));
}

function observationSnapshotChanged(observation, normalized) {
  if (!observation) return true;
  return !sameText(observation.website_raw, normalized.websiteRaw) ||
    !sameText(observation.website_url_normalized, normalized.websiteUrlNormalized) ||
    !sameText(observation.website_host, normalized.websiteHost) ||
    !sameText(observation.website_registered_domain, normalized.websiteRegisteredDomain) ||
    !sameText(observation.phone_raw, normalized.phoneRaw) ||
    !sameText(observation.phone_normalized, normalized.phoneNormalized) ||
    !sameText(observation.address_raw, normalized.addressRaw) ||
    !sameText(observation.address_normalized, normalized.addressNormalized) ||
    !sameText(observation.category_raw, normalized.category) ||
    !sameText(observation.company_name_raw, normalized.companyNameRaw) ||
    !sameText(observation.company_name_normalized, normalized.companyNameNormalized) ||
    !sameText(observation.place_id_raw, normalized.placeIdRaw) ||
    !sameText(observation.place_id_normalized, normalized.placeIdNormalized) ||
    Boolean(observation.place_id_reliable) !== Boolean(normalized.placeIdReliable) ||
    !sameJson(observation.raw_details, normalized.rawDetails || {});
}

function provenanceGapSql(coverageExpr) {
  return `EXISTS (
    SELECT 1
    FROM (
      WITH RECURSIVE chain AS (
        SELECT business_id, status, merged_into, source_execution_ids, source_plan_ids,
               source_coverage_ids, search_keywords, 0 AS depth
        FROM ${SCHEMA}.businesses
        WHERE business_id = so.business_id
        UNION ALL
        SELECT b.business_id, b.status, b.merged_into, b.source_execution_ids, b.source_plan_ids,
               b.source_coverage_ids, b.search_keywords, chain.depth + 1
        FROM ${SCHEMA}.businesses b
        JOIN chain ON b.business_id = chain.merged_into
        WHERE chain.status = 'merged' AND chain.merged_into IS NOT NULL AND chain.depth < 32
      )
      SELECT * FROM chain
      WHERE status <> 'merged' OR merged_into IS NULL
      ORDER BY depth DESC
      LIMIT 1
    ) root
    WHERE NOT (COALESCE(root.source_execution_ids, '[]'::jsonb) @> jsonb_build_array(b.execution_id::text))
       OR (
         COALESCE(e.plan_id, j.plan_id) IS NOT NULL
         AND NOT (COALESCE(root.source_plan_ids, '[]'::jsonb) @> jsonb_build_array(COALESCE(e.plan_id, j.plan_id)::text))
       )
       OR (
         ${coverageExpr} IS NOT NULL
         AND NOT (COALESCE(root.source_coverage_ids, '[]'::jsonb) @> jsonb_build_array((${coverageExpr})::text))
       )
  )`;
}

// Exact Maps columns, not JavaScript-normalized text. A processed observation stores
// this object from the same row, so eligibility becomes false until the source changes.
const ELIGIBILITY_SNAPSHOT_SQL = `jsonb_build_object(
  'website', b.website,
  'phone_number', b.phone_number,
  'address', b.address,
  'business_category', b.business_category,
  'raw_details', COALESCE(b.raw_details, '{}'::jsonb)
)`;

const OBSERVATION_REFRESH_SQL = `(
  NOT (COALESCE(so.raw_payload, '{}'::jsonb) ? 'eligibilitySnapshot')
  OR so.raw_payload->'eligibilitySnapshot' IS DISTINCT FROM ${ELIGIBILITY_SNAPSHOT_SQL}
)`;

function mergeBusinessRows(target, source, targetCluster, sourceCluster) {
  const members = [...targetCluster, ...sourceCluster];
  const firstObserved = [target.first_observed_at, source.first_observed_at].filter(Boolean).sort()[0] ||
    target.first_observed_at || source.first_observed_at;
  const lastObserved = [target.last_observed_at, source.last_observed_at].filter(Boolean).sort().at(-1) ||
    target.last_observed_at || source.last_observed_at;
  // Each active root already carries the cumulative observation count of its merged cluster.
  const observationCount = Number(target.observation_count || 0) + Number(source.observation_count || 0);
  const executionIds = [];
  const planIds = [];
  const coverageIds = [];
  const keywords = [];
  for (const row of members) {
    executionIds.push(...(row.source_execution_ids || []));
    planIds.push(...(row.source_plan_ids || []));
    coverageIds.push(...(row.source_coverage_ids || []));
    keywords.push(...(row.search_keywords || []));
  }
  const alternateNames = [...(target.alternate_names || [])];
  for (const row of [source, ...sourceCluster.filter((item) => item.business_id !== source.business_id)]) {
    if (row.canonical_name && row.canonical_name !== target.canonical_name) {
      if (!alternateNames.some((item) => item && item.name === row.canonical_name)) {
        alternateNames.push({ name: row.canonical_name, normalized: row.normalized_name, observationId: null });
      }
    }
    for (const item of row.alternate_names || []) {
      if (item && !alternateNames.some((existing) => existing && existing.name === item.name)) alternateNames.push(item);
    }
  }
  const conflicts = [...(target.conflicts || [])];
  const addConflict = (entry) => {
    if (!conflicts.some((item) => item && item.type === entry.type && item.existing === entry.existing && item.incoming === entry.incoming)) {
      conflicts.push(entry);
    }
  };
  for (const entry of source.conflicts || []) {
    if (entry) addConflict(entry);
  }
  if (target.normalized_address && source.normalized_address && target.normalized_address !== source.normalized_address) {
    addConflict({ type: 'address', existing: target.normalized_address, incoming: source.normalized_address, sourceBusinessId: source.business_id });
  }
  if (target.phone_primary && source.phone_primary && target.phone_primary !== source.phone_primary) {
    addConflict({ type: 'phone', existing: target.phone_primary, incoming: source.phone_primary, sourceBusinessId: source.business_id });
  }
  if (target.website_url_primary && source.website_url_primary && target.website_url_primary !== source.website_url_primary &&
      target.website_host_primary !== source.website_host_primary) {
    addConflict({ type: 'website', existing: target.website_url_primary, incoming: source.website_url_primary, sourceBusinessId: source.business_id });
  }
  const targetReliable = target.coordinate_reliability === 'reliable';
  const sourceReliable = source.coordinate_reliability === 'reliable';
  let latitude = target.latitude;
  let longitude = target.longitude;
  let coordinateReliability = target.coordinate_reliability;
  if (!targetReliable && sourceReliable) {
    latitude = source.latitude;
    longitude = source.longitude;
    coordinateReliability = 'reliable';
  } else if (targetReliable && sourceReliable) {
    const distance = haversineMeters(
      { latitude: target.latitude, longitude: target.longitude },
      { latitude: source.latitude, longitude: source.longitude }
    );
    if (distance !== null && distance > DEFAULT_THRESHOLDS.coordinateConflictMeters) {
      addConflict({
        type: 'location', existing: `${target.latitude},${target.longitude}`,
        incoming: `${source.latitude},${source.longitude}`, distanceMeters: Number(distance.toFixed(2)),
        sourceBusinessId: source.business_id
      });
    }
  } else if (coordinateReliability === 'missing' && source.coordinate_reliability === 'unreliable') {
    latitude = source.latitude;
    longitude = source.longitude;
    coordinateReliability = 'unreliable';
  }
  const useSourcePlace = source.place_id_reliable && !target.place_id_reliable;
  return {
    ...target,
    canonical_name: target.canonical_name || source.canonical_name,
    normalized_name: target.normalized_name || source.normalized_name,
    place_id_primary: useSourcePlace ? source.place_id_primary : (target.place_id_primary || source.place_id_primary),
    place_id_reliable: Boolean(target.place_id_reliable || source.place_id_reliable),
    country_code: target.country_code || source.country_code,
    city: target.city || source.city,
    normalized_city: target.normalized_city || source.normalized_city,
    address: target.address || source.address,
    normalized_address: target.normalized_address || source.normalized_address,
    latitude,
    longitude,
    coordinate_reliability: coordinateReliability,
    phone_primary: target.phone_primary || source.phone_primary,
    website_url_primary: target.website_url_primary || source.website_url_primary,
    website_host_primary: target.website_host_primary || source.website_host_primary,
    website_domain_primary: target.website_domain_primary || source.website_domain_primary,
    category: target.category || source.category,
    first_observed_at: firstObserved,
    last_observed_at: lastObserved,
    observation_count: observationCount,
    source_execution_ids: uniqueAppend([], [...executionIds]),
    source_plan_ids: uniqueAppend([], [...planIds]),
    source_coverage_ids: uniqueAppend([], [...coverageIds]),
    search_keywords: uniqueAppend([], [...keywords]),
    alternate_names: alternateNames,
    conflicts
  };
}

function rowToProfile(row) {
  return {
    placeId: row.place_id_primary,
    placeIdReliable: row.place_id_reliable,
    normalizedName: row.normalized_name,
    normalizedPhone: row.phone_primary,
    websiteUrl: row.website_url_primary,
    websiteHost: row.website_host_primary,
    websiteDomain: row.website_domain_primary,
    websiteIsSocial: row.website_is_social || false,
    normalizedAddress: row.normalized_address,
    latitude: row.latitude,
    longitude: row.longitude,
    coordinateReliability: row.coordinate_reliability,
    countryCode: row.country_code,
    cityNormalized: row.normalized_city
  };
}

function businessToJson(row) {
  return {
    businessId: row.business_id,
    status: row.status,
    mergedInto: row.merged_into,
    canonicalName: row.canonical_name,
    normalizedName: row.normalized_name,
    placeId: row.place_id_primary,
    placeIdReliable: row.place_id_reliable,
    countryCode: row.country_code,
    city: row.city,
    normalizedCity: row.normalized_city,
    address: row.address,
    normalizedAddress: row.normalized_address,
    latitude: row.latitude,
    longitude: row.longitude,
    coordinateReliability: row.coordinate_reliability,
    phonePrimary: row.phone_primary,
    websiteUrlPrimary: row.website_url_primary,
    websiteHostPrimary: row.website_host_primary,
    websiteDomainPrimary: row.website_domain_primary,
    category: row.category,
    firstObservedAt: row.first_observed_at,
    lastObservedAt: row.last_observed_at,
    observationCount: Number(row.observation_count || 0),
    sourceExecutionIds: row.source_execution_ids || [],
    sourcePlanIds: row.source_plan_ids || [],
    sourceCoverageIds: row.source_coverage_ids || [],
    searchKeywords: row.search_keywords || [],
    alternateNames: row.alternate_names || [],
    conflicts: row.conflicts || [],
    createdAt: row.created_at,
    updatedAt: row.updated_at
  };
}

function jobToJson(row) {
  return {
    jobId: row.job_id,
    idempotencyKey: row.idempotency_key,
    mode: row.mode,
    filters: row.filters || {},
    batchSize: row.batch_size,
    status: row.status,
    checkpoint: row.checkpoint || {},
    metrics: row.metrics || {},
    error: row.error,
    createdAt: row.created_at,
    startedAt: row.started_at,
    updatedAt: row.updated_at,
    finishedAt: row.finished_at
  };
}

function websiteToJson(row) {
  return {
    websiteId: row.website_id,
    normalizedUrl: row.normalized_url,
    hostname: row.hostname,
    registeredDomain: row.registered_domain,
    scheme: row.scheme,
    path: row.path,
    query: row.query,
    isSocial: row.is_social,
    extractionStatus: row.extraction_status,
    firstObservedAt: row.first_observed_at,
    lastObservedAt: row.last_observed_at,
    observationCount: Number(row.observation_count || 0),
    businessCount: row.business_count === undefined ? undefined : Number(row.business_count),
    createdAt: row.created_at,
    updatedAt: row.updated_at
  };
}

function observationToJson(row) {
  return {
    observationId: row.observation_id,
    sourceSystem: row.source_system,
    sourceBusinessId: row.source_business_id,
    executionId: row.source_execution_id,
    searchJobId: row.source_search_job_id,
    planId: row.source_plan_id,
    coverageId: row.coverage_id,
    listingId: row.listing_id,
    businessId: row.business_id,
    raw: {
      placeId: row.place_id_raw,
      companyName: row.company_name_raw,
      phone: row.phone_raw,
      website: row.website_raw,
      address: row.address_raw,
      latitude: row.latitude_raw,
      longitude: row.longitude_raw,
      category: row.category_raw,
      searchQuery: row.search_query,
      extractedAt: row.extracted_at,
      rawDetails: row.raw_details
    },
    normalized: {
      placeId: row.place_id_normalized,
      placeIdReliable: row.place_id_reliable,
      companyName: row.company_name_normalized,
      phone: row.phone_normalized,
      websiteUrl: row.website_url_normalized,
      websiteHost: row.website_host,
      websiteRegisteredDomain: row.website_registered_domain,
      address: row.address_normalized,
      latitude: row.latitude_normalized,
      longitude: row.longitude_normalized,
      coordinateReliability: row.coordinate_reliability,
      countryCode: row.country_code,
      city: row.city,
      cityNormalized: row.city_normalized,
      sourceKeyword: row.source_keyword,
      sourceKeywords: row.source_keywords
    },
    ingestedAt: row.ingested_at,
    ingestedJobId: row.ingested_job_id
  };
}

class DeduplicationRepository {
  constructor(pool) {
    this.pool = pool;
  }

  async claimBusinessEvents(token, limit = 50) {
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.business_outbox o SET claim_token = $1,
         lease_expires_at = NOW() + INTERVAL '1 minute', attempts = attempts + 1
       WHERE o.event_id IN (
         SELECT event_id FROM ${SCHEMA}.business_outbox
         WHERE published_at IS NULL AND next_attempt_at <= NOW()
           AND (lease_expires_at IS NULL OR lease_expires_at <= NOW())
         ORDER BY event_sequence LIMIT $2 FOR UPDATE SKIP LOCKED)
       RETURNING *`, [token, limit]);
    return result.rows;
  }

  async markBusinessEventPublished(eventId, token) {
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.business_outbox SET published_at = NOW(),
         claim_token = NULL, lease_expires_at = NULL, last_error = NULL
       WHERE event_id = $1 AND claim_token = $2 RETURNING event_id`, [eventId, token]);
    return result.rowCount === 1;
  }

  async retryBusinessEvent(eventId, token, error, delayMs) {
    await this.pool.query(
      `UPDATE ${SCHEMA}.business_outbox SET claim_token = NULL,
         lease_expires_at = NULL, next_attempt_at = NOW() + ($3::int * INTERVAL '1 millisecond'),
         last_error = $4
       WHERE event_id = $1 AND claim_token = $2`,
      [eventId, token, delayMs, String(error).slice(0, 1000)]);
  }

  async ping() {
    await this.pool.query('SELECT 1');
  }

  async createJob({ jobId, idempotencyKey, mode, filters, batchSize }) {
    const result = await this.pool.query(
      `INSERT INTO ${SCHEMA}.jobs (job_id, idempotency_key, mode, filters, batch_size, status, metrics)
       VALUES ($1, $2, $3, $4::jsonb, $5, 'queued', '{}'::jsonb)
       ON CONFLICT (idempotency_key) DO NOTHING
       RETURNING *`,
      [jobId, idempotencyKey || null, mode, JSON.stringify(filters || {}), batchSize]
    );
    if (result.rows[0]) return { job: result.rows[0], created: true };
    if (idempotencyKey) {
      const existing = await this.pool.query(
        `SELECT * FROM ${SCHEMA}.jobs WHERE idempotency_key = $1`,
        [idempotencyKey]
      );
      if (existing.rows[0]) return { job: existing.rows[0], created: false };
    }
    throw new Error('Could not create deduplication job');
  }

  async getJob(jobId) {
    const result = await this.pool.query(`SELECT * FROM ${SCHEMA}.jobs WHERE job_id = $1`, [jobId]);
    return result.rows[0] || null;
  }

  async updateJobStatus(jobId, status, patch = {}) {
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.jobs SET
         status = $2,
         error = CASE WHEN $3::boolean THEN $4::jsonb ELSE error END,
         started_at = CASE WHEN $5::boolean THEN NOW() ELSE started_at END,
         finished_at = CASE WHEN $6::boolean THEN NOW() ELSE finished_at END,
         updated_at = NOW()
       WHERE job_id = $1 RETURNING *`,
      [
        jobId, status,
        Object.hasOwn(patch, 'error'), patch.error ? JSON.stringify(patch.error) : null,
        Boolean(patch.setStarted), Boolean(patch.setFinished)
      ]
    );
    return result.rows[0] || null;
  }

  async markJobRunning(jobId) {
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.jobs SET status = 'running', error = NULL,
         started_at = COALESCE(started_at, NOW()), updated_at = NOW()
       WHERE job_id = $1 AND status IN ('queued', 'running') RETURNING *`,
      [jobId]
    );
    return result.rows[0] || null;
  }

  async markJobCompleted(jobId, checkpoint, metrics) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const updated = await client.query(
        `UPDATE ${SCHEMA}.jobs SET status = 'completed', checkpoint = $2::jsonb, metrics = $3::jsonb,
           finished_at = NOW(), updated_at = NOW()
         WHERE job_id = $1 AND status IN ('queued', 'running') RETURNING *`,
        [jobId, JSON.stringify(checkpoint || {}), JSON.stringify(metrics || {})]
      );
      if (updated.rowCount) {
        await client.query(
          `INSERT INTO ${SCHEMA}.job_checkpoints (job_id, checkpoint_key, cursor, updated_at)
           VALUES ($1, 'source_cursor', $2::jsonb, NOW())
           ON CONFLICT (job_id, checkpoint_key) DO UPDATE SET cursor = EXCLUDED.cursor, updated_at = NOW()`,
          [jobId, JSON.stringify(checkpoint || {})]
        );
      }
      await client.query('COMMIT');
      return updated.rows[0] || null;
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    } finally {
      client.release();
    }
  }

  async updateJobProgress(jobId, checkpoint, metrics) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      await client.query(
        `UPDATE ${SCHEMA}.jobs SET checkpoint = $2::jsonb, metrics = $3::jsonb, updated_at = NOW()
         WHERE job_id = $1`,
        [jobId, JSON.stringify(checkpoint || {}), JSON.stringify(metrics || {})]
      );
      await client.query(
        `INSERT INTO ${SCHEMA}.job_checkpoints (job_id, checkpoint_key, cursor, updated_at)
         VALUES ($1, 'source_cursor', $2::jsonb, NOW())
         ON CONFLICT (job_id, checkpoint_key) DO UPDATE SET cursor = EXCLUDED.cursor, updated_at = NOW()`,
        [jobId, JSON.stringify(checkpoint || {})]
      );
      await client.query('COMMIT');
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    } finally {
      client.release();
    }
  }

  async pauseJob(jobId) {
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.jobs SET status = 'paused', updated_at = NOW()
       WHERE job_id = $1 AND status IN ('queued', 'running') RETURNING *`,
      [jobId]
    );
    return result.rows[0] || null;
  }

  async resumeJob(jobId) {
    const result = await this.pool.query(
      `UPDATE ${SCHEMA}.jobs SET status = 'running', error = NULL, updated_at = NOW()
       WHERE job_id = $1 AND status IN ('paused', 'failed') RETURNING *`,
      [jobId]
    );
    return result.rows[0] || null;
  }

  async recoverJobs() {
    const running = await this.pool.query(
      `SELECT job_id FROM ${SCHEMA}.jobs WHERE status IN ('queued', 'running') ORDER BY created_at`
    );
    return running.rows.map((row) => row.job_id);
  }

  async claimSourceBatch(job) {
    const filters = job.filters || {};
    const params = [];
    const where = [];
    const add = (value) => {
      params.push(value);
      return `$${params.length}`;
    };
    if (filters.country) where.push(`(p.country_code = ${add(filters.country)} OR j.country_code = ${add(filters.country)})`);
    if (filters.city) where.push(`LOWER(COALESCE(cs.coverage_city, p.city_input, j.city_name)) = LOWER(${add(filters.city)})`);
    if (filters.coverageId) {
      // A coverage session maps keywords to verified search plans. Historical
      // businesses from those same plans are eligible even when they were
      // first observed under an earlier coverage session. Never fall back to
      // city/country matching here.
      const coverageParam = add(filters.coverageId);
      const directCoverageParam = add(filters.coverageId);
      const plansCte = `SELECT plan_entry.value
          FROM coverage_engine.sessions cov, jsonb_each_text(COALESCE(cov.city_data->'plans', '{}'::jsonb)) AS plan_entry
          WHERE cov.coverage_id = ${coverageParam}::uuid`;
      where.push(`(
        COALESCE(e.plan_id::text, j.plan_id::text) = ANY(ARRAY(${plansCte}))
        OR EXISTS (
          SELECT 1
          FROM ${SCHEMA}.source_observations so
          JOIN ${SCHEMA}.businesses db ON db.business_id = so.business_id
          WHERE so.source_system = 'm04'
            AND so.source_business_id = b.business_id
            AND (
              so.source_plan_id::text = ANY(ARRAY(${plansCte}))
              OR so.coverage_id = ${directCoverageParam}::uuid
              OR db.source_coverage_ids @> jsonb_build_array(${directCoverageParam}::text)
              OR (
                jsonb_typeof(db.source_plan_ids) = 'array'
                AND db.source_plan_ids ?| ARRAY(${plansCte})
              )
            )
        )
      )`);
    }
    if (filters.planId) where.push(`COALESCE(e.plan_id::text, j.plan_id::text) = ${add(filters.planId)}::text`);
    if (filters.executionId) where.push(`b.execution_id = ${add(filters.executionId)}::uuid`);
    const checkpoint = job.checkpoint || {};
    const incremental = job.mode === 'incremental';
    const coverageExpr = filters.coverageId
      ? `${add(filters.coverageId)}::uuid`
      : 'cs.coverage_id';
    // A created_at cursor is only a backfill resume point. Incremental eligibility
    // is missing, stale source fields, or provenance not yet on the active root.
    // A checkpoint cannot hide a website filled after the first import.
    if (!incremental && checkpoint.createdAt && checkpoint.businessId) {
      where.push(`(b.created_at, b.business_id) > (${add(checkpoint.createdAt)}::timestamptz, ${add(checkpoint.businessId)}::uuid)`);
    }
    if (incremental) {
      where.push(`(so.observation_id IS NULL OR ${OBSERVATION_REFRESH_SQL} OR ${provenanceGapSql(coverageExpr)})`);
    }
    const limit = add(job.batch_size);
    const sql = `
      SELECT b.business_id, b.execution_id, b.search_job_id, b.listing_id, b.place_id,
             b.company_name, b.google_maps_url, b.website, b.phone_number, b.address,
             b.business_category, b.latitude, b.longitude, b.source_query, b.extracted_at,
             b.raw_details, b.created_at,
             b.created_at::text AS cursor_created_at,
             COALESCE(e.plan_id, j.plan_id) AS plan_id,
             p.country_code AS plan_country_code, p.country_input,
             p.city_input AS plan_city_input, p.keywords AS plan_keywords,
             j.keyword AS source_keyword, j.city_name AS job_city_name, j.country_code AS job_country_code,
             ${coverageExpr} AS coverage_id, cs.coverage_city, cs.coverage_country, cs.boundary
      FROM maps_worker.businesses b
      LEFT JOIN maps_worker.executions e ON e.execution_id = b.execution_id
      LEFT JOIN search_planner.search_jobs j ON j.job_id = b.search_job_id
      LEFT JOIN search_planner.search_plans p ON p.plan_id = COALESCE(e.plan_id, j.plan_id)
      LEFT JOIN LATERAL (
        SELECT s.coverage_id, s.city AS coverage_city, s.country AS coverage_country,
               s.city_data->'geography'->'resolvedCity'->'boundary' AS boundary
        FROM coverage_engine.sessions s, jsonb_each_text(COALESCE(s.city_data->'plans', '{}'::jsonb)) cp
        WHERE cp.value = COALESCE(e.plan_id, j.plan_id)::text
        ORDER BY s.created_at DESC LIMIT 1
      ) cs ON TRUE
      LEFT JOIN ${SCHEMA}.source_observations so
        ON so.source_system = 'm04' AND so.source_business_id = b.business_id
      ${where.length ? `WHERE ${where.join(' AND ')}` : ''}
      ORDER BY b.created_at, b.business_id
      LIMIT ${limit}`;
    const result = await this.pool.query(sql, params);
    return result.rows.map((row) => ({
      ...row,
      plan_id: row.plan_id || filters.planId || null,
      coverage_id: row.coverage_id || filters.coverageId || null
    }));
  }

  async acquireLocks(client, normalized) {
    const keys = [];
    if (normalized.placeIdReliable && normalized.placeIdNormalized) keys.push(`m06:place:${normalized.placeIdNormalized}`);
    if (normalized.phoneNormalized) keys.push(`m06:phone:${normalized.phoneNormalized}`);
    if (normalized.websiteUrlNormalized) keys.push(`m06:website:${normalized.websiteUrlNormalized}`);
    if (normalized.companyNameNormalized) {
      keys.push(`m06:name:${normalized.countryCode || ''}|${normalized.cityNormalized || ''}|${normalized.companyNameNormalized}`);
    }
    keys.sort();
    for (const key of keys) {
      await client.query('SELECT pg_advisory_xact_lock(hashtextextended($1, 0))', [key]);
    }
  }

  async resolveRoot(client, businessId) {
    let current = businessId;
    for (let depth = 0; depth < 32; depth += 1) {
      const result = await client.query(
        `SELECT business_id, status, merged_into FROM ${SCHEMA}.businesses WHERE business_id = $1`,
        [current]
      );
      const row = result.rows[0];
      if (!row) return null;
      if (row.status !== 'merged' || !row.merged_into) return row.business_id;
      current = row.merged_into;
    }
    return current;
  }

  async getClusterMembers(client, rootId) {
    const result = await client.query(
      `WITH RECURSIVE members AS (
         SELECT * FROM ${SCHEMA}.businesses WHERE business_id = $1
         UNION ALL
         SELECT b.* FROM ${SCHEMA}.businesses b JOIN members m ON b.merged_into = m.business_id
       ) SELECT * FROM members`,
      [rootId]
    );
    return result.rows;
  }

  async insertSourceObservation(client, sourceRow, normalized, jobId) {
    const result = await client.query(
      `INSERT INTO ${SCHEMA}.source_observations
        (observation_id, source_system, source_business_id, source_execution_id, source_search_job_id,
         source_plan_id, coverage_id, listing_id, place_id_raw, place_id_normalized, place_id_reliable,
         company_name_raw, company_name_normalized, phone_raw, phone_normalized, website_raw,
         website_url_normalized, website_host, website_registered_domain, address_raw, address_normalized,
         latitude_raw, longitude_raw, latitude_normalized, longitude_normalized, coordinate_reliability,
         country_code, city, city_normalized, category_raw, search_query, source_keyword, source_keywords,
         extracted_at, raw_details, raw_payload, ingested_job_id)
       VALUES ($1, 'm04', $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17,
               $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, $31, $32::jsonb, $33, $34::jsonb,
               $35::jsonb, $36)
       ON CONFLICT (source_system, source_business_id) DO NOTHING
       RETURNING observation_id`,
      [
        randomUUID(), sourceRow.business_id, sourceRow.execution_id, sourceRow.search_job_id || null,
        sourceRow.plan_id || null, sourceRow.coverage_id || null, sourceRow.listing_id || null,
        normalized.placeIdRaw, normalized.placeIdNormalized, normalized.placeIdReliable,
        normalized.companyNameRaw, normalized.companyNameNormalized, normalized.phoneRaw, normalized.phoneNormalized,
        normalized.websiteRaw, normalized.websiteUrlNormalized, normalized.websiteHost,
        normalized.websiteRegisteredDomain, normalized.addressRaw, normalized.addressNormalized,
        sourceRow.latitude, sourceRow.longitude, normalized.latitudeNormalized, normalized.longitudeNormalized,
        normalized.coordinateReliability, normalized.countryCode, normalized.city, normalized.cityNormalized,
        normalized.category, normalized.searchQuery, normalized.sourceKeyword,
        JSON.stringify(normalized.sourceKeywords || []), normalized.extractedAt,
        JSON.stringify(normalized.rawDetails || {}), JSON.stringify(normalized.rawPayload || {}), jobId
      ]
    );
    return result.rows[0]?.observation_id || null;
  }

  async insertIdentifiers(client, businessId, normalized, observationId) {
    const rows = [];
    if (normalized.placeIdNormalized) {
      rows.push(['place_id', normalized.placeIdNormalized, normalized.placeIdRaw, normalized.placeIdReliable ? 'verified' : 'unverified']);
    }
    if (normalized.phoneNormalized) rows.push(['phone', normalized.phoneNormalized, normalized.phoneRaw, 'verified']);
    if (normalized.websiteUrlNormalized) rows.push(['website_url', normalized.websiteUrlNormalized, normalized.websiteRaw, 'verified']);
    if (normalized.websiteHost) rows.push(['website_host', normalized.websiteHost, normalized.websiteRaw, 'verified']);
    if (normalized.websiteRegisteredDomain) rows.push(['website_domain', normalized.websiteRegisteredDomain, normalized.websiteRaw, 'verified']);
    if (normalized.addressNormalized) rows.push(['address', normalized.addressNormalized, normalized.addressRaw, 'verified']);
    if (normalized.companyNameNormalized) rows.push(['name', normalized.companyNameNormalized, normalized.companyNameRaw, 'verified']);
    for (const [type, value, original, reliability] of rows) {
      await client.query(
        `INSERT INTO ${SCHEMA}.business_identifiers
          (business_id, identifier_type, normalized_value, original_value, reliability, source_observation_id)
         VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING`,
        [businessId, type, value, original, reliability, observationId]
      );
    }
  }

  async upsertWebsite(client, businessId, normalized, sourceRow, observationId, options = {}) {
    if (!normalized.websiteUrlNormalized) return { websiteId: null, linkCreated: false };
    const countDelta = Number.isInteger(options.countDelta) ? options.countDelta : 1;
    const observedAt = observationTime(normalized, sourceRow);
    const website = await client.query(
      `INSERT INTO ${SCHEMA}.websites
        (website_id, normalized_url, hostname, registered_domain, scheme, path, query, is_social,
         first_observed_at, last_observed_at, observation_count)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $9, 1)
       ON CONFLICT (normalized_url) DO UPDATE SET
         last_observed_at = GREATEST(${SCHEMA}.websites.last_observed_at, EXCLUDED.last_observed_at),
         first_observed_at = LEAST(${SCHEMA}.websites.first_observed_at, EXCLUDED.first_observed_at),
         observation_count = ${SCHEMA}.websites.observation_count + $10,
         updated_at = CASE WHEN $10 > 0 THEN NOW() ELSE ${SCHEMA}.websites.updated_at END
       RETURNING website_id`,
      [
        randomUUID(), normalized.websiteUrlNormalized, normalized.websiteHost,
        normalized.websiteRegisteredDomain, normalized.websiteScheme, normalized.websitePath,
        normalized.websiteQuery, normalized.websiteIsSocial, observedAt, countDelta
      ]
    );
    const websiteId = website.rows[0].website_id;
    const link = await client.query(
      `INSERT INTO ${SCHEMA}.business_websites
        (business_id, website_id, raw_url, normalized_url, is_primary, first_source_observation_id)
       VALUES ($1, $2, $3, $4,
         NOT EXISTS (SELECT 1 FROM ${SCHEMA}.business_websites WHERE business_id = $1 AND is_primary = TRUE),
         $5)
       ON CONFLICT (business_id, website_id) DO NOTHING`,
      [businessId, websiteId, normalized.websiteRaw, normalized.websiteUrlNormalized, observationId]
    );
    return { websiteId, linkCreated: link.rowCount === 1 };
  }

  async insertBusinessFromObservation(client, normalized, sourceRow, observationId) {
    const businessId = randomUUID();
    const observedAt = observationTime(normalized, sourceRow);
    const nameRaw = normalized.companyNameRaw || '(unnamed)';
    const nameNormalized = normalized.companyNameNormalized || '';
    await client.query(
      `INSERT INTO ${SCHEMA}.businesses
        (business_id, status, canonical_name, normalized_name, place_id_primary, place_id_reliable,
         country_code, city, normalized_city, address, normalized_address, latitude, longitude,
         coordinate_reliability, phone_primary, website_url_primary, website_host_primary,
         website_domain_primary, category, first_observed_at, last_observed_at, observation_count,
         source_execution_ids, source_plan_ids, source_coverage_ids, search_keywords, alternate_names, conflicts)
       VALUES ($1, 'active', $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17,
               $18, $19, $19, 1, $20::jsonb, $21::jsonb, $22::jsonb, $23::jsonb, '[]'::jsonb, '[]'::jsonb)`,
      [
        businessId, nameRaw, nameNormalized, normalized.placeIdNormalized, normalized.placeIdReliable,
        normalized.countryCode, normalized.city, normalized.cityNormalized, normalized.addressRaw,
        normalized.addressNormalized, normalized.latitudeNormalized, normalized.longitudeNormalized,
        normalized.coordinateReliability, normalized.phoneNormalized, normalized.websiteUrlNormalized,
        normalized.websiteHost, normalized.websiteRegisteredDomain, normalized.category, observedAt,
        JSON.stringify(uniqueAppend([], [sourceRow.execution_id])),
        JSON.stringify(uniqueAppend([], [sourceRow.plan_id])),
        JSON.stringify(uniqueAppend([], [sourceRow.coverage_id])),
        JSON.stringify(uniqueAppend([], [normalized.sourceKeyword, ...(normalized.sourceKeywords || [])]))
      ]
    );
    return businessId;
  }

  async updateBusinessRow(client, row) {
    const result = await client.query(
      `UPDATE ${SCHEMA}.businesses SET
         status = $2, merged_into = $3, canonical_name = $4, normalized_name = $5,
         place_id_primary = $6, place_id_reliable = $7, country_code = $8, city = $9,
         normalized_city = $10, address = $11, normalized_address = $12, latitude = $13, longitude = $14,
         coordinate_reliability = $15, phone_primary = $16, website_url_primary = $17,
         website_host_primary = $18, website_domain_primary = $19, category = $20,
         first_observed_at = $21, last_observed_at = $22, observation_count = $23,
         source_execution_ids = $24::jsonb, source_plan_ids = $25::jsonb,
         source_coverage_ids = $26::jsonb, search_keywords = $27::jsonb,
         alternate_names = $28::jsonb, conflicts = $29::jsonb, updated_at = NOW()
       WHERE business_id = $1 RETURNING *`,
      [
        row.business_id, row.status, row.merged_into, row.canonical_name, row.normalized_name,
        row.place_id_primary, row.place_id_reliable, row.country_code, row.city, row.normalized_city,
        row.address, row.normalized_address, row.latitude, row.longitude, row.coordinate_reliability,
        row.phone_primary, row.website_url_primary, row.website_host_primary, row.website_domain_primary,
        row.category, row.first_observed_at, row.last_observed_at, row.observation_count,
        JSON.stringify(row.source_execution_ids || []), JSON.stringify(row.source_plan_ids || []),
        JSON.stringify(row.source_coverage_ids || []), JSON.stringify(row.search_keywords || []),
        JSON.stringify(row.alternate_names || []), JSON.stringify(row.conflicts || [])
      ]
    );
    return result.rows[0];
  }

  async getBusinessRow(client, businessId) {
    const result = await client.query(`SELECT * FROM ${SCHEMA}.businesses WHERE business_id = $1`, [businessId]);
    return result.rows[0] || null;
  }

  async findCandidates(client, normalized, excludeBusinessId, thresholds) {
    const clauses = [];
    const params = [];
    const add = (value) => {
      params.push(value);
      return `$${params.length}`;
    };
    if (normalized.phoneNormalized) {
      clauses.push(`SELECT bi.business_id FROM ${SCHEMA}.business_identifiers bi
        WHERE bi.identifier_type = 'phone' AND bi.normalized_value = ${add(normalized.phoneNormalized)}`);
    }
    if (normalized.websiteUrlNormalized) {
      clauses.push(`SELECT bi.business_id FROM ${SCHEMA}.business_identifiers bi
        WHERE bi.identifier_type = 'website_url' AND bi.normalized_value = ${add(normalized.websiteUrlNormalized)}`);
    }
    if (normalized.websiteHost && !normalized.websiteIsSocial) {
      clauses.push(`SELECT bi.business_id FROM ${SCHEMA}.business_identifiers bi
        WHERE bi.identifier_type = 'website_host' AND bi.normalized_value = ${add(normalized.websiteHost)}`);
    }
    if (normalized.companyNameNormalized && normalized.countryCode) {
      const nameParam = add(normalized.companyNameNormalized);
      const countryParam = add(normalized.countryCode);
      clauses.push(`SELECT b.business_id FROM ${SCHEMA}.businesses b
        WHERE b.country_code = ${countryParam} AND b.normalized_name % ${nameParam}
          AND similarity(b.normalized_name, ${nameParam}) >= 0.5`);
    }
    if (normalized.coordinateReliability === 'reliable' && normalized.countryCode &&
        Number.isFinite(normalized.latitudeNormalized) && Number.isFinite(normalized.longitudeNormalized)) {
      const radius = thresholds.proximityCandidateMeters;
      const latDelta = radius / 111320;
      const lonDelta = radius / (111320 * Math.max(0.01, Math.cos((normalized.latitudeNormalized * Math.PI) / 180)));
      const countryParam = add(normalized.countryCode);
      const minLat = add(normalized.latitudeNormalized - latDelta);
      const maxLat = add(normalized.latitudeNormalized + latDelta);
      const minLon = add(normalized.longitudeNormalized - lonDelta);
      const maxLon = add(normalized.longitudeNormalized + lonDelta);
      clauses.push(`SELECT b.business_id FROM ${SCHEMA}.businesses b
        WHERE b.country_code = ${countryParam} AND b.coordinate_reliability = 'reliable'
          AND b.latitude BETWEEN ${minLat} AND ${maxLat}
          AND b.longitude BETWEEN ${minLon} AND ${maxLon}`);
    }
    if (!clauses.length) return [];
    const excludeParam = add(excludeBusinessId);
    const limitParam = add(thresholds.maxCandidatesPerObservation);
    const sql = `
      SELECT DISTINCT c.business_id
      FROM (${clauses.join(' UNION ')}) c
      WHERE c.business_id <> ${excludeParam}
      LIMIT ${limitParam}`;
    const result = await client.query(sql, params);
    const roots = [];
    for (const row of result.rows) {
      const root = await this.resolveRoot(client, row.business_id);
      if (root && root !== excludeBusinessId && !roots.includes(root)) roots.push(root);
    }
    return roots;
  }

  async recordCandidate(client, jobId, businessA, businessB, outcome, score, evidence, reason, version, decisionId = null) {
    const [a, b] = businessA < businessB ? [businessA, businessB] : [businessB, businessA];
    const result = await client.query(
      `INSERT INTO ${SCHEMA}.match_candidates
        (candidate_id, job_id, business_a_id, business_b_id, outcome, score, evidence, reason, algorithm_version, decision_id)
       VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8, $9, $10)
       ON CONFLICT (business_a_id, business_b_id, algorithm_version) DO NOTHING
       RETURNING candidate_id`,
      [randomUUID(), jobId, a, b, outcome, score, JSON.stringify(evidence || {}), reason, version, decisionId]
    );
    return result.rows[0]?.candidate_id || null;
  }

  async recordAnomaly(client, jobId, observationId, businessId, code, details) {
    await client.query(
      `INSERT INTO ${SCHEMA}.anomalies (job_id, observation_id, business_id, code, details)
       VALUES ($1, $2, $3, $4, $5::jsonb)`,
      [jobId, observationId || null, businessId || null, code, JSON.stringify(details || {})]
    );
  }

  async mergeClusters(client, jobId, targetRootId, sourceRootId, evaluation, thresholds) {
    const target = await this.getBusinessRow(client, targetRootId);
    const source = await this.getBusinessRow(client, sourceRootId);
    if (!target || !source || target.status !== 'active' || source.status !== 'active') {
      return { merged: false, reason: 'invalid_cluster_state' };
    }
    if (targetRootId === sourceRootId) return { merged: false, reason: 'same_cluster' };
    const targetCluster = await this.getClusterMembers(client, targetRootId);
    const sourceCluster = await this.getClusterMembers(client, sourceRootId);
    for (const memberA of targetCluster) {
      for (const memberB of sourceCluster) {
        const conflict = clusterConflict(rowToProfile(memberA), rowToProfile(memberB), thresholds);
        if (conflict.conflict) {
          return {
            merged: false,
            reason: `transitive_conflict:${conflict.reasons.join('+')}`,
            conflict: { reasons: conflict.reasons, businessA: memberA.business_id, businessB: memberB.business_id, evidence: conflict.evidence }
          };
        }
      }
    }
    const targetBefore = { ...target };
    const merged = mergeBusinessRows(target, source, targetCluster, sourceCluster);
    await this.updateBusinessRow(client, merged);
    await client.query(
      `UPDATE ${SCHEMA}.businesses SET status = 'merged', merged_into = $2, updated_at = NOW() WHERE business_id = $1`,
      [sourceRootId, targetRootId]
    );
    const decisionId = randomUUID();
    await client.query(
      `INSERT INTO ${SCHEMA}.merge_decisions
        (decision_id, job_id, action, status, target_business_id, merged_business_id, score, evidence,
         reason, algorithm_version)
       VALUES ($1, $2, 'merge', 'active', $3, $4, $5, $6::jsonb, $7, $8)`,
      [
        decisionId, jobId, targetRootId, sourceRootId, evaluation.score,
        JSON.stringify({
          ...evaluation.evidence,
          targetBefore,
          sourceBefore: { ...source },
          clusterSizeBefore: { target: targetCluster.length, source: sourceCluster.length }
        }),
        evaluation.reason, thresholds.algorithmVersion || evaluation.evidence.algorithmVersion || 'm06-v1'
      ]
    );
    return { merged: true, decisionId, targetBusinessId: targetRootId, mergedBusinessId: sourceRootId, mergedRow: merged };
  }

  async lockActiveRoot(client, businessId) {
    let current = businessId;
    const seen = new Set();
    for (let depth = 0; depth < 32 && current && !seen.has(current); depth += 1) {
      seen.add(current);
      const row = (await client.query(
        `SELECT * FROM ${SCHEMA}.businesses WHERE business_id = $1 FOR UPDATE`,
        [current]
      )).rows[0];
      if (!row) return null;
      if (row.status !== 'merged' || !row.merged_into) return row;
      current = row.merged_into;
    }
    return null;
  }

  async linkExistingWebsite(client, businessId, normalized, observationId) {
    if (!normalized.websiteUrlNormalized) return { websiteId: null, linkCreated: false };
    const existing = await client.query(
      `SELECT website_id FROM ${SCHEMA}.websites WHERE normalized_url = $1`,
      [normalized.websiteUrlNormalized]
    );
    const websiteId = existing.rows[0]?.website_id || null;
    if (!websiteId) return { websiteId: null, linkCreated: false };
    const link = await client.query(
      `INSERT INTO ${SCHEMA}.business_websites
        (business_id, website_id, raw_url, normalized_url, is_primary, first_source_observation_id)
       VALUES ($1, $2, $3, $4,
         NOT EXISTS (SELECT 1 FROM ${SCHEMA}.business_websites WHERE business_id = $1 AND is_primary = TRUE),
         $5)
       ON CONFLICT (business_id, website_id) DO NOTHING`,
      [businessId, websiteId, normalized.websiteRaw, normalized.websiteUrlNormalized, observationId]
    );
    return { websiteId, linkCreated: link.rowCount === 1 };
  }

  async syncEligibilitySnapshot(client, observationId) {
    await client.query(
      `UPDATE ${SCHEMA}.source_observations so
       SET raw_payload = jsonb_set(
         COALESCE(so.raw_payload, '{}'::jsonb),
         '{eligibilitySnapshot}',
         ${ELIGIBILITY_SNAPSHOT_SQL},
         true
       )
       FROM maps_worker.businesses b
       WHERE so.observation_id = $1
         AND b.business_id = so.source_business_id
         AND (
           NOT (COALESCE(so.raw_payload, '{}'::jsonb) ? 'eligibilitySnapshot')
           OR so.raw_payload->'eligibilitySnapshot' IS DISTINCT FROM ${ELIGIBILITY_SNAPSHOT_SQL}
         )`,
      [observationId]
    );
  }

  async persistSourceSnapshot(client, observation, normalized) {
    if (observation && observationSnapshotChanged(observation, normalized)) {
      await this.refreshSourceObservation(client, observation.observation_id, normalized);
    }
    if (observation?.observation_id) await this.syncEligibilitySnapshot(client, observation.observation_id);
  }

  async refreshSourceObservation(client, observationId, normalized) {
    await client.query(
      `UPDATE ${SCHEMA}.source_observations
       SET place_id_raw = $2,
           place_id_normalized = $3,
           place_id_reliable = $4,
           company_name_raw = $5,
           company_name_normalized = $6,
           phone_raw = $7,
           phone_normalized = $8,
           website_raw = $9,
           website_url_normalized = $10,
           website_host = $11,
           website_registered_domain = $12,
           address_raw = $13,
           address_normalized = $14,
           latitude_raw = $15,
           longitude_raw = $16,
           latitude_normalized = $17,
           longitude_normalized = $18,
           coordinate_reliability = $19,
           country_code = $20,
           city = $21,
           city_normalized = $22,
           category_raw = $23,
           raw_details = $24::jsonb,
           extracted_at = COALESCE($25::timestamptz, extracted_at)
       WHERE observation_id = $1`,
      [
        observationId,
        normalized.placeIdRaw, normalized.placeIdNormalized, Boolean(normalized.placeIdReliable),
        normalized.companyNameRaw, normalized.companyNameNormalized,
        normalized.phoneRaw, normalized.phoneNormalized,
        normalized.websiteRaw, normalized.websiteUrlNormalized, normalized.websiteHost,
        normalized.websiteRegisteredDomain, normalized.addressRaw, normalized.addressNormalized,
        normalized.latitudeRaw ?? null, normalized.longitudeRaw ?? null,
        normalized.latitudeNormalized, normalized.longitudeNormalized, normalized.coordinateReliability,
        normalized.countryCode, normalized.city, normalized.cityNormalized, normalized.category,
        JSON.stringify(normalized.rawDetails || {}), normalized.extractedAt || null
      ]
    );
  }

  async enrichExistingObservation(client, sourceRow, normalized) {
    const locked = await client.query(
      `SELECT * FROM ${SCHEMA}.source_observations
       WHERE source_system = 'm04' AND source_business_id = $1
       FOR UPDATE`,
      [sourceRow.business_id]
    );
    const observation = locked.rows[0];
    if (!observation) return { skipped: true, businessId: null, provenanceUpdated: false, enriched: false };
    const observationId = observation.observation_id;
    const previousUrl = observation.website_url_normalized || null;
    const nextUrl = normalized.websiteUrlNormalized || null;
    const countDelta = nextUrl && nextUrl !== previousUrl ? 1 : 0;

    let rootId = observation.business_id ? await this.resolveRoot(client, observation.business_id) : null;
    if (!rootId && observation.business_id) {
      await this.persistSourceSnapshot(client, observation, normalized);
      return {
        skipped: true, businessId: null, observationId, provenanceUpdated: false,
        enriched: false, websiteLinkCreated: false, rootStatus: 'missing'
      };
    }
    if (!rootId && normalized.placeIdReliable && normalized.placeIdNormalized) {
      const owner = await client.query(
        `SELECT business_id FROM ${SCHEMA}.business_identifiers
         WHERE identifier_type = 'place_id' AND normalized_value = $1 AND reliability = 'verified'
         LIMIT 1`,
        [normalized.placeIdNormalized]
      );
      const ownerId = owner.rows[0]?.business_id || null;
      rootId = ownerId ? ((await this.resolveRoot(client, ownerId)) || ownerId) : null;
    }
    if (!rootId) {
      rootId = await this.insertBusinessFromObservation(client, normalized, sourceRow, observationId);
      await client.query(
        `UPDATE ${SCHEMA}.source_observations SET business_id = $2 WHERE observation_id = $1`,
        [observationId, rootId]
      );
      await this.insertIdentifiers(client, rootId, normalized, observationId);
      const website = await this.upsertWebsite(client, rootId, normalized, sourceRow, observationId, { countDelta: nextUrl ? 1 : 0 });
      await this.persistSourceSnapshot(client, observation, normalized);
      return {
        skipped: false,
        outcome: 'observation_enriched',
        businessId: rootId,
        observationId,
        websiteLinkCreated: website.linkCreated,
        enriched: true,
        provenanceUpdated: true,
        anomalies: []
      };
    }

    const owner = await this.lockActiveRoot(client, rootId);
    if (!owner || owner.status !== 'active') {
      if (owner) {
        const provenance = enrichBusinessFromObservation(owner, normalized, sourceRow, observationId);
        if (provenanceFieldsChanged(owner, provenance.row)) {
          await this.updateBusinessRow(client, {
            ...owner,
            source_execution_ids: provenance.row.source_execution_ids,
            source_plan_ids: provenance.row.source_plan_ids,
            source_coverage_ids: provenance.row.source_coverage_ids,
            search_keywords: provenance.row.search_keywords
          });
        }
      }
      await this.persistSourceSnapshot(client, observation, normalized);
      return {
        skipped: true, businessId: owner?.business_id || rootId, observationId, provenanceUpdated: false,
        enriched: false, websiteLinkCreated: false, rootStatus: owner ? owner.status : 'missing'
      };
    }
    if (owner.business_id !== observation.business_id && !observation.business_id) {
      await client.query(
        `UPDATE ${SCHEMA}.source_observations SET business_id = $2 WHERE observation_id = $1 AND business_id IS NULL`,
        [observationId, owner.business_id]
      );
    }
    const enriched = enrichBusinessFromObservation(owner, normalized, sourceRow, observationId);
    const fieldsChanged = enrichmentFieldsChanged(owner, enriched.row);
    const provenanceUpdated = provenanceFieldsChanged(owner, enriched.row);
    if (fieldsChanged || provenanceUpdated) await this.updateBusinessRow(client, enriched.row);
    if (fieldsChanged || provenanceUpdated || countDelta > 0) {
      await this.insertIdentifiers(client, owner.business_id, normalized, observationId);
    }
    let website = { websiteId: null, linkCreated: false };
    if (nextUrl && countDelta > 0) {
      website = await this.upsertWebsite(client, owner.business_id, normalized, sourceRow, observationId, { countDelta });
    } else if (nextUrl) {
      website = await this.linkExistingWebsite(client, owner.business_id, normalized, observationId);
    }
    if (website.linkCreated && !fieldsChanged && !provenanceUpdated) {
      await client.query(`UPDATE ${SCHEMA}.businesses SET updated_at = NOW() WHERE business_id = $1`, [owner.business_id]);
    }
    await this.persistSourceSnapshot(client, observation, normalized);
    if (!fieldsChanged && !website.linkCreated) {
      return {
        skipped: true,
        businessId: owner.business_id,
        observationId,
        provenanceUpdated,
        enriched: false,
        websiteLinkCreated: false,
        snapshotOnly: !provenanceUpdated
      };
    }
    return {
      skipped: false,
      outcome: 'observation_enriched',
      businessId: owner.business_id,
      observationId,
      websiteLinkCreated: website.linkCreated,
      enriched: true,
      provenanceUpdated,
      anomalies: []
    };
  }

  async ingestSourceRow(sourceRow, normalized, jobId, thresholds = DEFAULT_THRESHOLDS) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      await this.acquireLocks(client, normalized);
      const observationId = await this.insertSourceObservation(client, sourceRow, normalized, jobId);
      if (!observationId) {
        const enriched = await this.enrichExistingObservation(client, sourceRow, normalized);
        await client.query('COMMIT');
        return enriched;
      }
      const anomalies = [];
      if (normalized.phoneRaw && normalized.phoneReason === 'invalid_phone') {
        anomalies.push({ code: 'INVALID_PHONE', details: { raw: normalized.phoneRaw, countryCode: normalized.countryCode } });
      }
      if (normalized.websiteRaw && !normalized.websiteUrlNormalized) {
        anomalies.push({ code: 'INVALID_WEBSITE', details: { raw: normalized.websiteRaw } });
      }
      if (normalized.coordinateReliability === 'unreliable') {
        anomalies.push({
          code: 'UNRELIABLE_COORDINATES',
          details: { latitude: normalized.latitudeRaw, longitude: normalized.longitudeRaw, reason: normalized.coordinateReason }
        });
      }
      if (!normalized.companyNameRaw) {
        anomalies.push({ code: 'MISSING_BUSINESS_NAME', details: { sourceBusinessId: sourceRow.business_id } });
      }
      if (!normalized.countryCode) {
        anomalies.push({ code: 'MISSING_COUNTRY', details: { sourceBusinessId: sourceRow.business_id } });
      }

      let existingOwner = null;
      if (normalized.placeIdReliable && normalized.placeIdNormalized) {
        const existing = await client.query(
          `SELECT business_id FROM ${SCHEMA}.business_identifiers
           WHERE identifier_type = 'place_id' AND normalized_value = $1 AND reliability = 'verified'
           LIMIT 1`,
          [normalized.placeIdNormalized]
        );
        existingOwner = existing.rows[0]?.business_id || null;
      }

      if (existingOwner) {
        const rootId = (await this.resolveRoot(client, existingOwner)) || existingOwner;
        const owner = await this.getBusinessRow(client, rootId);
        const updatedOwner = applyObservationToBusiness(owner, normalized, sourceRow, observationId);
        await this.updateBusinessRow(client, updatedOwner);
        await this.insertIdentifiers(client, rootId, normalized, observationId);
        const website = await this.upsertWebsite(client, rootId, normalized, sourceRow, observationId);
        await client.query(`UPDATE ${SCHEMA}.source_observations SET business_id = $2 WHERE observation_id = $1`, [observationId, rootId]);
        for (const anomaly of anomalies) {
          await this.recordAnomaly(client, jobId, observationId, rootId, anomaly.code, anomaly.details);
        }
        await this.syncEligibilitySnapshot(client, observationId);
        await client.query('COMMIT');
        return {
          skipped: false,
          outcome: 'exact_place_id_match',
          businessId: rootId,
          ownerBusinessId: existingOwner,
          websiteLinkCreated: website.linkCreated,
          anomalies
        };
      }

      const newBusinessId = await this.insertBusinessFromObservation(client, normalized, sourceRow, observationId);
      await this.insertIdentifiers(client, newBusinessId, normalized, observationId);
      const website = await this.upsertWebsite(client, newBusinessId, normalized, sourceRow, observationId);
      await client.query(`UPDATE ${SCHEMA}.source_observations SET business_id = $2 WHERE observation_id = $1`, [observationId, newBusinessId]);
      for (const anomaly of anomalies) {
        await this.recordAnomaly(client, jobId, observationId, newBusinessId, anomaly.code, anomaly.details);
      }

      const candidateIds = await this.findCandidates(client, normalized, newBusinessId, thresholds);
      const newProfile = rowToProfile(await this.getBusinessRow(client, newBusinessId));
      const evaluations = [];
      for (const candidateRoot of candidateIds) {
        const candidateRow = await this.getBusinessRow(client, candidateRoot);
        if (!candidateRow || candidateRow.status !== 'active') continue;
        const evaluation = evaluatePair(newProfile, rowToProfile(candidateRow), thresholds);
        evaluations.push({ candidateRoot, candidateRow, evaluation });
      }
      evaluations.sort((a, b) => {
        const rank = (item) => (item.evaluation.outcome === 'automatic_merge' ? 2 : item.evaluation.outcome === 'ambiguous' ? 1 : 0);
        return rank(b) - rank(a) || b.evaluation.score - a.evaluation.score;
      });

      let mergedResult = null;
      const blockedAutomatic = [];
      for (const item of evaluations) {
        if (item.evaluation.outcome !== 'automatic_merge') continue;
        const merge = await this.mergeClusters(client, jobId, item.candidateRoot, newBusinessId, item.evaluation, thresholds);
        if (merge.merged) {
          await this.recordCandidate(
            client, jobId, item.candidateRoot, newBusinessId, 'automatic_merge', item.evaluation.score,
            item.evaluation.evidence, item.evaluation.reason, thresholds.algorithmVersion, merge.decisionId
          );
          mergedResult = { ...merge, evaluation: item.evaluation, targetBusinessId: item.candidateRoot };
          break;
        }
        blockedAutomatic.push({
          ...item,
          evaluation: {
            ...item.evaluation,
            outcome: 'ambiguous',
            reason: merge.reason,
            evidence: { ...item.evaluation.evidence, transitiveConflict: merge.conflict || null }
          }
        });
      }

      if (mergedResult) {
        await this.syncEligibilitySnapshot(client, observationId);
        await client.query('COMMIT');
        return {
          skipped: false,
          outcome: 'cross_identifier_merge',
          businessId: mergedResult.targetBusinessId,
          mergedBusinessId: newBusinessId,
          decisionId: mergedResult.decisionId,
          websiteLinkCreated: website.linkCreated,
          anomalies
        };
      }

      let ambiguousRecorded = 0;
      let distinctRecorded = 0;
      for (const item of [...evaluations, ...blockedAutomatic]) {
        const ev = item.evaluation;
        if (ev.outcome === 'ambiguous') {
          const inserted = await this.recordCandidate(
            client, jobId, newBusinessId, item.candidateRoot, 'ambiguous', ev.score, ev.evidence,
            ev.reason, thresholds.algorithmVersion
          );
          if (inserted) ambiguousRecorded += 1;
        } else if (ev.outcome === 'distinct') {
          const notable = ev.evidence.phoneMatch || ev.evidence.websiteUrlMatch || ev.evidence.websiteHostMatch ||
            ev.evidence.addressStatus !== 'unknown' || ev.reason === 'conflicting_evidence';
          if (notable) {
            const inserted = await this.recordCandidate(
              client, jobId, newBusinessId, item.candidateRoot, 'distinct', ev.score, ev.evidence,
              ev.reason, thresholds.algorithmVersion
            );
            if (inserted) distinctRecorded += 1;
          }
        }
      }
      await this.syncEligibilitySnapshot(client, observationId);
      await client.query('COMMIT');
      return {
        skipped: false,
        outcome: ambiguousRecorded > 0 ? 'ambiguous_match' : 'created',
        businessId: newBusinessId,
        ambiguousCandidates: ambiguousRecorded,
        distinctDecisions: distinctRecorded,
        websiteLinkCreated: website.linkCreated,
        anomalies
      };
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    } finally {
      client.release();
    }
  }

  async revertDecision(decisionId, jobId = null) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const decision = (await client.query(
        `SELECT * FROM ${SCHEMA}.merge_decisions WHERE decision_id = $1 FOR UPDATE`,
        [decisionId]
      )).rows[0];
      if (!decision) { await client.query('COMMIT'); return null; }
      if (decision.action !== 'merge' || decision.status !== 'active') {
        await client.query('COMMIT');
        return { error: 'DECISION_NOT_REVERTIBLE', decision };
      }
      const targetBefore = decision.evidence?.targetBefore;
      const sourceBefore = decision.evidence?.sourceBefore;
      if (!targetBefore || !sourceBefore) {
        await client.query('COMMIT');
        return { error: 'DECISION_SNAPSHOT_MISSING', decision };
      }
      const targetRow = await this.getBusinessRow(client, decision.target_business_id);
      const sourceRow = await this.getBusinessRow(client, decision.merged_business_id);
      if (!sourceRow || sourceRow.status !== 'merged' || sourceRow.merged_into !== decision.target_business_id) {
        await client.query('COMMIT');
        return { error: 'DECISION_NOT_REVERTIBLE_STATE', decision };
      }
      const laterMerges = await client.query(
        `SELECT 1 FROM ${SCHEMA}.merge_decisions
         WHERE action = 'merge' AND status = 'active' AND decision_id <> $1
           AND created_at > $2
           AND (target_business_id = ANY($3::uuid[]) OR merged_business_id = ANY($3::uuid[]))
         LIMIT 1`,
        [decisionId, decision.created_at, [decision.target_business_id, decision.merged_business_id]]
      );
      if (laterMerges.rowCount) {
        await client.query('COMMIT');
        return { error: 'DECISION_HAS_LATER_MERGES', decision };
      }
      if (sourceRow) {
        const restored = {
          ...sourceRow,
          ...sourceBefore,
          status: 'active',
          merged_into: null,
          updated_at: new Date().toISOString()
        };
        await this.updateBusinessRow(client, restored);
      }
      if (targetRow) {
        const restoredTarget = {
          ...targetRow,
          ...targetBefore,
          status: 'active',
          merged_into: null,
          updated_at: new Date().toISOString()
        };
        await this.updateBusinessRow(client, restoredTarget);
      }
      const revertId = randomUUID();
      await client.query(
        `INSERT INTO ${SCHEMA}.merge_decisions
          (decision_id, job_id, action, status, target_business_id, merged_business_id, score, evidence,
           reason, algorithm_version)
         VALUES ($1, $2, 'revert', 'completed', $3, $4, $5, $6::jsonb, $7, $8)`,
        [
          revertId, jobId || decision.job_id, decision.target_business_id, decision.merged_business_id,
          decision.score, JSON.stringify({ revertedDecisionId: decision.decision_id, evidence: decision.evidence }),
          'manual_revert', decision.algorithm_version
        ]
      );
      await client.query(
        `UPDATE ${SCHEMA}.merge_decisions
         SET status = 'reverted', reverted_at = NOW(), reverted_by_decision_id = $2
         WHERE decision_id = $1`,
        [decisionId, revertId]
      );
      await client.query('COMMIT');
      return {
        reverted: true,
        decisionId,
        revertDecisionId: revertId,
        targetBusinessId: decision.target_business_id,
        restoredBusinessId: decision.merged_business_id
      };
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    } finally {
      client.release();
    }
  }

  async getActiveRootOrSelf(client, businessId) {
    return this.resolveRoot(client, businessId);
  }

  async listBusinesses({ country, city, coverageId, planId, q, updatedSince, limit, offset }) {
    const params = [];
    const where = [`b.status = 'active'`];
    const add = (value) => { params.push(value); return `$${params.length}`; };
    if (country) where.push(`b.country_code = ${add(country)}`);
    if (city) where.push(`b.normalized_city = ${add(city)}`);
    if (coverageId) {
      // Verified coverage -> plan provenance includes historical businesses
      // observed under an earlier coverage for the same plan(s).
      const coverageParam = add(coverageId);
      const planParam = add(coverageId);
      const plansSql = `SELECT plan_entry.value
          FROM coverage_engine.sessions cov, jsonb_each_text(COALESCE(cov.city_data->'plans', '{}'::jsonb)) AS plan_entry
          WHERE cov.coverage_id = ${planParam}::uuid`;
      where.push(`(
        b.source_coverage_ids @> jsonb_build_array(${coverageParam}::text)
        OR (
          jsonb_typeof(b.source_plan_ids) = 'array'
          AND b.source_plan_ids ?| ARRAY(${plansSql})
        )
      )`);
    }
    if (planId) where.push(`b.source_plan_ids @> jsonb_build_array(${add(planId)}::text)`);
    if (q) where.push(`(b.canonical_name ILIKE ${add(`%${q}%`)} OR b.normalized_name % ${add(q)})`);
    if (updatedSince) where.push(`b.updated_at >= ${add(updatedSince)}::timestamptz`);
    const whereSql = `WHERE ${where.join(' AND ')}`;
    const orderSql = updatedSince
      ? 'ORDER BY b.updated_at ASC, b.business_id ASC'
      : 'ORDER BY b.last_observed_at DESC NULLS LAST, b.business_id';
    const count = await this.pool.query(`SELECT COUNT(*)::int AS total FROM ${SCHEMA}.businesses b ${whereSql}`, params);
    const rows = await this.pool.query(
      `SELECT b.* FROM ${SCHEMA}.businesses b ${whereSql}
       ${orderSql} LIMIT ${add(limit)} OFFSET ${add(offset)}`,
      params
    );
    return { total: count.rows[0].total, items: rows.rows.map(businessToJson) };
  }

  async getBusinessDetail(businessId) {
    const client = await this.pool.connect();
    try {
      const rootId = await this.resolveRoot(client, businessId);
      if (!rootId) return null;
      const row = await this.getBusinessRow(client, rootId);
      if (!row) return null;
      const members = await this.getClusterMembers(client, rootId);
      const memberIds = members.map((member) => member.business_id);
      const identifiers = (await client.query(
        `SELECT identifier_type, normalized_value, original_value, reliability, source_observation_id, business_id
         FROM ${SCHEMA}.business_identifiers WHERE business_id = ANY($1::uuid[])
         ORDER BY identifier_type, normalized_value`,
        [memberIds]
      )).rows;
      const websites = (await client.query(
        `SELECT bw.business_id, bw.website_id, bw.raw_url, bw.normalized_url, bw.is_primary,
                w.hostname, w.registered_domain, w.is_social, w.extraction_status
         FROM ${SCHEMA}.business_websites bw JOIN ${SCHEMA}.websites w USING (website_id)
         WHERE bw.business_id = ANY($1::uuid[]) ORDER BY bw.is_primary DESC, bw.normalized_url`,
        [memberIds]
      )).rows;
      const decisions = (await client.query(
        `SELECT * FROM ${SCHEMA}.merge_decisions
         WHERE target_business_id = ANY($1::uuid[]) OR merged_business_id = ANY($1::uuid[])
         ORDER BY created_at DESC`,
        [memberIds]
      )).rows;
      const groupedIdentifiers = {};
      for (const identifier of identifiers) {
        const type = identifier.identifier_type;
        if (!groupedIdentifiers[type]) groupedIdentifiers[type] = [];
        if (!groupedIdentifiers[type].some((item) => item.normalizedValue === identifier.normalized_value)) {
          groupedIdentifiers[type].push({
            normalizedValue: identifier.normalized_value,
            originalValues: identifiers.filter((i) => i.identifier_type === type && i.normalized_value === identifier.normalized_value)
              .map((i) => i.original_value).filter((v, idx, arr) => v && arr.indexOf(v) === idx),
            reliability: identifier.reliability,
            businessId: identifier.business_id,
            sourceObservationId: identifier.source_observation_id
          });
        }
      }
      return {
        ...businessToJson(row),
        requestedBusinessId: businessId,
        members: members.map((member) => ({
          businessId: member.business_id, status: member.status, mergedInto: member.merged_into,
          canonicalName: member.canonical_name, placeId: member.place_id_primary,
          observationCount: Number(member.observation_count || 0)
        })),
        identifiers: groupedIdentifiers,
        websites: websites.map((website) => ({
          websiteId: website.website_id, businessId: website.business_id, rawUrl: website.raw_url,
          normalizedUrl: website.normalized_url, isPrimary: website.is_primary,
          hostname: website.hostname, registeredDomain: website.registered_domain,
          isSocial: website.is_social, extractionStatus: website.extraction_status
        })),
        mergeHistory: decisions.map(decisionToJson)
      };
    } finally {
      client.release();
    }
  }

  async getBusinessSources(businessId, limit, offset) {
    const client = await this.pool.connect();
    try {
      const rootId = await this.resolveRoot(client, businessId);
      if (!rootId) return null;
      const members = await this.getClusterMembers(client, rootId);
      const memberIds = members.map((member) => member.business_id);
      const total = await this.pool.query(
        `SELECT COUNT(*)::int AS total FROM ${SCHEMA}.source_observations WHERE business_id = ANY($1::uuid[])`,
        [memberIds]
      );
      const rows = await this.pool.query(
        `SELECT * FROM ${SCHEMA}.source_observations WHERE business_id = ANY($1::uuid[])
         ORDER BY ingested_at, observation_id LIMIT $2 OFFSET $3`,
        [memberIds, limit, offset]
      );
      return { businessId: rootId, total: total.rows[0].total, items: rows.rows.map(observationToJson) };
    } finally {
      client.release();
    }
  }

  async getBusinessMatches(businessId, limit, offset) {
    const client = await this.pool.connect();
    try {
      const rootId = await this.resolveRoot(client, businessId);
      if (!rootId) return null;
      const members = await this.getClusterMembers(client, rootId);
      const memberIds = members.map((member) => member.business_id);
      const total = await this.pool.query(
        `SELECT COUNT(*)::int AS total FROM ${SCHEMA}.match_candidates
         WHERE business_a_id = ANY($1::uuid[]) OR business_b_id = ANY($1::uuid[])`,
        [memberIds]
      );
      const candidates = await this.pool.query(
        `SELECT * FROM ${SCHEMA}.match_candidates
         WHERE business_a_id = ANY($1::uuid[]) OR business_b_id = ANY($1::uuid[])
         ORDER BY created_at DESC, candidate_id LIMIT $2 OFFSET $3`,
        [memberIds, limit, offset]
      );
      const decisions = await this.pool.query(
        `SELECT * FROM ${SCHEMA}.merge_decisions
         WHERE target_business_id = ANY($1::uuid[]) OR merged_business_id = ANY($1::uuid[])
         ORDER BY created_at DESC`,
        [memberIds]
      );
      return {
        businessId: rootId,
        total: total.rows[0].total,
        items: candidates.rows.map(candidateToJson),
        mergeHistory: decisions.rows.map(decisionToJson)
      };
    } finally {
      client.release();
    }
  }

  async listWebsites({ domain, limit, offset }) {
    const params = [];
    const where = [];
    if (domain) {
      params.push(domain);
      where.push(`(w.registered_domain = $${params.length} OR w.hostname = $${params.length})`);
    }
    const whereSql = where.length ? `WHERE ${where.join(' AND ')}` : '';
    const count = await this.pool.query(`SELECT COUNT(*)::int AS total FROM ${SCHEMA}.websites w ${whereSql}`, params);
    const rows = await this.pool.query(
      `WITH RECURSIVE roots AS (
         SELECT business_id, business_id AS root_id FROM ${SCHEMA}.businesses WHERE status = 'active'
         UNION ALL
         SELECT b.business_id, r.root_id FROM ${SCHEMA}.businesses b
         JOIN roots r ON b.merged_into = r.business_id WHERE b.status = 'merged'
       )
       SELECT w.*, (SELECT COUNT(DISTINCT r.root_id)::int FROM ${SCHEMA}.business_websites bw
                     JOIN roots r ON r.business_id = bw.business_id
                     WHERE bw.website_id = w.website_id) AS business_count
       FROM ${SCHEMA}.websites w ${whereSql}
       ORDER BY w.normalized_url LIMIT $${params.length + 1} OFFSET $${params.length + 2}`,
      [...params, limit, offset]
    );
    return { total: count.rows[0].total, items: rows.rows.map(websiteToJson) };
  }

  async getWebsiteBusinesses(websiteId, limit, offset) {
    const website = await this.pool.query(`SELECT * FROM ${SCHEMA}.websites WHERE website_id = $1`, [websiteId]);
    if (!website.rows[0]) return null;
    const client = await this.pool.connect();
    try {
      const links = await client.query(
        `SELECT DISTINCT bw.business_id FROM ${SCHEMA}.business_websites bw WHERE bw.website_id = $1`,
        [websiteId]
      );
      const rootIds = [];
      for (const link of links.rows) {
        const root = await this.resolveRoot(client, link.business_id);
        if (root && !rootIds.includes(root)) rootIds.push(root);
      }
      const total = rootIds.length;
      const pageIds = rootIds.slice(offset, offset + limit);
      const rows = pageIds.length ? (await client.query(
        `SELECT * FROM ${SCHEMA}.businesses WHERE business_id = ANY($1::uuid[])
         ORDER BY canonical_name, business_id`,
        [pageIds]
      )).rows : [];
      return {
        website: websiteToJson(website.rows[0]),
        total,
        items: rows.map(businessToJson)
      };
    } finally {
      client.release();
    }
  }

  async listAnomalies(jobId, limit, offset, code) {
    const params = [jobId];
    let where = `job_id = $1`;
    if (code) { params.push(code); where += ` AND code = $2`; }
    const total = await this.pool.query(`SELECT COUNT(*)::int AS total FROM ${SCHEMA}.anomalies WHERE ${where}`, params);
    const rows = await this.pool.query(
      `SELECT * FROM ${SCHEMA}.anomalies WHERE ${where}
       ORDER BY anomaly_id LIMIT $${params.length + 1} OFFSET $${params.length + 2}`,
      [...params, limit, offset]
    );
    return {
      total: total.rows[0].total,
      items: rows.rows.map((row) => ({
        anomalyId: row.anomaly_id, jobId: row.job_id, observationId: row.observation_id,
        businessId: row.business_id, code: row.code, details: row.details, createdAt: row.created_at
      }))
    };
  }

  async recordJobAnomaly(jobId, code, details, observationId = null, businessId = null) {
    const client = await this.pool.connect();
    try {
      await this.recordAnomaly(client, jobId, observationId, businessId, code, details);
    } finally {
      client.release();
    }
  }

  async getRegistrySummary() {
    const result = await this.pool.query(
      `SELECT
         (SELECT COUNT(*)::int FROM ${SCHEMA}.source_observations) AS observations,
         (SELECT COUNT(DISTINCT place_id_normalized)::int FROM ${SCHEMA}.source_observations WHERE place_id_reliable = TRUE) AS unique_place_ids,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.businesses WHERE status = 'active') AS canonical_businesses,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.businesses WHERE status = 'merged') AS merged_businesses,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.websites) AS unique_website_urls,
         (SELECT COUNT(DISTINCT registered_domain)::int FROM ${SCHEMA}.websites) AS unique_website_domains,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.business_websites) AS website_business_links,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.match_candidates WHERE outcome = 'ambiguous') AS ambiguous_candidates,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.merge_decisions WHERE action = 'merge' AND status = 'active') AS active_merges,
         (SELECT COUNT(*)::int FROM ${SCHEMA}.anomalies) AS anomalies`
    );
    return result.rows[0];
  }
}

function candidateToJson(row) {
  return {
    candidateId: row.candidate_id,
    jobId: row.job_id,
    businessAId: row.business_a_id,
    businessBId: row.business_b_id,
    outcome: row.outcome,
    score: row.score,
    evidence: row.evidence,
    reason: row.reason,
    algorithmVersion: row.algorithm_version,
    decisionId: row.decision_id,
    createdAt: row.created_at
  };
}

function decisionToJson(row) {
  const evidence = row.evidence || {};
  return {
    decisionId: row.decision_id,
    jobId: row.job_id,
    action: row.action,
    status: row.status,
    targetBusinessId: row.target_business_id,
    mergedBusinessId: row.merged_business_id,
    score: row.score,
    reason: row.reason,
    algorithmVersion: row.algorithm_version,
    evidence: {
      rule: evidence.rule,
      nameSimilarity: evidence.nameSimilarity,
      distanceMeters: evidence.distanceMeters,
      phoneMatch: evidence.phoneMatch,
      websiteUrlMatch: evidence.websiteUrlMatch,
      websiteHostMatch: evidence.websiteHostMatch,
      addressStatus: evidence.addressStatus,
      conflicts: evidence.conflicts || null,
      transitiveConflict: evidence.transitiveConflict || null
    },
    createdAt: row.created_at,
    revertedAt: row.reverted_at,
    revertedByDecisionId: row.reverted_by_decision_id
  };
}

async function runMigrations(pool) {
  const directory = path.join(__dirname, '..', 'db', 'migrations');
  const files = (await fs.readdir(directory)).filter((file) => file.endsWith('.sql')).sort();
  const client = await pool.connect();
  try {
    await client.query(`CREATE SCHEMA IF NOT EXISTS ${SCHEMA}`);
    await client.query(
      `CREATE TABLE IF NOT EXISTS ${SCHEMA}.schema_migrations (
         version TEXT PRIMARY KEY,
         applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
       )`
    );
    for (const file of files) {
      const version = file.replace(/\.sql$/, '');
      const applied = await client.query(
        `SELECT 1 FROM ${SCHEMA}.schema_migrations WHERE version = $1`,
        [version]
      );
      if (applied.rowCount) continue;
      const sql = await fs.readFile(path.join(directory, file), 'utf8');
      await client.query('BEGIN');
      try {
        await client.query(sql);
        await client.query(`INSERT INTO ${SCHEMA}.schema_migrations (version) VALUES ($1)`, [version]);
        await client.query('COMMIT');
      } catch (error) {
        await client.query('ROLLBACK');
        throw error;
      }
    }
  } finally {
    client.release();
  }
}

module.exports = {
  DeduplicationRepository,
  runMigrations,
  jobToJson,
  businessToJson,
  websiteToJson,
  observationToJson,
  candidateToJson,
  decisionToJson,
  enrichBusinessFromObservation,
  businessFieldsChanged
};
