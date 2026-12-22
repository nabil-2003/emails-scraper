'use strict';

const { compareAddresses } = require('./normalize');

const ALGORITHM_VERSION = 'm06-v1';

const DEFAULT_THRESHOLDS = Object.freeze({
  algorithmVersion: ALGORITHM_VERSION,
  addressCompatibleMinSimilarity: 0.8,
  fuzzyPhoneNameMinSimilarity: 0.9,
  fuzzyPhoneMaxDistanceMeters: 50,
  fuzzyWebsiteNameMinSimilarity: 0.95,
  fuzzyWebsiteMaxDistanceMeters: 30,
  ambiguousNameMinSimilarity: 0.82,
  ambiguousProximityMeters: 150,
  coordinateConflictMeters: 250,
  autoMergeMinScore: 0.75,
  maxCandidatesPerObservation: 100,
  proximityCandidateMeters: 200
});

function loadThresholds(env = process.env) {
  const number = (name, fallback) => {
    const value = Number(env[name]);
    return Number.isFinite(value) && value > 0 ? value : fallback;
  };
  return {
    algorithmVersion: env.DEDUP_ALGORITHM_VERSION || ALGORITHM_VERSION,
    addressCompatibleMinSimilarity: number('DEDUP_ADDRESS_COMPATIBLE_MIN_SIMILARITY', DEFAULT_THRESHOLDS.addressCompatibleMinSimilarity),
    fuzzyPhoneNameMinSimilarity: number('DEDUP_FUZZY_PHONE_NAME_MIN_SIMILARITY', DEFAULT_THRESHOLDS.fuzzyPhoneNameMinSimilarity),
    fuzzyPhoneMaxDistanceMeters: number('DEDUP_FUZZY_PHONE_MAX_DISTANCE_METERS', DEFAULT_THRESHOLDS.fuzzyPhoneMaxDistanceMeters),
    fuzzyWebsiteNameMinSimilarity: number('DEDUP_FUZZY_WEBSITE_NAME_MIN_SIMILARITY', DEFAULT_THRESHOLDS.fuzzyWebsiteNameMinSimilarity),
    fuzzyWebsiteMaxDistanceMeters: number('DEDUP_FUZZY_WEBSITE_MAX_DISTANCE_METERS', DEFAULT_THRESHOLDS.fuzzyWebsiteMaxDistanceMeters),
    ambiguousNameMinSimilarity: number('DEDUP_AMBIGUOUS_NAME_MIN_SIMILARITY', DEFAULT_THRESHOLDS.ambiguousNameMinSimilarity),
    ambiguousProximityMeters: number('DEDUP_AMBIGUOUS_PROXIMITY_METERS', DEFAULT_THRESHOLDS.ambiguousProximityMeters),
    coordinateConflictMeters: number('DEDUP_COORDINATE_CONFLICT_METERS', DEFAULT_THRESHOLDS.coordinateConflictMeters),
    autoMergeMinScore: number('DEDUP_AUTO_MERGE_MIN_SCORE', DEFAULT_THRESHOLDS.autoMergeMinScore),
    maxCandidatesPerObservation: number('DEDUP_MAX_CANDIDATES_PER_OBSERVATION', DEFAULT_THRESHOLDS.maxCandidatesPerObservation),
    proximityCandidateMeters: number('DEDUP_PROXIMITY_CANDIDATE_METERS', DEFAULT_THRESHOLDS.proximityCandidateMeters)
  };
}

function haversineMeters(a, b) {
  if (!a || !b) return null;
  const lat1 = Number(a.latitude ?? a.latitudeNormalized);
  const lon1 = Number(a.longitude ?? a.longitudeNormalized);
  const lat2 = Number(b.latitude ?? b.latitudeNormalized);
  const lon2 = Number(b.longitude ?? b.longitudeNormalized);
  if (![lat1, lon1, lat2, lon2].every(Number.isFinite)) return null;
  const toRad = (deg) => (deg * Math.PI) / 180;
  const dLat = toRad(lat2 - lat1);
  const dLon = toRad(lon2 - lon1);
  const h = Math.sin(dLat / 2) ** 2 + Math.cos(toRad(lat1)) * Math.cos(toRad(lat2)) * Math.sin(dLon / 2) ** 2;
  return 2 * 6371008.8 * Math.asin(Math.min(1, Math.sqrt(h)));
}

function levenshtein(a, b) {
  if (a === b) return 0;
  if (!a.length) return b.length;
  if (!b.length) return a.length;
  let previous = Array.from({ length: b.length + 1 }, (_, i) => i);
  for (let i = 1; i <= a.length; i += 1) {
    const current = [i];
    for (let j = 1; j <= b.length; j += 1) {
      const cost = a[i - 1] === b[j - 1] ? 0 : 1;
      current[j] = Math.min(current[j - 1] + 1, previous[j] + 1, previous[j - 1] + cost);
    }
    previous = current;
  }
  return previous[b.length];
}

function nameSimilarity(a, b) {
  if (!a || !b) return null;
  if (a === b) return 1;
  const tokensA = new Set(a.split(' '));
  const tokensB = new Set(b.split(' '));
  let intersection = 0;
  for (const token of tokensA) if (tokensB.has(token)) intersection += 1;
  const union = tokensA.size + tokensB.size - intersection;
  const jaccard = union ? intersection / union : 0;
  const compactA = a.replace(/\s+/g, '');
  const compactB = b.replace(/\s+/g, '');
  const maxLen = Math.max(compactA.length, compactB.length);
  const edit = maxLen ? 1 - levenshtein(compactA, compactB) / maxLen : 0;
  return Math.max(jaccard, edit);
}

function toProfile(value) {
  return {
    placeId: value.placeId ?? value.place_id_primary ?? value.placeIdNormalized ?? null,
    placeIdReliable: Boolean(value.placeIdReliable ?? value.place_id_reliable ?? false),
    normalizedName: value.normalizedName ?? value.normalized_name ?? value.companyNameNormalized ?? null,
    normalizedPhone: value.normalizedPhone ?? value.phone_primary ?? value.phoneNormalized ?? null,
    websiteUrl: value.websiteUrl ?? value.website_url_primary ?? value.websiteUrlNormalized ?? null,
    websiteHost: value.websiteHost ?? value.website_host_primary ?? value.websiteHost ?? null,
    websiteDomain: value.websiteDomain ?? value.website_domain_primary ?? value.websiteRegisteredDomain ?? null,
    websiteIsSocial: Boolean(value.websiteIsSocial ?? false),
    normalizedAddress: value.normalizedAddress ?? value.normalized_address ?? value.addressNormalized ?? null,
    latitude: value.latitude ?? value.latitudeNormalized ?? null,
    longitude: value.longitude ?? value.longitudeNormalized ?? null,
    coordinateReliability: value.coordinateReliability ?? value.coordinate_reliability ?? 'missing',
    countryCode: value.countryCode ?? value.country_code ?? null,
    cityNormalized: value.cityNormalized ?? value.normalized_city ?? null
  };
}

function evaluatePair(profileA, profileB, thresholds = DEFAULT_THRESHOLDS) {
  const a = toProfile(profileA);
  const b = toProfile(profileB);
  const nameSim = nameSimilarity(a.normalizedName, b.normalizedName);
  const bothReliable = a.coordinateReliability === 'reliable' && b.coordinateReliability === 'reliable';
  const distance = bothReliable ? haversineMeters(a, b) : null;
  const phoneMatch = Boolean(a.normalizedPhone && b.normalizedPhone && a.normalizedPhone === b.normalizedPhone);
  const phoneConflict = Boolean(a.normalizedPhone && b.normalizedPhone && a.normalizedPhone !== b.normalizedPhone);
  const websiteUrlMatch = Boolean(a.websiteUrl && b.websiteUrl && a.websiteUrl === b.websiteUrl);
  const websiteHostMatch = Boolean(!a.websiteIsSocial && !b.websiteIsSocial && a.websiteHost && b.websiteHost && a.websiteHost === b.websiteHost);
  const websiteDomainMatch = Boolean(!a.websiteIsSocial && !b.websiteIsSocial && a.websiteDomain && b.websiteDomain && a.websiteDomain === b.websiteDomain);
  const aHasWebsite = Boolean(a.websiteUrl || a.websiteHost);
  const bHasWebsite = Boolean(b.websiteUrl || b.websiteHost);
  // Missing website fields are never a conflict; only two present, different websites conflict.
  // Two different social profiles (e.g. different Instagram accounts) are not treated as a
  // website conflict; a social URL against a different non-social website is.
  const bothSocial = a.websiteIsSocial && b.websiteIsSocial;
  const websiteConflict = Boolean(
    aHasWebsite && bHasWebsite && !websiteUrlMatch && !websiteHostMatch && !bothSocial
  );
  const placeIdMatch = Boolean(a.placeIdReliable && b.placeIdReliable && a.placeId && a.placeId === b.placeId);
  const placeIdConflict = Boolean(a.placeIdReliable && b.placeIdReliable && a.placeId && b.placeId && a.placeId !== b.placeId);
  const address = compareAddresses(a.normalizedAddress, b.normalizedAddress);
  const addressCompatible = address.status === 'compatible';
  const addressConflict = address.status === 'conflict';
  const coordinateConflict = Boolean(distance !== null && distance > thresholds.coordinateConflictMeters);
  const sameCity = Boolean(a.cityNormalized && b.cityNormalized && a.cityNormalized === b.cityNormalized);
  const sameCountry = Boolean(a.countryCode && b.countryCode && a.countryCode === b.countryCode);
  const cityOrCountryConflict = Boolean(
    (a.countryCode && b.countryCode && a.countryCode !== b.countryCode) ||
    (sameCountry && a.cityNormalized && b.cityNormalized && a.cityNormalized !== b.cityNormalized)
  );
  const closeProximity = distance !== null && !coordinateConflict;
  const closeness = (max) => (distance === null ? 0 : Math.max(0, 1 - distance / max));

  const evidence = {
    placeIdMatch,
    placeIdConflict,
    phoneMatch,
    phoneConflict,
    websiteUrlMatch,
    websiteHostMatch,
    websiteDomainMatch,
    websiteConflict,
    nameSimilarity: nameSim === null ? null : Number(nameSim.toFixed(4)),
    distanceMeters: distance === null ? null : Number(distance.toFixed(2)),
    addressStatus: address.status,
    addressSimilarity: address.similarity,
    addressReason: address.reason,
    coordinateConflict,
    sameCity,
    sameCountry,
    cityOrCountryConflict
  };

  const baseScore = () => {
    let score = 0;
    if (phoneMatch) score += 0.5;
    if (websiteUrlMatch) score += 0.45;
    else if (websiteHostMatch) score += 0.25;
    if (nameSim !== null) score += 0.3 * nameSim;
    if (distance !== null) score += 0.2 * Math.max(0, 1 - distance / thresholds.coordinateConflictMeters);
    if (addressCompatible) score += 0.3;
    if (phoneConflict) score -= 0.15;
    if (websiteConflict) score -= 0.15;
    if (addressConflict) score -= 0.3;
    if (coordinateConflict) score -= 0.3;
    return Math.max(0, Math.min(1, Number(score.toFixed(4))));
  };

  if (placeIdMatch) {
    return { outcome: 'automatic_merge', score: 1, reason: 'same_reliable_place_id', evidence: { ...evidence, rule: 'R1_PLACE_ID' } };
  }

  // Conflicting reliable Place IDs identify different Google Maps establishments (for example
  // branches or franchises). They block automatic merging even when a phone or website is shared;
  // the pair is retained as an ambiguous candidate for review.
  if (placeIdConflict) {
    const sharedSignal = phoneMatch || websiteUrlMatch || websiteHostMatch ||
      (nameSim !== null && nameSim >= thresholds.ambiguousNameMinSimilarity) || addressCompatible;
    if (!sharedSignal) {
      return {
        outcome: 'distinct',
        score: baseScore(),
        reason: 'conflicting_place_id',
        evidence: { ...evidence, rule: 'DISTINCT_PLACE_ID' }
      };
    }
    const reasons = ['conflicting_place_id'];
    if (phoneMatch) reasons.push('shared_phone');
    if (websiteUrlMatch || websiteHostMatch) reasons.push('shared_website');
    if (nameSim !== null && nameSim >= thresholds.ambiguousNameMinSimilarity) reasons.push('similar_name');
    if (addressCompatible) reasons.push('compatible_address');
    if (addressConflict) reasons.push('conflicting_address');
    if (coordinateConflict) reasons.push('conflicting_location');
    if (phoneConflict) reasons.push('conflicting_phone');
    return {
      outcome: 'ambiguous',
      score: baseScore(),
      reason: reasons.join('+'),
      evidence: { ...evidence, rule: 'CONFLICT_PLACE_ID' }
    };
  }

  if (phoneMatch && addressCompatible && !coordinateConflict && !addressConflict && !cityOrCountryConflict &&
      !websiteConflict) {
    return {
      outcome: 'automatic_merge',
      score: Math.max(0.92, baseScore()),
      reason: 'same_normalized_phone_and_compatible_address',
      evidence: { ...evidence, rule: 'R2_PHONE_ADDRESS' }
    };
  }

  if (websiteUrlMatch && addressCompatible && !coordinateConflict && !addressConflict && !cityOrCountryConflict &&
      !phoneConflict) {
    return {
      outcome: 'automatic_merge',
      score: Math.max(0.93, baseScore()),
      reason: 'same_normalized_website_and_compatible_address',
      evidence: { ...evidence, rule: 'R3_WEBSITE_ADDRESS' }
    };
  }

  const noHardConflict = !coordinateConflict && !addressConflict && !cityOrCountryConflict &&
    !phoneConflict && !websiteConflict && !placeIdConflict;
  const proximity = distance !== null && distance <= thresholds.fuzzyPhoneMaxDistanceMeters;

  if (noHardConflict && phoneMatch && nameSim !== null && nameSim >= thresholds.fuzzyPhoneNameMinSimilarity &&
      proximity && !websiteConflict) {
    const score = Math.max(baseScore(), Number((0.5 + 0.3 * nameSim + 0.2 * closeness(thresholds.fuzzyPhoneMaxDistanceMeters)).toFixed(4)));
    if (score >= thresholds.autoMergeMinScore) {
      return {
        outcome: 'automatic_merge',
        score,
        reason: 'same_phone_similar_name_and_proximity',
        evidence: { ...evidence, rule: 'F1_PHONE_NAME_PROXIMITY' }
      };
    }
  }

  if (noHardConflict && websiteUrlMatch && nameSim !== null && nameSim >= thresholds.fuzzyWebsiteNameMinSimilarity &&
      distance !== null && distance <= thresholds.fuzzyWebsiteMaxDistanceMeters && !phoneConflict) {
    const score = Math.max(baseScore(), Number((0.45 + 0.35 * nameSim + 0.2 * closeness(thresholds.fuzzyWebsiteMaxDistanceMeters)).toFixed(4)));
    if (score >= thresholds.autoMergeMinScore) {
      return {
        outcome: 'automatic_merge',
        score,
        reason: 'same_website_url_similar_name_and_proximity',
        evidence: { ...evidence, rule: 'F2_WEBSITE_NAME_PROXIMITY' }
      };
    }
  }

  const sharedWebsite = websiteUrlMatch || websiteHostMatch || websiteDomainMatch;
  const similarNameNearby = nameSim !== null && nameSim >= thresholds.ambiguousNameMinSimilarity &&
    distance !== null && distance <= thresholds.ambiguousProximityMeters;
  const similarNameSameCityAddress = nameSim !== null && nameSim >= 0.95 && sameCity && addressCompatible;
  const notableSignal = phoneMatch || sharedWebsite || similarNameNearby || similarNameSameCityAddress ||
    (addressCompatible && (phoneMatch || sharedWebsite));
  const conflictsPresent = phoneConflict || websiteConflict || addressConflict || coordinateConflict || cityOrCountryConflict;

  if (notableSignal) {
    const reasons = [];
    if (phoneConflict) reasons.push('conflicting_phone');
    if (websiteConflict) reasons.push('conflicting_website');
    if (addressConflict) reasons.push('conflicting_address');
    if (coordinateConflict) reasons.push('conflicting_location');
    if (cityOrCountryConflict) reasons.push('conflicting_city_or_country');
    if (phoneMatch) reasons.push('shared_phone');
    if (sharedWebsite) reasons.push('shared_website');
    if (similarNameNearby || similarNameSameCityAddress) reasons.push('similar_name');
    if (addressCompatible) reasons.push('compatible_address');
    return {
      outcome: 'ambiguous',
      score: baseScore(),
      reason: reasons.join('+'),
      evidence: { ...evidence, rule: conflictsPresent ? 'AMBIGUOUS_CONFLICT' : 'AMBIGUOUS_CANDIDATE' }
    };
  }

  return {
    outcome: 'distinct',
    score: baseScore(),
    reason: conflictsPresent ? 'conflicting_evidence' : 'insufficient_evidence',
    evidence: { ...evidence, rule: 'DISTINCT' }
  };
}

function clusterConflict(profileA, profileB, thresholds = DEFAULT_THRESHOLDS) {
  const result = evaluatePair(profileA, profileB, thresholds);
  const ev = result.evidence;
  const reasons = [];
  if (ev.phoneConflict) reasons.push('conflicting_phone');
  if (ev.addressStatus === 'conflict') reasons.push('conflicting_address');
  if (ev.coordinateConflict) reasons.push('conflicting_location');
  if (ev.websiteConflict) reasons.push('conflicting_website');
  return { conflict: reasons.length > 0, reasons, evidence: ev };
}

module.exports = {
  ALGORITHM_VERSION,
  DEFAULT_THRESHOLDS,
  loadThresholds,
  haversineMeters,
  levenshtein,
  nameSimilarity,
  evaluatePair,
  clusterConflict
};
